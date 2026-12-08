"""Streaming parser for one ClinVar release file.

A release file is one gzip-compressed XML document of up to about 100 GB when
unpacked. The parser never holds more than one record in memory: lxml hands over
each finished record, the fields are copied out, and the record is freed.

One file produces three small tables, written as Parquet:

  submissions   one row per lab submission (SCV) in this release
  variants      one row per variant record in this release (for the oldest layout:
                one row per variant and condition pair, combined later in Spark SQL)
  comments      one row per distinct written comment in this release

The three XML layouts differ in where each field lives, so each layout has its own
extraction function, and all three fill the same columns.
"""
import gzip
import hashlib
import json
import os
import re
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from lxml import etree

BATCH_ROWS = 200_000

SUBMISSION_SCHEMA = pa.schema([
    ("variation_id", pa.int64()),
    ("scv", pa.string()),                 # public accession of the submission, e.g. SCV000203992
    ("scv_version", pa.int32()),
    ("assertion_id", pa.int64()),         # ClinVar's internal number for the submission
    ("submitter_id", pa.int64()),         # ClinVar organization number
    ("submitter", pa.string()),
    ("org_category", pa.string()),        # laboratory, consortium, resource ... (newer layouts)
    ("classification", pa.string()),      # the label exactly as written in the file
    ("class_type", pa.string()),          # germline, somatic or oncogenicity
    ("review_status", pa.string()),
    ("date_last_evaluated", pa.string()),
    ("date_created", pa.string()),
    ("date_updated", pa.string()),
    ("submission_date", pa.string()),
    ("contributes", pa.bool_()),          # counted in ClinVar's combined label (newest layout)
    ("origin", pa.string()),
    ("method", pa.string()),
    ("assertion_method", pa.string()),
    ("condition", pa.string()),
    ("n_citations", pa.int32()),
    ("comment_hash", pa.int64()),         # key into the comments table; null when no comment
    ("comment_len", pa.int32()),
    ("rcv", pa.string()),                 # variant and condition record (oldest layout only)
])

VARIANT_SCHEMA = pa.schema([
    ("variation_id", pa.int64()),
    ("accession", pa.string()),           # VCV accession, or RCV accession in the oldest layout
    ("accession_version", pa.int32()),
    ("rec_idx", pa.int64()),              # position of the record in the file
    ("record_type", pa.string()),
    ("variant_type", pa.string()),
    ("gene", pa.string()),
    ("n_genes", pa.int32()),
    ("consequence", pa.string()),
    ("chrom", pa.string()),
    ("classification", pa.string()),      # ClinVar's combined label for the record
    ("review_status", pa.string()),
    ("class_source", pa.string()),        # which XML element supplied the combined label
    ("somatic_classification", pa.string()),
    ("oncogenicity_classification", pa.string()),
    ("n_submissions", pa.int32()),        # submissions found under the record
    ("date_created", pa.string()),
    ("date_updated", pa.string()),
    ("date_last_evaluated", pa.string()),
    ("name", pa.string()),                # variant name, kept only for selected releases
    # The label and review status as the published study read them (middle layout only),
    # kept so that the study's counts can be reproduced.
    ("paper_classification", pa.string()),
    ("paper_review_status", pa.string()),
])

COMMENT_SCHEMA = pa.schema([
    ("comment_hash", pa.int64()),
    ("text", pa.string()),
])

_RELEASE_DATE = re.compile(rb'(?:ReleaseDate|Dated)="(\d{4}-\d{2}-\d{2})"')
_WS = re.compile(r"\s+")


def _text(el):
    if el is None:
        return None
    t = el.text
    if not t:
        return None
    t = t.strip()
    return t or None


def _int(v):
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def comment_key(text):
    """Stable 64-bit key for a comment, so identical comments are stored once."""
    return int.from_bytes(hashlib.blake2b(text.encode("utf-8"), digest_size=8).digest(),
                          "big", signed=True)


class _Sink:
    """Collects rows column by column and writes them to one Parquet file in batches."""

    def __init__(self, path, schema):
        self.path, self.schema = path, schema
        self.names = schema.names
        self.cols = [[] for _ in self.names]
        self.rows = 0
        self.writer = pq.ParquetWriter(str(path), schema, compression="zstd")

    def add(self, row):
        for col, value in zip(self.cols, row):
            col.append(value)
        if len(self.cols[0]) >= BATCH_ROWS:
            self.flush()

    def flush(self):
        n = len(self.cols[0])
        if n:
            arrays = [pa.array(c, type=f.type) for c, f in zip(self.cols, self.schema)]
            self.writer.write_table(pa.Table.from_arrays(arrays, schema=self.schema))
            self.rows += n
            self.cols = [[] for _ in self.names]

    def close(self):
        self.flush()
        self.writer.close()


def _records(path, tag):
    """Yield each finished record element, then free it and everything before it."""
    with gzip.open(path, "rb") as f:
        for _, elem in etree.iterparse(f, events=("end",), tag=tag, huge_tree=True):
            yield elem
            elem.clear()
            parent = elem.getparent()
            if parent is not None:
                while elem.getprevious() is not None:
                    del parent[0]


def _comment_of(node):
    """Join the written comments directly under a classification element."""
    parts = []
    for c in node.iterchildren("Comment"):
        t = c.text
        if t and t.strip():
            parts.append(_WS.sub(" ", t.strip()))
    return " | ".join(parts) if parts else None


def _observed(assertion):
    """Origin and collection method of the first observation in a submission."""
    origin = method = None
    for obs in assertion.iter("ObservedIn"):
        sample = obs.find("Sample")
        if sample is not None:
            origin = _text(sample.find("Origin"))
        m = obs.find("Method")
        if m is not None:
            method = _text(m.find("MethodType"))
        break
    return origin, method


def _assertion_method(assertion):
    for attr_set in assertion.iterchildren("AttributeSet"):
        a = attr_set.find("Attribute")
        if a is not None and a.get("Type") == "AssertionMethod":
            return _text(a)
    return None


def _condition(assertion):
    ts = assertion.find("TraitSet")
    if ts is None:
        return None
    trait = ts.find("Trait")
    if trait is None:
        return None
    name = trait.find("Name")
    if name is None:
        return None
    return _text(name.find("ElementValue"))


def _n_pubmed(assertion):
    n = 0
    for ident in assertion.iter("ID"):
        if ident.get("Source") == "PubMed":
            n += 1
    return n


# ---------------------------------------------------------------------------
# Layouts 2 and 3: one <VariationArchive> per variant
# ---------------------------------------------------------------------------

_NEW_CLASS_TAGS = (("GermlineClassification", "germline"),
                   ("SomaticClinicalImpact", "somatic"),
                   ("OncogenicityClassification", "oncogenicity"))


def _combined_label_vcv(rec):
    """ClinVar's combined label for a variant record, read as the published study read it.

    Newest layout: Classifications/GermlineClassification, else the somatic impact,
    else the oncogenicity classification. Middle layout: Interpretations/Interpretation,
    with the review status one level up.
    """
    label = review = source = evaluated = None
    somatic = onco = None
    block = rec.find("Classifications")
    if block is not None:
        for tag, kind in _NEW_CLASS_TAGS:
            node = block.find(tag)
            if node is None:
                continue
            desc = _text(node.find("Description"))
            if kind == "somatic":
                somatic = desc
            elif kind == "oncogenicity":
                onco = desc
            if label is None and desc:
                label, source = desc, kind
                review = _text(node.find("ReviewStatus"))
                evaluated = node.get("DateLastEvaluated")
    if label is None:
        block = rec.find("Interpretations")
        if block is not None:
            node = block.find("Interpretation")
            if node is not None:
                label = _text(node.find("Description"))
                source = "interpretation"
                evaluated = node.get("DateLastEvaluated")
    if review is None:
        review = _text(rec.find("ReviewStatus"))
    return label, review, source, somatic, onco, evaluated


_PAPER_LABEL_PATHS = (".//Classifications/GermlineClassification",
                      ".//Classifications/SomaticClinicalImpact",
                      ".//Classifications/OncogenicityClassification",
                      ".//GermlineClassification", ".//ClinicalSignificance",
                      ".//Interpretations/Interpretation")
_PAPER_REVIEW_PATHS = (".//InterpretedRecord/ReviewStatus", ".//ClassifiedRecord/ReviewStatus",
                       ".//ReviewStatus")


def _paper_label_vcv(va):
    """The published study's lookup, step for step (clinvar_ftp_only_v5._extract_vcv_record)."""
    label = review = None
    for path in _PAPER_LABEL_PATHS:
        node = va.find(path)
        if node is not None:
            desc = node.find("Description")
            if desc is not None and desc.text:
                label = desc.text.strip()
            rs = node.find("ReviewStatus")
            if rs is not None and rs.text:
                review = rs.text.strip()
            if label:
                break
    if not review:
        for path in _PAPER_REVIEW_PATHS:
            rs = va.find(path)
            if rs is not None and rs.text:
                review = rs.text.strip()
                break
    return label or "", review or ""


def _variant_fields_vcv(rec):
    gene = consequence = chrom = None
    n_genes = 0
    allele = rec.find("SimpleAllele")
    if allele is None:
        for allele in rec.iter("SimpleAllele"):
            break
    if allele is not None:
        gene_list = allele.find("GeneList")
        if gene_list is not None:
            genes = gene_list.findall("Gene")
            n_genes = len(genes)
            if genes:
                gene = genes[0].get("Symbol")
        loc = allele.find("Location")
        if loc is not None:
            for seq_loc in loc.iterchildren("SequenceLocation"):
                if seq_loc.get("Assembly") == "GRCh38":
                    chrom = seq_loc.get("Chr")
                    break
        hgvs_list = allele.find("HGVSlist")
        if hgvs_list is not None:
            for mc in hgvs_list.iter("MolecularConsequence"):
                consequence = mc.get("Type")
                break
    return gene, n_genes, consequence, chrom


def _parse_vcv(path, sub, var, com, seen_comments, with_names, paper_label):
    for idx, va in enumerate(_records(path, "VariationArchive")):
        vid = _int(va.get("VariationID"))
        if vid is None:
            m = re.search(r"VCV0*(\d+)", va.get("Accession") or "")
            vid = int(m.group(1)) if m else None
        if vid is None:
            continue
        rec = None
        for child in va:
            if child.tag in ("ClassifiedRecord", "InterpretedRecord", "IncludedRecord"):
                rec = child
                break
        label = review = source = somatic = onco = evaluated = None
        gene = consequence = chrom = None
        n_genes = n_sub = 0
        paper = _paper_label_vcv(va) if paper_label else (None, None)
        if rec is not None:
            label, review, source, somatic, onco, evaluated = _combined_label_vcv(rec)
            gene, n_genes, consequence, chrom = _variant_fields_vcv(rec)
            assertions = rec.find("ClinicalAssertionList")
            if assertions is not None:
                for a in assertions.iterchildren("ClinicalAssertion"):
                    n_sub += 1
                    _submission_vcv(a, vid, sub, com, seen_comments)
        var.add((vid, va.get("Accession"), _int(va.get("Version")), idx, va.get("RecordType"),
                 va.get("VariationType"), gene, n_genes, consequence, chrom, label, review,
                 source, somatic, onco, n_sub, va.get("DateCreated"), va.get("DateLastUpdated"),
                 evaluated, va.get("VariationName") if with_names else None, paper[0], paper[1]))


def _submission_vcv(a, vid, sub, com, seen_comments):
    acc = a.find("ClinVarAccession")
    scv = version = submitter = org = category = None
    if acc is not None:
        scv = acc.get("Accession")
        version = _int(acc.get("Version"))
        submitter = acc.get("SubmitterName")
        org = _int(acc.get("OrgID"))
        category = acc.get("OrganizationCategory")
    label = kind = review = evaluated = comment = None
    node = a.find("Classification")            # newest layout
    if node is not None:
        review = _text(node.find("ReviewStatus"))
        evaluated = node.get("DateLastEvaluated")
        for tag, k in _NEW_CLASS_TAGS:
            value = _text(node.find(tag))
            if value:
                label, kind = value, k
                break
        comment = _comment_of(node)
    else:
        node = a.find("Interpretation")        # middle layout
        if node is not None:
            label = _text(node.find("Description"))
            kind = "germline"
            evaluated = node.get("DateLastEvaluated")
            comment = _comment_of(node)
        review = _text(a.find("ReviewStatus"))
    contributes = a.get("ContributesToAggregateClassification")
    contributes = None if contributes is None else contributes == "true"
    origin, method = _observed(a)
    key = clen = None
    if comment:
        key, clen = comment_key(comment), len(comment)
        if key not in seen_comments:
            seen_comments.add(key)
            com.add((key, comment))
    sub.add((vid, scv, version, _int(a.get("ID")), org, submitter, category, label, kind, review,
             evaluated, a.get("DateCreated"), a.get("DateLastUpdated"), a.get("SubmissionDate"),
             contributes, origin, method, _assertion_method(a), _condition(a), _n_pubmed(a),
             key, clen, None))


# ---------------------------------------------------------------------------
# Layout 1: one <ClinVarSet> per variant and condition pair
# ---------------------------------------------------------------------------

def _parse_rcv(path, sub, var, com, seen_comments):
    for idx, cset in enumerate(_records(path, "ClinVarSet")):
        ref = cset.find("ReferenceClinVarAssertion")
        if ref is None:
            continue
        mset = ref.find("MeasureSet")
        record_type = "MeasureSet"
        if mset is None:
            mset = ref.find("GenotypeSet")
            record_type = "GenotypeSet"
            if mset is None:
                continue
        vid = _int(mset.get("ID"))
        if vid is None:
            continue
        racc = ref.find("ClinVarAccession")
        rcv = racc.get("Acc") if racc is not None else None
        rcv_version = _int(racc.get("Version")) if racc is not None else None
        label = review = evaluated = None
        cs = ref.find("ClinicalSignificance")
        if cs is not None:
            label = _text(cs.find("Description"))
            review = _text(cs.find("ReviewStatus"))
            evaluated = cs.get("DateLastEvaluated")
        gene = variant_type = chrom = None
        n_genes = 0
        for measure in mset.iter("Measure"):
            if variant_type is None:
                variant_type = measure.get("Type")
            for rel in measure.iterchildren("MeasureRelationship"):
                n_genes += 1
                if gene is None:
                    sym = rel.find("Symbol")
                    if sym is not None:
                        gene = _text(sym.find("ElementValue"))
            if chrom is None:
                for seq_loc in measure.iterchildren("SequenceLocation"):
                    if seq_loc.get("Assembly") == "GRCh38":
                        chrom = seq_loc.get("Chr")
                        break
        n_sub = 0
        for a in cset.iterchildren("ClinVarAssertion"):
            n_sub += 1
            _submission_rcv(a, vid, rcv, sub, com, seen_comments)
        var.add((vid, rcv, rcv_version, idx, record_type, variant_type, gene, n_genes, None, chrom,
                 label, review, "clinical_significance", None, None, n_sub,
                 ref.get("DateCreated"), ref.get("DateLastUpdated"), evaluated, None, None, None))


def _submission_rcv(a, vid, rcv, sub, com, seen_comments):
    acc = a.find("ClinVarAccession")
    scv = version = org = updated = None
    if acc is not None:
        scv = acc.get("Acc")
        version = _int(acc.get("Version"))
        org = _int(acc.get("OrgID"))
        updated = acc.get("DateUpdated")
    sid = a.find("ClinVarSubmissionID")
    submitter = submitted = None
    if sid is not None:
        submitter = sid.get("submitter")
        submitted = sid.get("submitterDate")
    label = review = evaluated = comment = None
    cs = a.find("ClinicalSignificance")
    if cs is not None:
        label = _text(cs.find("Description"))
        review = _text(cs.find("ReviewStatus"))
        evaluated = cs.get("DateLastEvaluated")
        comment = _comment_of(cs)
    origin, method = _observed(a)
    key = clen = None
    if comment:
        key, clen = comment_key(comment), len(comment)
        if key not in seen_comments:
            seen_comments.add(key)
            com.add((key, comment))
    sub.add((vid, scv, version, _int(a.get("ID")), org, submitter, None, label, "germline", review,
             evaluated, None, updated, submitted, None, origin, method, _assertion_method(a),
             _condition(a), _n_pubmed(a), key, clen, rcv))


# ---------------------------------------------------------------------------

def release_date(path):
    """The date NCBI stamped on the release, read from the first bytes of the file."""
    with gzip.open(path, "rb") as f:
        m = _RELEASE_DATE.search(f.read(4096))
    return m.group(1).decode() if m else None


def parse_release(path, layout, seq, month, out_root, force=False, with_names=None):
    """Parse one release file into out_root/{submissions,variants,comments}/seq=NNN/.

    Returns a small dict of counts. A finished file leaves a _meta.json marker and is
    skipped on the next call, so a stopped run can simply be started again.

    Variant names are long and almost never change, so they are kept only for the
    newest layout and for each July release of the middle layout.
    """
    if with_names is None:
        with_names = layout == "vcv_new" or (layout == "vcv_old" and month.endswith("-07"))
    path, out_root = Path(path), Path(out_root)
    tag = f"seq={seq:03d}"
    meta_path = out_root / "meta" / f"{tag}.json"
    if meta_path.exists() and not force:
        return json.loads(meta_path.read_text())
    t0 = time.time()
    dirs = {name: out_root / name / tag for name in ("submissions", "variants", "comments")}
    tmp = {}
    for name, d in dirs.items():
        d.mkdir(parents=True, exist_ok=True)
        for old in d.glob("*"):
            old.unlink()
        tmp[name] = d / f".part-{os.getpid()}.tmp"
    sub = _Sink(tmp["submissions"], SUBMISSION_SCHEMA)
    var = _Sink(tmp["variants"], VARIANT_SCHEMA)
    com = _Sink(tmp["comments"], COMMENT_SCHEMA)
    seen_comments = set()
    try:
        if layout == "rcv":
            _parse_rcv(path, sub, var, com, seen_comments)
        else:
            _parse_vcv(path, sub, var, com, seen_comments, with_names, layout == "vcv_old")
    finally:
        for sink in (sub, var, com):
            sink.close()
    for name, d in dirs.items():
        tmp[name].rename(d / "part-00000.parquet")
    meta = {
        "seq": seq, "month": month, "layout": layout, "file": path.name,
        "bytes": path.stat().st_size, "release_date": release_date(path),
        "variant_rows": var.rows, "submission_rows": sub.rows, "comment_rows": com.rows,
        "seconds": round(time.time() - t0, 1),
    }
    meta_path.parent.mkdir(parents=True, exist_ok=True)
    meta_path.write_text(json.dumps(meta))
    return meta
