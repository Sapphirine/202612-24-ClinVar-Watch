"""Rules that turn the label text written in ClinVar into a small set of categories.

ClinVar files hold more than 100 spellings of a classification ("Pathogenic",
"Pathogenic/Likely pathogenic", "probable-pathogenic", ...). Two rules live here.

  paper_category   the published study's rule, kept unchanged so that its counts can
                   be reproduced exactly (used only in the checks against the study)
  category         this project's rule: first translate the wording ClinVar used
                   before December 2013 into today's terms, then apply the study's
                   rule. Used for everything new (events, prediction, dashboard).

Why two: ClinVar renamed its terms in December 2013 (for example "probably not
pathogenic" became likely benign). This project's rule reads an old term as the term
that replaced it, so that a label can be followed across that date.

Each rule is written twice, as a Python function and as a Spark SQL expression, and a
test checks that the two agree on every label text found in the data.

Sides of the line that changes care:
  path      P, LP, P/LP              disease-causing or likely so
  not_path  VUS, LB, B, B/LB         uncertain, likely harmless or harmless
  none      Conflicting, Other       no single label to act on
"""

CATEGORIES = ["P", "P/LP", "LP", "VUS", "LB", "B/LB", "B", "Conflicting", "Other"]
PATH_SIDE = ("P", "LP", "P/LP")
NOT_PATH_SIDE = ("VUS", "LB", "B", "B/LB")

# Wording used before the December 2013 change of terms (and still found in some lab
# submissions), with today's term. Source: the old and new names of the same codes in
# dbSNP's clinical significance field, and the renames visible in the December 2013 file.
OLD_WORDING = {
    "pathologic": "pathogenic",
    "probable-pathogenic": "likely pathogenic",
    "probably pathogenic": "likely pathogenic",
    "suspected pathogenic": "likely pathogenic",
    "non-pathogenic": "benign",
    "no known pathogenicity": "benign",
    "probable-non-pathogenic": "likely benign",
    "probably not pathogenic": "likely benign",
    "suspected benign": "likely benign",
    "unknown": "uncertain significance",
    "unknown significance": "uncertain significance",
    "variant of unknown significance": "uncertain significance",
    "vous": "uncertain significance",
}


def paper_categorize(label):
    """The published study's rule (clinvar_ftp_only_v5.categorize_classification)."""
    if not label:
        return "Other"
    s = label.lower().strip()
    if not s:
        return "Other"
    if "conflicting" in s:
        return "Conflicting"
    if "uncertain" in s or "vus" in s:
        return "VUS"
    if "pathogenic/likely" in s or "pathogenic, likely" in s:
        return "P/LP"
    if "benign/likely" in s or "benign, likely" in s:
        return "B/LB"
    if "likely pathogenic" in s:
        return "LP"
    if "pathogenic" in s:
        return "P"
    if "likely benign" in s:
        return "LB"
    if "benign" in s:
        return "B"
    return "Other"


def categorize(label):
    """This project's rule: old wording translated first; risk-allele terms are Other."""
    if not label:
        return "Other"
    s = label.lower().strip()
    if "risk allele" in s:
        return "Other"
    return paper_categorize(OLD_WORDING.get(s, s))


def paper_category_sql(col):
    """Spark SQL text for the study's rule, for a column holding the label text."""
    s = f"lower(trim({col}))"
    return f"""CASE
        WHEN {col} IS NULL OR trim({col}) = '' THEN 'Other'
        WHEN {s} LIKE '%conflicting%' THEN 'Conflicting'
        WHEN {s} LIKE '%uncertain%' OR {s} LIKE '%vus%' THEN 'VUS'
        WHEN {s} LIKE '%pathogenic/likely%' OR {s} LIKE '%pathogenic, likely%' THEN 'P/LP'
        WHEN {s} LIKE '%benign/likely%' OR {s} LIKE '%benign, likely%' THEN 'B/LB'
        WHEN {s} LIKE '%likely pathogenic%' THEN 'LP'
        WHEN {s} LIKE '%pathogenic%' THEN 'P'
        WHEN {s} LIKE '%likely benign%' THEN 'LB'
        WHEN {s} LIKE '%benign%' THEN 'B'
        ELSE 'Other' END"""


def category_sql(col):
    """Spark SQL text for this project's rule."""
    s = f"lower(trim({col}))"
    by_term = {}
    for old, new in OLD_WORDING.items():
        by_term.setdefault(paper_categorize(new), []).append(old)
    old_cases = "\n".join(
        "        WHEN {s} IN ({terms}) THEN '{cat}'".format(
            s=s, terms=", ".join("'" + t + "'" for t in terms), cat=cat)
        for cat, terms in by_term.items())
    return f"""CASE
        WHEN {col} IS NULL OR trim({col}) = '' THEN 'Other'
        WHEN {s} LIKE '%risk allele%' THEN 'Other'
{old_cases}
        ELSE {paper_category_sql(col)} END"""


def side_sql(category_col):
    return f"""CASE WHEN {category_col} IN ('P', 'LP', 'P/LP') THEN 'path'
                    WHEN {category_col} IN ('VUS', 'LB', 'B', 'B/LB') THEN 'not_path'
                    ELSE 'none' END"""


def review_weight_sql(col):
    """Rank of a review status, as the study used it to pick one record per variant."""
    s = f"lower(coalesce({col}, ''))"
    return f"""CASE WHEN {s} LIKE '%practice guideline%' THEN 4
                    WHEN {s} LIKE '%expert panel%' THEN 3
                    WHEN {s} LIKE '%multiple submitters%' THEN 2
                    WHEN {s} LIKE '%criteria provided%' THEN 1
                    ELSE 0 END"""
