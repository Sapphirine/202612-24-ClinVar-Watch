"""Step 4c. Draw 100 changes for a person to label by hand, and build the labelling page.

The page (labeling/label_sheet.html) shows the lab's note before and after each change
and the same fixed list of reasons the model had. It does not show the model's answer.
Choices are kept in the browser while you work; the button at the end downloads
hand_labels.csv. Save that file into the labeling/ folder, then run jobs/13_agreement.py.

The sample is drawn once with a fixed seed from the changes the model has answered, and
its ids are saved, so running this job again gives the same 100.

Usage: python jobs/12_label_sheet.py [--n 100] [--redraw]
"""
import argparse
import html
import json
import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from clinvar_watch.config import PARQUET_DIR, PROJECT_ROOT  # noqa: E402
from clinvar_watch.evidence import DEFINITIONS, REASONS  # noqa: E402

OUT = PROJECT_ROOT / "labeling"
SEED = 6893

PAGE = """<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><title>ClinVar Watch: label 100 changes by hand</title>
<style>
body{font:15px/1.5 "Helvetica Neue",Arial,sans-serif;color:#16181d;max-width:980px;margin:0 auto;padding:24px}
h1{font:400 28px/1.2 Georgia,serif;margin:0 0 8px} h2{font:700 15px/1.3 "Helvetica Neue",Arial,sans-serif;margin:18px 0 6px}
.bar{position:sticky;top:0;background:#fff;border-bottom:1px solid #e3e5ea;padding:10px 0;display:flex;gap:16px;align-items:center}
button{font:inherit;padding:6px 12px;border:1px solid #16181d;border-radius:4px;background:#16181d;color:#fff;cursor:pointer}
button.quiet{background:#fff;color:#16181d}
.note{border:1px solid #e3e5ea;border-radius:4px;padding:10px 12px;white-space:pre-wrap;max-height:260px;overflow:auto}
.meta{color:#5a6170} label{display:block;padding:5px 0;cursor:pointer} label small{color:#5a6170}
dl{margin:0} dt{font-weight:700} dd{margin:0 0 6px}
</style></head><body>
<h1>Label 100 changes by hand</h1>
<p>Each item is one lab moving one variant across the care-changing line. Read the lab's note before and after
the move and pick the one kind of evidence that best explains the move. Use only what the notes say. Your
choices are saved in this browser as you go.</p>
<details><summary>What each choice means</summary><dl>__DEFS__</dl></details>
<div class="bar"><b id="pos"></b><span class="meta" id="done"></span>
<button class="quiet" id="prev">Back</button><button class="quiet" id="next">Next</button>
<button id="save">Download hand_labels.csv</button></div>
<div id="item"></div>
<script>
const ITEMS = __ITEMS__;
const REASONS = __REASONS__;
const KEY = "clinvar-watch-hand-labels-v1";
let answers = JSON.parse(localStorage.getItem(KEY) || "{}"), i = 0;
const first = ITEMS.findIndex(x => !answers[x.event_id]); if (first > 0) i = first;
function el(tag, text, cls){const n=document.createElement(tag); if(text!=null) n.textContent=text; if(cls) n.className=cls; return n;}
function draw(){
  const it = ITEMS[i], box = document.getElementById("item"); box.replaceChildren();
  document.getElementById("pos").textContent = `Item ${i+1} of ${ITEMS.length}`;
  document.getElementById("done").textContent = `${Object.keys(answers).length} labelled`;
  box.append(el("h2", `${it.gene || "unknown gene"}: ${it.prev_classification} (${it.prev_month}) to ${it.classification} (${it.month})`));
  box.append(el("div", it.submitter, "meta"));
  box.append(el("h2","Note before the change")); box.append(el("div", it.prev_comment || "(the lab wrote no note)", "note"));
  box.append(el("h2","Note after the change")); box.append(el("div", it.comment || "(the lab wrote no note)", "note"));
  box.append(el("h2","Main kind of evidence behind the change"));
  for (const [k, name] of Object.entries(REASONS)) {
    const lab = el("label"), inp = document.createElement("input");
    inp.type = "radio"; inp.name = "r"; inp.value = k; inp.checked = answers[it.event_id] === k;
    inp.addEventListener("change", () => { answers[it.event_id] = k; localStorage.setItem(KEY, JSON.stringify(answers)); draw(); });
    lab.append(inp, " " + name); box.append(lab);
  }
}
document.getElementById("prev").onclick = () => { i = Math.max(0, i-1); draw(); scrollTo(0,0); };
document.getElementById("next").onclick = () => { i = Math.min(ITEMS.length-1, i+1); draw(); scrollTo(0,0); };
document.getElementById("save").onclick = () => {
  const rows = ["event_id,reason"].concat(ITEMS.filter(x => answers[x.event_id]).map(x => `${x.event_id},${answers[x.event_id]}`));
  const a = document.createElement("a");
  a.href = URL.createObjectURL(new Blob([rows.join("\\n") + "\\n"], {type: "text/csv"}));
  a.download = "hand_labels.csv"; a.click();
};
draw();
</script></body></html>
"""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=100)
    ap.add_argument("--redraw", action="store_true")
    a = ap.parse_args()
    import pyarrow.dataset as ds

    OUT.mkdir(exist_ok=True)
    answered = set()
    with open(PARQUET_DIR / "evidence_tags.jsonl") as f:
        for line in f:
            rec = json.loads(line)
            if "reason" in rec:
                answered.add(rec["event_id"])
    cols = ["event_id", "gene", "submitter", "month", "prev_month", "prev_classification",
            "classification", "prev_comment", "comment"]
    rows = {r["event_id"]: r for r in
            ds.dataset(str(PARQUET_DIR / "evidence_candidates")).to_table(columns=cols).to_pylist()}
    ids_file = OUT / "sample_ids.json"
    if ids_file.exists() and not a.redraw:
        ids = json.loads(ids_file.read_text())
    else:
        pool = sorted(answered & set(rows))
        ids = random.Random(SEED).sample(pool, min(a.n, len(pool)))
        ids_file.write_text(json.dumps(ids, indent=0))
    items = [rows[i] for i in ids if i in rows]
    defs = "".join(f"<dt>{html.escape(REASONS[k])}</dt><dd>{html.escape(v)}</dd>" for k, v in DEFINITIONS.items())
    page = (PAGE.replace("__DEFS__", defs)
            .replace("__ITEMS__", json.dumps(items).replace("</", "<\\/"))
            .replace("__REASONS__", json.dumps(REASONS)))
    (OUT / "label_sheet.html").write_text(page)
    print(f"{len(items)} changes drawn from {len(answered):,} answered; open {OUT / 'label_sheet.html'}")


if __name__ == "__main__":
    main()
