"""Step 4: the fixed list of reasons and the prompt given to the language model.

The model reads what one lab wrote before and after it moved a variant across the
care-changing line, and names the main kind of evidence behind the move. The list is
fixed, so the answers can be counted and checked against labels made by hand.
"""
import json

REASONS = {
    "population_frequency": "Population frequency data",
    "lab_experiment": "Lab experiment",
    "family_data": "Family data",
    "more_patients": "More patients",
    "guideline_re_review": "Re-review under the guidelines",
    "not_stated": "Not stated",
}

DEFINITIONS = {
    "population_frequency": "how common the variant is in population databases such as gnomAD or "
                            "ExAC (for example: too common to cause the disease, or absent from them)",
    "lab_experiment": "an experiment on what the variant does to the gene or protein "
                      "(functional study, splicing assay, enzyme activity, animal or cell model)",
    "family_data": "how the variant travels in families: it tracks with the disease in relatives "
                   "(segregation), it is new in the child (de novo), or it does not track; also whether "
                   "it sits on the same or the other copy of the gene as another variant",
    "more_patients": "the variant was seen in more (or fewer than expected) affected people: new "
                     "case reports, the lab's own patients, case-control counts",
    "guideline_re_review": "the lab looked at the variant again under classification rules "
                           "(ACMG/AMP criteria, expert-panel or gene-specific rules, a statistical "
                           "model, computer predictions), and no new evidence of the four kinds "
                           "above is named as the reason",
    "not_stated": "the text does not let you tell why the label changed",
}

SYSTEM = (
    "You read notes that clinical genetics labs submit to the public database ClinVar. "
    "A lab changed its classification of one genetic variant. You are given the lab's note "
    "before the change and the note after it. Decide which ONE kind of evidence best explains "
    "why the classification changed. Compare the two notes: what is new, removed or weighed "
    "differently in the note after the change matters most. If the note after the change names "
    "several kinds, choose the one the lab gives the most weight for the new classification. "
    "Use only what the notes say. Do not guess.\n\nKinds of evidence:\n"
    + "\n".join(f"- {k}: {v}" for k, v in DEFINITIONS.items())
    + "\n\nAnswer with JSON only: {\"reason\": one of the kinds above, \"quote\": the few words "
      "from the note after the change that show it (at most 25 words, empty if not_stated)}."
)

SCHEMA = {
    "type": "object",
    "properties": {
        "reason": {"type": "string", "enum": list(REASONS)},
        "quote": {"type": "string", "maxLength": 240},
    },
    "required": ["reason", "quote"],
    "additionalProperties": False,
}

MAX_CHARS = 3000


def _clip(text):
    if not text:
        return "(the lab wrote no note)"
    text = text.strip()
    return text if len(text) <= MAX_CHARS else text[:MAX_CHARS] + " [cut]"


def user_message(row):
    gene = row.get("gene") or "unknown gene"
    return (f"Gene: {gene}\n"
            f"Classification before: {row['prev_classification']} (as of {row['prev_month']})\n"
            f"Classification after: {row['classification']} (as of {row['month']})\n\n"
            f"NOTE BEFORE THE CHANGE:\n{_clip(row.get('prev_comment'))}\n\n"
            f"NOTE AFTER THE CHANGE:\n{_clip(row.get('comment'))}")


def request_body(row, model):
    return {
        "model": model,
        "messages": [{"role": "system", "content": SYSTEM},
                     {"role": "user", "content": user_message(row)}],
        "temperature": 0,
        # Room for the longest answer the schema allows. This limit only cuts an answer off, it never
        # changes one: with 120, three notes whose quote was long came back as unfinished JSON.
        "max_tokens": 256,
        "response_format": {"type": "json_schema",
                            "json_schema": {"name": "reason", "strict": True, "schema": SCHEMA}},
    }


def parse_answer(text):
    data = json.loads(text)
    reason = data.get("reason")
    if reason not in REASONS:
        raise ValueError(f"unexpected reason {reason!r}")
    return reason, (data.get("quote") or "").strip()
