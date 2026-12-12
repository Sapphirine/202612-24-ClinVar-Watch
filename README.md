# ClinVar Watch

Seeing and predicting changes in genetic variant classifications.
Final project for EECS E6893 Big Data Analytics, Columbia University, fall 2026.

ClinVar is the public NIH database where clinical labs report whether a genetic variant
causes disease. Labs revise these labels as evidence grows, and a revision can change a
patient's care. NCBI publishes one full copy of ClinVar at a time and never the history.
This project rebuilds the history of every lab's report from every monthly copy since
2012, keeps it current, predicts which labels will change next, and reads the labs'
written notes to say why a label changed.

It extends our published study (Liang et al., *Genome Medicine*, 2026), which compared
the monthly copies once and kept one combined label per variant.

## What it does

| Step | Tool | What it does |
|---|---|---|
| 1. Parse | PySpark, lxml | A streaming parser reads each release file (up to 6 GB of compressed XML, three file layouts) one record at a time. Spark runs one file per task and writes Parquet: one row per lab report (a *submission*) per copy, and one row per variant per copy. |
| 2. Compare | Spark SQL | Window functions put the rows of each submission and each variant in time order and flag the events: a new submission, a changed label, a withdrawn submission, and changes of ClinVar's combined label. |
| 3. Predict | Spark MLlib, XGBoost | For every variant whose combined label is on one side of *the care-changing line* (disease-causing or likely so on one side; uncertain, likely harmless or harmless on the other), gradient-boosted trees estimate the chance that the label is on the other side within 12 months. A combined label that is conflicting or of another kind is on neither side, and such a variant gets no score: 4,271,910 of the 4,714,192 variants in the December 2026 copy are scored. The split is by time: the test year is never seen in training. |
| 4. Explain | open language model on the laptop's GPU (llama.cpp) | For each move of a lab across the line, the model reads the lab's note before and after and picks the main kind of evidence from a fixed list of six. |
| Schedule | Airflow | Once a day (06:00 UTC) one task asks NCBI for a new copy. If there is one, the remaining tasks download it, parse it, and update every table, score and dashboard file. |
| Dashboard | D3.js, a small Python server | Watch list, what changed in the newest copy, the history of any variant lab by lab, where labs disagree, why labs change a label, and the checks. |

## Layout

```
clinvar_watch/        the library: file plan, XML parser, label rules, features, model, serving
jobs/                 one script per step, numbered in the order they run
airflow/dags/         the scheduled pipeline
dashboard/            index.html, app.js, styles.css, serve.py, data/ (written by jobs/15_export.py),
                      lib/ (a copy of D3 7.9.0 by Mike Bostock, ISC licence)
labeling/             the page for labelling 100 changes by hand, and the sample that was drawn
results/              small result files: checks, model report, training time, run logs
tests/                test that the Python and the Spark SQL label rules agree
bin/                  run (start a job), airflow, llm_server, demo
```

The release files and the Parquet tables are large and live outside the project, in
the folder `clinvar_watch_data` next to the project folder (set `CLINVAR_WATCH_DATA` to move them):

```
clinvar_watch_data/
  raw/        the release files as downloaded from NCBI (about 285 GB)
  parquet/    every table the jobs write
  airflow/    the schedule's own database, logs and the login of its web page
  logs/       output of long jobs
```

If the data folder sits inside a folder that a sync program watches (Dropbox, iCloud,
OneDrive), keep `parquet/`, `airflow/` and `tmp/` out of the sync. A sync program can put
files of an older write back into a table folder that Spark has just replaced, and the
table then holds rows twice without any error. On macOS with Dropbox:

```
xattr -w 'com.apple.fileprovider.ignore#P' 1 clinvar_watch_data/parquet     # same for airflow, tmp
```

`jobs/06_checks.py` fails if a variant or a lab submission appears twice in one copy.

## Run it

Requirements: Python 3.11 with the packages in `requirements.txt` (`pyspark`, `pyarrow`,
`lxml`, `pandas`, `numpy`, `scikit-learn`, `xgboost`, in the versions the results here
were made with); Java 17; Airflow 2.10 (its own environment is fine); `llama-server` from
llama.cpp and a chat model in GGUF format for step 4. `bin/run` starts the Python named
by `CLINVAR_WATCH_PYTHON` (if it is not set: a conda environment called `clinvar_watch`),
and Spark uses the Java named by `JAVA_HOME`.

```
bin/run jobs/00_list_ncbi.py           # list the release files at NCBI, build the file plan
bin/run jobs/01_download.py            # download them (about 280 GB)
bin/run jobs/02_parse.py               # step 1: XML to Parquet, one Spark task per file
bin/run jobs/03_reference.py           # the published study's tables, for the checks
bin/run jobs/04_history.py             # one row per variant per copy, one per submission per copy
bin/run jobs/05_events.py              # step 2: what changed between copies
bin/run jobs/06_checks.py              # compare with the published study
bin/run jobs/07_features.py            # step 3: the table the models learn from
bin/run jobs/08_train.py               # step 3: train, test, save the model, score the newest copies
bin/run jobs/10_evidence_candidates.py # step 4: lab moves across the line that have a note
bin/llm_server start
bin/run jobs/11_evidence_tag.py        # the language model names the evidence
bin/llm_server stop
bin/run jobs/12_label_sheet.py         # draw 100 changes and build labeling/label_sheet.html
bin/run jobs/13_agreement.py           # after labelling: agreement of model and hand labels
bin/run jobs/14_serving.py             # tables for fast look-ups
bin/run jobs/15_export.py              # files for the dashboard
bin/run jobs/17_extras.py              # look-up time, crossings per cut-off and a few other measured facts
bin/run jobs/18_demo_pick.py           # the variant opened in the live demo, picked by rule
bin/run jobs/20_public_copy.py OUT     # a copy of the dashboard that needs no server
```

The numbers of jobs are the order of the first build. `09_score.py` and
`16_run_report.py` are steps of the schedule (below). `19_gpu_timing.py` times the
training on a CPU and on a GPU (see "Training time on a CPU and a GPU").

The model of step 4. `bin/llm_server` starts llama.cpp with the model file named in
`LLM_GGUF`. The results in this folder were made with
`Qwen3.8-27B-Uncensored-HauhauCS-Aggressive-Q8_K_P.gguf`, a community build of the open
Qwen 3.8 model with 27 billion parameters (8-bit), because that file was already on the
laptop. Any chat model in GGUF format can be used; every answer is stored with the name of
the model that gave it (`parquet/evidence_tags.jsonl`).

The dashboard. `http://127.0.0.1:8765/?v=<Variation ID>` opens one variant;
`?only=<section>` shows one section alone (top, newest, watch, variant, disagree, evidence,
model, pipeline) and `?gene=<symbol>` fills the watch list's gene box. The server reopens
the look-up tables by itself after a job has rebuilt them.

A copy for a static web host. `jobs/20_public_copy.py OUT` writes the page into the folder
OUT together with the look-ups a visitor can reach from it, saved as small files: every
variant named on the page, and for every gene named on the page the rows the gene box
shows for it and each of those variants. When no server answers, the page reads these
files and says in its first lines that it is a saved copy. Variants and genes that are
not named on the page are not in the copy.

A new copy is added by the schedule, not by hand:

```
bin/airflow setup                      # once
bin/demo start                         # dashboard on 127.0.0.1:8765, Airflow on 127.0.0.1:8090
bin/airflow dags unpause clinvar_watch # switch the schedule on: it runs once a day at 06:00 UTC
bin/airflow dags trigger clinvar_watch # or start a run now
bin/airflow dags pause clinvar_watch   # switch it off again
bin/demo stop
```

The schedule (`airflow/dags/clinvar_watch_dag.py`) has twelve steps: ask NCBI, download,
parse, add to the history, find the changes, build the features, score, find lab moves
with a note, read the notes, rebuild the look-up tables, write the dashboard files,
report. If NCBI has nothing new, the run stops after the first step.

## Two rules for reading a label

ClinVar's label is free text. `clinvar_watch/labels.py` maps every spelling to one of
nine categories in two ways:

* `paper_category` is the rule of the published study, kept only so that the study's
  numbers can be reproduced.
* `category` is the rule this project uses. It first translates the wording ClinVar used
  before December 2013 (for example "probably not pathogenic" means likely benign), and
  counts tumor-only classifications as "other".

`tests/test_labels.py` runs both rules in Python and in Spark SQL on every label string
in the store and fails if they disagree.

## The switch of file layout in January 2020

Through 2019 the complete release files hold one record per variant and disease, so the
combined label of a variant has to be picked from several records. From January 2020 the
files hold one record per variant and give that label directly. The first copy after the
switch shows label changes that are not real. That copy is marked (`layout_change`) and
left out of the charts and of the history features. The later switch between
the two per-variant layouts (August 2025) creates no such changes: July 2025 parsed in
both layouts gives the same category for every variant (check E).

The prediction models learn only from the cut-offs of July 2020 and later. The older files
do not give the molecular consequence of a variant, so that feature is "unknown" for every
variant before 2020, and labels crossed the line five to twenty times as often in those
years. A model trained on both periods reads "consequence unknown" as a sign of the old,
high rate and puts today's variants without a consequence (mitochondrial genes, RNA genes,
copy-number variants) at the top of the watch list. `jobs/08_train.py --train-from all`
shows this.

## What is and is not checked

Checked against the published study's own output files (`jobs/06_checks.py`,
`results/checks.json`): the number of variants in every monthly copy, the study's history
table row by row, its list of label changes, and its headline counts.

Not checked or not done:

* The evidence tags of step 4 are the language model's readings. Their agreement with
  labels made by hand is measured by `jobs/13_agreement.py` once the 100 sampled changes
  in `labeling/label_sheet.html` have been labelled.
* Everything was run on one laptop with Spark in local mode. The jobs were not run on a
  cluster.
* Training on a GPU was timed on one free cloud machine and not repeated (next section).
  The reported model is the one trained on the laptop's CPU.

## Training time on a CPU and a GPU

The proposal planned to train on a GPU. XGBoost trains on NVIDIA GPUs only, and the laptop
has none, so `jobs/19_gpu_timing.py` takes the question to another machine:

```
bin/run jobs/19_gpu_timing.py --pack F.parquet                      # the rows of the training, validation and test cut-offs, one file (138 MB)
bin/run jobs/19_gpu_timing.py --data F.parquet --device cpu  --out cpu.json
python  19_gpu_timing.py      --data F.parquet --device cuda --out gpu.json   # on the machine with the GPU
bin/run jobs/19_gpu_timing.py --colab DIR --data F.parquet          # or: a Colab notebook that does both runs there
bin/run jobs/19_gpu_timing.py --collect cpu.json gpu.json           # writes results/training_time.json
```

The packed file carries the model's settings and the split by time, and the part of the
job that runs with `--data` needs only numpy, pyarrow, xgboost and scikit-learn. Two
things are timed, with the same data, settings and XGBoost version (3.2.0) on every
machine:

* *Tested model*: the model exactly as `jobs/08_train.py` fits it. Five fits that differ
  only in the random seed, each stopped by the validation cut-off.
* *Plain fit*: 300 trees on all 11.6 million rows, with no stopping rule. Before a fit,
  XGBoost cuts every value into one of 256 bins; that step is timed apart from the fit.

Measured on 8 December 2026 (`results/training_time.json`):

| Machine | Tested model, five fits | Its test result: AUROC, hits in the top 10,000 | Plain fit: cutting into bins + fit |
|---|---|---|---|
| Laptop CPU (Apple M5 Max, 18 threads) | 88 s | 0.928, 221 | 3 s + 25 s |
| GPU (NVIDIA T4 of a free Colab machine) | 47 s | 0.929, 246 | 44 s + 35 s |
| CPU of the same Colab machine (Intel Xeon 2.0 GHz, 2 threads) | 822 s | 0.931, 243 | 45 s + 498 s |

What this shows:

* The GPU trains the tested model in about half the laptop's time (47 against 88 s), and
  18 times faster than the two CPU threads of its own machine (822 s, close to 14 minutes).
* For the plain fit the laptop is faster than the GPU (25 against 35 s; the GPU's 35 s
  include copying the binned rows to the GPU). The Colab machine also needs 44 s to cut the
  values into bins, because that step runs on its two CPU threads; the laptop needs 3 s.
  Against the CPU of its own machine the GPU is 14 times faster (35 against 498 s).
* The model is as good on the test year wherever it is trained, but it is not the same
  model tree for tree. The five fits kept 7, 28, 69, 87 and 36 trees on the laptop, 25, 67,
  69, 50 and 27 on the GPU, and 6, 60, 46, 58 and 117 on the Colab CPU. The fits differ
  between the two CPUs as much as between CPU and GPU, so the 246 and 243 hits against 221
  are not read as a gain from the GPU. On one machine the result repeats exactly (the
  laptop twice, the GPU twice). Every number reported elsewhere comes from the laptop
  model; choosing the best of three models by their test result would use the test year
  more than once.
* So this model does not need a GPU: on the laptop it trains in a minute and a half.

Limits. Each machine was timed once (the tested model twice on the laptop and on the GPU:
90 and 88 s, 45 and 47 s), so a difference of a few seconds means nothing. A free Colab
machine has 12 GB of memory: a first version of the plain fit was stopped there by the
system, and the job now reads the file one column at a time and hands XGBoost rows that
are already cut into bins.

The laptop run of this job gives the same model as `results/model_report.json`, tree for
tree, so the timing fits what was tested. The order of the rows matters for that: each
tree is grown on a random 80% of the rows, so the packed file keeps the rows in the order
`jobs/08_train.py` reads them.

## Data

Release files: `https://ftp.ncbi.nlm.nih.gov/pub/clinvar/xml/` (public domain).
The history tables are built by this code; NCBI does not publish them.

A research tool, not medical advice.
