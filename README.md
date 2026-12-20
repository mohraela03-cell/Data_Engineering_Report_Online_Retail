# Online Retail Sales + Exchange Rates - Data Engineering Course Project

**Badr University in Assiut - School of AI & Data Management - Fall 2026 - Prof. Abdel-Rahman Hedar**

## Team members
| Name |
|---|
| Nada Abdel Hafez (ندا عبد الحافظ) |
| Mehrael Adel (مهرائيل عادل) |
| Hams Mohamed (همس محمد) |
| Nehal Tharwat (نهال ثروت) |

(Edit the same names in `reports/team.json`, they are printed on the report.)

## What the project does
Downloads two public sources in **different formats**, moves them through an automated, idempotent pipeline
(bronze -> silver -> gold) into a **PostgreSQL star schema**, checks data quality with 7 rules and a quarantine table,
loads new data incrementally with a **watermark**, answers 5 business questions with SQL and produces a report.

Topic: **Idea C - Online retail sales + exchange rates** (E-commerce).

| Role | Source | Format | Licence | Link |
|---|---|---|---|---|
| Fact (1,067,371 rows) | UCI Online Retail II (UK shop, 2009-2011) | Excel inside a ZIP | CC BY 4.0 | https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip (info: https://archive.ics.uci.edu/dataset/502/online+retail+ii) |
| Enrichment | Frankfurter daily exchange rates (GBP to EUR, USD) | JSON API | Free, no key | https://api.frankfurter.dev/v1/2009-12-01..2011-12-09?base=GBP&symbols=EUR,USD (info: https://frankfurter.dev) |

Join key: invoice date. No personal data: customer ids are replaced by a salted hash (masking).

**Business questions:** Q1 monthly revenue in GBP/EUR/USD - Q2 top 10 products - Q3 top countries - Q4 cancellation rate - Q5 effect of the GBP/USD rate on revenue.

## Folder layout
```
.
├── README.md
├── requirements.txt          Python packages
├── docker-compose.yml        PostgreSQL 16 (database retail_dw)
├── run_pipeline.py           the scripted DAG (9 tasks, dependency order, timing, logging)
├── dags/retail_dag.py        the same DAG as an Airflow DAG file
├── pipeline/
│   ├── config.py             paths, DB url, source urls (override with environment variables)
│   ├── ingest.py             step 2  - bronze, incremental load with watermark
│   ├── clean.py              step 3  - silver (Parquet)
│   ├── quality.py            step 4  - 7 rules + quarantine
│   ├── load.py               step 5  - star schema load (idempotent)
│   ├── serve.py              step 7  - SQL answers, gold files, charts
│   ├── proof.py              evidence for Section 5 of the sheet
│   ├── runlog.py             task status / duration log
│   └── tasks.py              DAG definition
├── sql/01_schema.sql         star schema + control tables
├── sql/queries/*.sql         the 5 business questions
├── scripts/
│   ├── run_proof_tests.py    idempotency + incremental tests (writes reports/proof_tests.json)
│   └── make_sample.py        creates data/sample/
├── reports/
│   ├── build_report.py       builds the PDF report from your real results
│   ├── make_diagrams.py      architecture and star-schema diagrams
│   ├── team.json             names shown on the report
│   └── screenshots/          put your screenshots (.png) here: they are added to Section 4
├── data/                     bronze/ silver/ gold/ state/ (created by the pipeline) and sample/
├── logs/                     one log file per run
└── tests/                    DEVELOPMENT ONLY: fake data generator + fake FX server for offline testing
```

## How to run
Requirements: Python 3.10+, Docker (or a local PostgreSQL 14+).

```bash
# 1) database
docker compose up -d                       # PostgreSQL on localhost:5432, db retail_dw, user/password postgres
# (own PostgreSQL? create the database retail_dw and set  export DB_URL=postgresql+psycopg2://USER:PASS@HOST:5432/retail_dw)

# 2) python packages
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# 3) first load (downloads the data automatically; the first Excel read takes a few minutes)
python run_pipeline.py --until 2010-12-31

# 4) incremental load: only rows after the watermark are loaded
python run_pipeline.py --until 2011-12-09
```
Useful options: `--until YYYY-MM-DD` (simulates data that arrived up to this date), `--reprocess-from YYYY-MM-DD` (ignore the watermark and
re-load - used in the idempotency test), `--source-file path` (use a local .zip/.xlsx/.csv if the download is blocked).

Results: tables in schema `dw` (`psql -d retail_dw`), answers in `data/gold/`, charts in `reports/figures/`, logs in `logs/`.

### Proof tests (Section 5 of the project sheet) and the report
```bash
python scripts/run_proof_tests.py --reset --u1 2010-12-31 --u2 2011-12-09
python scripts/make_sample.py              # small sample for the submission
# take screenshots (run log, psql row counts, ...) and save them in reports/screenshots/
python reports/build_report.py             # -> reports/Data_Engineering_Report.pdf
```
`run_proof_tests.py` runs the pipeline 4 times: (1) first load, (2) the same run again, (3) re-load of an older period with the watermark ignored,
(4) incremental load. It stores every count in `reports/proof_tests.json` and prints PASS/FAIL checks. `--reset` deletes the schema `dw` and `data/`, so only use it on a test database.

### Airflow (optional)
Copy `dags/retail_dag.py` into your Airflow `dags/` folder, add this project's folder to `PYTHONPATH`, and trigger the DAG `retail_fx_pipeline` with config `{"until": "2010-12-31"}`.
The scripted runner is the path tested for the defense.

## Design in short
* **Grain of the fact table:** one invoice line. Dimensions: date, product, customer (masked), country. Exchange rates: `fx_rate`, one row per calendar day.
* **Idempotency:** natural key `line_hash` (SHA-1 of all raw fields) + `INSERT ... ON CONFLICT DO NOTHING`; bronze batch files are named by their date range, so a repeated run overwrites the same file.
* **Incremental load:** watermark per source in `dw.etl_watermark`, moved in the same transaction as the data.
* **Quality rules:** R1 not-null keys, R2 quantity sign, R3 price > 0, R4 date range, R5 country known, R6 unique line, R7 exchange rate exists. Failing rows go to `dw.quarantine_sales`; counts are in `dw.dq_results`.
* **Run log:** `dw.etl_run_log` (task, status, duration, metrics) and `logs/run_<id>.log`.

## Before you submit - checklist
- [ ] Names in this README and in `reports/team.json`; repository link in `team.json`.
- [ ] Topic and data links registered with the instructor (the sheet says no two teams may use the same combination; change the period or add a source if needed).
- [ ] Ran the proof tests on the full data and checked that all checks print `true`.
- [ ] Screenshots saved in `reports/screenshots/`, report rebuilt and read once (8-12 pages).
- [ ] In the report, Section 5.1 lists problems that really happened to you - edit it so it matches your own experience.
- [ ] You can explain every file (each member is questioned alone).

## Licences and citations
UCI Online Retail II - CC BY 4.0 (Chen, D. 2012, UCI Machine Learning Repository). Frankfurter - exchange rates from central banks, free API, see https://frankfurter.dev.
