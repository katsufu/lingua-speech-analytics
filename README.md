# 🗣️ lingua-speech-analytics

A personal dbt + Python + DuckDB + GitHub Actions project built around multilingual language-learning data (**English**, **Swedish**, and **Japanese**).

I previously worked on cloud DWH SQL migrations (AWS Redshift to Snowflake, Snowflake Tasks, BigQuery) and built this repo to learn **dbt** from scratch in a realistic setup: streaming open corpus dumps with Python, structuring `staging` / `intermediate` / `mart` layers, writing tests that catch actual failure modes, and keeping the SQL portable to Snowflake.

---

## 🌐 Data Sources

To keep the boundary between real and synthetic data explicit, the pipeline separates two raw sources:

- **Real open data (`tatoeba_raw`)**: Weekly exports from [Tatoeba](https://tatoeba.org/en/downloads) (`sentences_detailed`, `links`, `tags`, `sentences_with_audio`) filtered to `eng`, `swe`, and `jpn`, plus a separate Python-generated text feature table (`raw_sentence_text_features`).
- **Simulated app telemetry (`app_speech_raw`)**: Deterministic synthetic learner profiles (`raw_learners`) and pronunciation practice logs (`raw_speech_practice_events`, `seed=42`). Audio files themselves are not stored in the warehouse; events carry an `audio_uri` reference alongside duration and ASR scores (`pronunciation_score`, `wer_or_cer`), plus four injected dirty-data patterns (duplicate SDK retries, zero-duration/out-of-range metrics, orphan `sentence_id`s, and 12-72h late-arriving offline logs).

---

## 📊 Snapshot from a Live Tatoeba Run

Running `--mode full` and `dbt build --target dev_full` on a December 2026 Tatoeba export processed **2.35M sentences** and **322k translation pairs** through all **125 dbt checks** in **14.7s** on local DuckDB:

| Language | Sentences | With Native Audio | `needs native check` | Orphans (no EN/SV/JA link) |
| :--- | ---: | ---: | ---: | ---: |
| `eng` | 2,043,114 | 850,269 (41.6%) | 22 | 1,780,148 |
| `jpn` | 249,022 | 6,332 (2.5%) | 170 | 16,106 |
| `swe` | 56,885 | 206 (0.36%) | 1 | 17,468 |

| Undirected Pair | Total Pairs | Both Have Audio | Clean Audio-Ready Pairs |
| :--- | ---: | ---: | ---: |
| `eng-jpn` | 280,617 | 1.42% | 3,998 |
| `eng-swe` | 40,955 | 0.63% | 259 |
| `jpn-swe` | 1,106 | 0.72% | 8 |

One thing that stood out right away: across 2.35M sentences, Tatoeba only has **206 Swedish audio recordings** and just **8 clean bidirectional `jpn-swe` pairs** where both languages have native audio. On the telemetry side (5,000 synthetic events), the pipeline isolated **243 bad records** into `mart_speech_events_quarantine` (98 invalid scores, 89 orphan sentence IDs, 56 zero-duration recordings) instead of letting them skew pronunciation averages.

---

## 🧱 Pipeline Architecture

```mermaid
flowchart LR
    T["Tatoeba .tar.bz2 dumps"] --> PY1["ingestion/tatoeba.py (stream filter)"]
    PY1 --> RAW1["Raw Parquet (4 tables)"]
    RAW1 --> PY2["ingestion/text_features.py"]
    PY2 --> RAW2["raw_sentence_text_features"]
    RAW1 --> PY3["ingestion/synthetic_speech.py"]
    PY3 --> RAW3["raw_learners & raw_speech_practice_events"]

    RAW1 --> STG["staging (7 views)"]
    RAW2 --> STG
    RAW3 --> STG
    STG --> INT["intermediate (3 views)"]
    SEED["seed: language_metadata"] --> MART1["dim_sentences & mart_language_pair_coverage"]
    INT --> MART1
    INT --> FCT["fct_speech_practice_events (incremental)"]
    INT --> QUAR["mart_speech_events_quarantine"]
    FCT --> SUMM["mart_speech_performance_summary"]
```

### Why it is structured this way

- **Streaming `.tar.bz2` -> PyArrow Parquet**: The global Tatoeba dump has 10M+ rows across 400+ languages and contains unbalanced double quotes that break naive CSV readers. Streaming line-by-line with `split("\t")` and writing 50k-row Arrow batches keeps memory flat, converts MySQL `\N` nulls to `None`, and leaves broken dates like `0000-00-00 00:00:00` intact for `staging` to handle via `try_cast`.
- **Separate Python text features**: Whitespace word count works for English and Swedish, but gives `1` for Japanese. Python computes script counts (`cjk_char_count`, `latin_char_count`, `has_nordic_diacritics`) into a separate Parquet file so `raw_sentences` stays untouched; difficulty buckets (`short` / `medium` / `long`) live in dbt SQL so thresholds can change without re-ingesting.
- **Strict 1:1 `staging` -> logic in `intermediate`**: `stg_app_speech__practice_events` intentionally does not deduplicate or filter bad rows. Deduplication (`row_number()` keeping latest `ingested_at_utc`), 1:N pre-aggregation of `tags`/`audio` (to prevent join fan-out), and undirected translation-pair normalization happen in `intermediate`.
- **Quarantine split instead of silent drops**: Invalid speech events go into `mart_speech_events_quarantine` with an explicit `quarantine_reason` while clean events flow into `fct_speech_practice_events` (materialized as an `incremental` table with `unique_key='event_id'` and a 72h lookback window for late-arriving mobile logs).
- **DuckDB for local/CI, Snowflake-portable SQL**: Snowflake free trials expire after 30 days, which makes public portfolios break later. Running local dev and GitHub Actions on DuckDB keeps CI fast and permanently reproducible, while keeping the SQL portable via `macros/subtract_hours.sql` (`DATEADD` vs `INTERVAL`) and `meta.external_location` (read by `dbt-duckdb`, ignored by `dbt-snowflake`).

---

## 🧪 Testing & CI Quality Gates

Every push and PR runs `.github/workflows/ci.yml` across two jobs:

- **Python (`ruff` + `pytest`)**: Tests streaming language filtering, MySQL `\N` parsing, Unicode script counts (`eng`/`swe`/`jpn`), and deterministic fixture generation.
- **dbt Schema Tests (`data_tests`)**: Enforces primary-key uniqueness where appropriate (omitted on `stg_app_speech__practice_events` where retries exist; enforced on `int_tatoeba__sentences_enriched` to catch 1:N fan-out and on `fct_speech_practice_events` to verify incremental idempotency), plus `relationships` from `fct_speech_practice_events` to `dim_sentences` (omitted on Quarantine).
- **dbt Singular Tests (`dbt_project/tests/`)**:
  - `assert_speech_events_row_conservation`: Fails if `valid + quarantined != deduplicated`.
  - `assert_fct_speech_metrics_in_bounds`: Fails if any out-of-range score (`<0` or `>1`), `<=0` duration, or inverted timestamp enters the fact table.
  - `assert_quarantine_rate_below_threshold`: Fails if quarantined rows exceed 20% of events.
  - `assert_no_self_translation_pairs`: Fails if any self-link, same-language pair, or reversed canonical key appears.
- **dbt Native Unit Tests (`_intermediate__unit_tests.yml`)**: Static mock tests covering Japanese vs. English/Swedish difficulty logic, fan-out safety, duplicate unidirectional link handling, and latest-`ingested_at_utc` deduplication.
- **2nd Incremental Run + SQLFluff + Docs**: CI runs `fct_speech_practice_events` a second time against a file-backed DuckDB database to exercise `{% if is_incremental() %}` and re-verify row conservation, then runs `sqlfluff lint models tests` and `dbt docs generate`.

---

## ⚙️ Running Locally

Requires Python 3.12 (tested with Conda on Windows and GitHub Actions Ubuntu):

```bash
conda create -n lingua-speech python=3.12 -y
conda activate lingua-speech
pip install -e ".[dev]"
```

Run Python checks and generate either offline CI fixtures or full live Tatoeba Parquet files:

```bash
ruff check .
pytest -v

# Fast offline fixtures (tracked in data/fixtures/)
python -m ingestion.run_ingestion --mode fixtures

# Full live Tatoeba weekly export (downloads ~250MB+ into data/downloads/ and writes data/raw/)
python -m ingestion.run_ingestion --mode full
```

Run dbt models, tests, SQLFluff, and interactive docs:

```bash
cd dbt_project

dbt build --target ci           # In-memory DuckDB on fixtures
dbt build --target dev_full     # Local DuckDB on full Tatoeba data (after --mode full)
sqlfluff lint models tests
dbt docs generate --target ci
dbt docs serve --target ci
```

---

## ❄️ Running on Snowflake (Optional)

The SQL models do not need edits to target Snowflake:

1. Install the Snowflake adapter: `pip install -e ".[snowflake]"`
2. Provision schemas and load the 7 Parquet files using [scripts/snowflake_setup.sql](scripts/snowflake_setup.sql) (`FILE FORMAT TYPE='PARQUET'` + `COPY INTO ... MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE`).
3. Set `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`, `SNOWFLAKE_ROLE`, `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_DATABASE`, and `SNOWFLAKE_SCHEMA` as environment variables.
4. Run `dbt debug --target snowflake` and `dbt build --target snowflake` inside `dbt_project/`.

---

## Repository Layout

```text
├── .github/workflows/ci.yml      # Ruff, pytest, dbt build, incremental check, SQLFluff, docs
├── data/fixtures/                # Compact Parquet fixtures tracked for offline CI
├── ingestion/                    # Tatoeba streaming extractor, Unicode features, synthetic speech CLI
├── dbt_project/
│   ├── dbt_project.yml           # Layer materializations, schemas, lookback window var
│   ├── profiles.yml              # DuckDB (dev_fixtures, dev_full, ci) + Snowflake (env_var only)
│   ├── macros/subtract_hours.sql # Snowflake DATEADD vs DuckDB INTERVAL
│   ├── seeds/                    # language_metadata.csv
│   ├── models/                   # staging (7), intermediate (3 + unit tests), mart (5)
│   └── tests/                    # 4 singular data-quality assertions
├── scripts/snowflake_setup.sql   # Snowflake Parquet load DDL/DML
└── tests/                        # Python pytest suite
```

## License & Attribution

- Tatoeba sentence, link, tag, and audio metadata are sourced from the [Tatoeba Project](https://tatoeba.org/en/downloads) under **CC BY 2.0 FR** / **CC0**.
- Synthetic learner telemetry in `app_speech_raw` is generated locally by `ingestion/synthetic_speech.py` for pipeline testing.
