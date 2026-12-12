{% docs __overview__ %}

# Lingua Speech Analytics (dbt Project)

An end-to-end Analytics Engineering pipeline modeling **Tatoeba open multilingual corpus data** (`eng`, `swe`, `jpn`) alongside **simulated learner speech practice telemetry**.

## Data Source Boundary (Transparency)
- **Open Real Data (`tatoeba_raw`)**: Tatoeba weekly exports (`sentences_detailed`, `links`, `tags`, `sentences_with_audio`) streamed and filtered in Python, plus immutable script-aware text features (`raw_sentence_text_features`).
- **Simulated App Telemetry (`app_speech_raw`)**: Deterministic synthetic learner profiles (`raw_learners`) and ASR/pronunciation practice events (`raw_speech_practice_events`) with 4 documented real-world anomalies (duplicates, silent/out-of-range metrics, orphan sentence IDs, and late arrivals).

## Model Layers
1. **`staging` (`view`)**: 1:1 entry point per raw source — column renaming, explicit casting, safe handling of MySQL legacy dates (`0000-00-00 00:00:00`), and tag normalization. No silent row drops.
2. **`intermediate` (`view`)**: Reusable business transformations — fan-out-safe pre-aggregation of 1:N tags/audio, canonical undirected translation pair deduplication, SDK retry deduplication, and 5-rule anomaly validation.
3. **`mart` (`table` / `incremental`)**:
   - `dim_sentences`: Production-readiness catalog enriched with `language_metadata` seed.
   - `mart_language_pair_coverage`: Bidirectional translation & reference audio gap analysis.
   - `fct_speech_practice_events`: **Incremental** valid speech fact table with a 72-hour lookback window (`subtract_hours` cross-DB macro for DuckDB & Snowflake) and idempotent `unique_key='event_id'`.
   - `mart_speech_events_quarantine`: Engineering observability table isolating invalid events with root-cause reasons.
   - `mart_speech_performance_summary`: BI-ready pronunciation KPI summary.

{% enddocs %}
