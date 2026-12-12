"""Unit tests for deterministic synthetic learner speech telemetry & dirty-data injection."""

from datetime import datetime
from pathlib import Path

import pyarrow.parquet as pq

from ingestion.run_ingestion import run_fixtures_mode
from ingestion.synthetic_speech import ORPHAN_SENTENCE_ID_BASE


def test_fixtures_mode_is_deterministic_and_contains_expected_dirty_data(tmp_path: Path) -> None:
    run1_dir = tmp_path / "run1"
    run2_dir = tmp_path / "run2"

    counts1 = run_fixtures_mode(run1_dir)
    counts2 = run_fixtures_mode(run2_dir)
    assert counts1 == counts2
    assert counts1["raw_sentences"] == 30  # 10 eng + 10 swe + 10 jpn (French row filtered out)
    assert counts1["raw_sentence_text_features"] == 30

    events = pq.read_table(run1_dir / "raw_speech_practice_events.parquet").to_pylist()
    events_run2 = pq.read_table(run2_dir / "raw_speech_practice_events.parquet").to_pylist()
    assert events == events_run2  # 100% reproducible given fixed seed

    # Verify all 4 intentional dirty-data anomalies exist in fixtures for dbt to catch
    event_ids = [e["event_id"] for e in events]
    has_duplicates = len(event_ids) > len(set(event_ids))
    has_invalid_metrics = any(
        (e["audio_duration_ms"] is not None and e["audio_duration_ms"] <= 0)
        or e["pronunciation_score"] is None
        or e["pronunciation_score"] > 1.0
        for e in events
    )
    has_orphans = any(e["sentence_id"] >= ORPHAN_SENTENCE_ID_BASE for e in events)
    has_late_arrivals = any(
        (
            datetime.fromisoformat(e["ingested_at"].replace("Z", "+00:00"))
            - datetime.fromisoformat(e["attempted_at"].replace("Z", "+00:00"))
        ).total_seconds()
        >= 12 * 3600
        for e in events
    )

    assert has_duplicates, "Expected duplicate event_ids for dbt deduplication demo"
    assert has_invalid_metrics, "Expected invalid duration/score rows for dbt data quality tests"
    assert has_orphans, "Expected orphan sentence_ids for dbt relationships test demo"
    assert has_late_arrivals, "Expected late-arriving events for incremental lookback demo"
