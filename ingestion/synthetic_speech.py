"""Deterministic synthetic generator for language-learning app speech telemetry.

Design notes:
- Clearly separated from Tatoeba open data: represents simulated learner profiles and
  ASR/pronunciation practice events that reference real sentence_ids and reference audio.
- Audio binaries are never stored in the warehouse; instead, events store an object-storage
  reference URI (audio_uri) alongside audio duration and ASR evaluation metrics.
- Intentionally injects 4 documented real-world data quality anomalies so dbt transformations
  and tests can demonstrate deduplication, anomaly detection, referential integrity, and
  late-arriving event handling:
    1. Duplicate event_ids (SDK retry with later ingested_at)
    2. Invalid audio_duration_ms (<= 0) or out-of-range/null pronunciation_score
    3. Orphan sentence_ids referencing deleted/non-existent sentences
    4. Late-arriving events (ingested_at 12-72h after attempted_at)
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

LEARNERS_SCHEMA = pa.schema(
    [
        pa.field("learner_id", pa.string(), nullable=False),
        pa.field("native_lang", pa.string(), nullable=False),
        pa.field("target_lang", pa.string(), nullable=False),
        pa.field("proficiency_tier", pa.string(), nullable=False),
        pa.field("signup_date", pa.string(), nullable=False),
    ]
)

SPEECH_EVENTS_SCHEMA = pa.schema(
    [
        pa.field("event_id", pa.string(), nullable=False),
        pa.field("learner_id", pa.string(), nullable=False),
        pa.field("sentence_id", pa.int64(), nullable=False),
        pa.field("device_os", pa.string(), nullable=False),
        pa.field("audio_uri", pa.string(), nullable=False),
        pa.field("audio_duration_ms", pa.int32(), nullable=True),
        pa.field("pronunciation_score", pa.float64(), nullable=True),
        pa.field("wer_or_cer", pa.float64(), nullable=True),
        pa.field("played_reference_audio", pa.bool_(), nullable=False),
        pa.field("attempted_at", pa.string(), nullable=False),
        pa.field("ingested_at", pa.string(), nullable=False),
    ]
)

SUPPORTED_LANGS = ("eng", "swe", "jpn")
PROFICIENCY_TIERS = ("beginner", "intermediate", "advanced")
DEVICE_OS_CHOICES = ("ios", "android", "web")
ORPHAN_SENTENCE_ID_BASE = 999_000_000


@dataclass(frozen=True)
class SyntheticSpeechConfig:
    """Parameters controlling synthetic telemetry volume and injected dirty-data rates."""

    num_learners: int = 30
    num_base_events: int = 300
    seed: int = 42
    duplicate_rate: float = 0.03
    invalid_metric_rate: float = 0.03
    orphan_sentence_rate: float = 0.02
    late_arrival_rate: float = 0.08
    reference_end_utc: datetime = datetime(2026, 12, 1, 0, 0, 0, tzinfo=UTC)


def _format_utc(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def generate_learners(
    num_learners: int,
    rng: random.Random,
    reference_end_utc: datetime,
) -> list[dict[str, object]]:
    """Create deterministic learner profiles with native_lang != target_lang."""
    learners: list[dict[str, object]] = []
    lang_pairs = [
        (native, target)
        for native in SUPPORTED_LANGS
        for target in SUPPORTED_LANGS
        if native != target
    ]

    for idx in range(1, num_learners + 1):
        native_lang, target_lang = lang_pairs[(idx - 1) % len(lang_pairs)]
        tier = rng.choices(PROFICIENCY_TIERS, weights=[0.45, 0.35, 0.20], k=1)[0]
        days_ago = rng.randint(30, 365)
        signup_dt = reference_end_utc - timedelta(days=days_ago)

        learners.append(
            {
                "learner_id": f"lrn_{idx:04d}",
                "native_lang": native_lang,
                "target_lang": target_lang,
                "proficiency_tier": tier,
                "signup_date": signup_dt.strftime("%Y-%m-%d"),
            }
        )

    return learners


def generate_speech_events(
    learners: list[dict[str, object]],
    sentences_by_lang: dict[str, list[tuple[int, int]]],
    audio_sentence_ids: set[int],
    config: SyntheticSpeechConfig,
    rng: random.Random,
) -> list[dict[str, object]]:
    """Generate realistic speech practice events plus 4 intentional dirty-data anomalies.

    sentences_by_lang maps lang -> list of (sentence_id, char_count).
    """
    tier_base_score = {"beginner": 0.62, "intermediate": 0.76, "advanced": 0.88}
    events: list[dict[str, object]] = []
    valid_learners = [
        lrn for lrn in learners if sentences_by_lang.get(str(lrn["target_lang"]))
    ]
    if not valid_learners:
        raise ValueError("No sentences available for any learner target language.")

    for idx in range(1, config.num_base_events + 1):
        learner = rng.choice(valid_learners)
        target_lang = str(learner["target_lang"])
        sentence_id, char_count = rng.choice(sentences_by_lang[target_lang])

        has_ref_audio = sentence_id in audio_sentence_ids
        played_ref = has_ref_audio and (rng.random() < 0.65)

        # Realistic pronunciation score: higher proficiency and playing reference audio help
        base_score = tier_base_score[str(learner["proficiency_tier"])]
        ref_bonus = 0.05 if played_ref else 0.0
        raw_score = base_score + ref_bonus + rng.gauss(0.0, 0.09)
        pronunciation_score: float | None = round(max(0.15, min(0.99, raw_score)), 4)
        wer_or_cer: float | None = round(
            max(0.0, min(1.0, (1.0 - pronunciation_score) * rng.uniform(0.65, 1.15))),
            4,
        )

        # Realistic duration scaled loosely by sentence character length
        estimated_ms = char_count * 120 + rng.randint(400, 1800)
        duration_ms: int | None = int(max(900, min(15_000, estimated_ms)))

        # Timestamp within the past 60 days
        attempt_offset_seconds = rng.randint(0, 60 * 24 * 3600)
        attempted_dt = config.reference_end_utc - timedelta(seconds=attempt_offset_seconds)

        # Dirty data #4: late-arriving events (offline practice synced 12-72h later)
        if rng.random() < config.late_arrival_rate:
            ingest_lag = timedelta(hours=rng.randint(12, 72), minutes=rng.randint(0, 59))
        else:
            ingest_lag = timedelta(seconds=rng.randint(2, 300))
        ingested_dt = attempted_dt + ingest_lag

        event_id = f"evt_{idx:06d}"
        audio_uri = (
            f"s3://lingua-speech-raw/audio/"
            f"{attempted_dt.strftime('%Y/%m')}/{event_id}.wav"
        )

        # Dirty data #3: orphan sentence_id (simulating deleted Tatoeba sentence)
        if rng.random() < config.orphan_sentence_rate:
            sentence_id = ORPHAN_SENTENCE_ID_BASE + idx
            played_ref = False

        # Dirty data #2: invalid audio duration or out-of-range/null score
        if rng.random() < config.invalid_metric_rate:
            anomaly_kind = idx % 3
            if anomaly_kind == 0:
                duration_ms = 0  # Silent / empty microphone capture
            elif anomaly_kind == 1:
                pronunciation_score = 1.25  # Out-of-bounds ASR bug (> 1.0)
            else:
                pronunciation_score = None  # ASR scoring timeout
                wer_or_cer = None

        event = {
            "event_id": event_id,
            "learner_id": str(learner["learner_id"]),
            "sentence_id": sentence_id,
            "device_os": rng.choice(DEVICE_OS_CHOICES),
            "audio_uri": audio_uri,
            "audio_duration_ms": duration_ms,
            "pronunciation_score": pronunciation_score,
            "wer_or_cer": wer_or_cer,
            "played_reference_audio": played_ref,
            "attempted_at": _format_utc(attempted_dt),
            "ingested_at": _format_utc(ingested_dt),
        }
        events.append(event)

        # Dirty data #1: duplicate event_id (mobile client retry with slightly later ingested_at)
        if rng.random() < config.duplicate_rate:
            retry_event = dict(event)
            retry_delay = timedelta(seconds=rng.randint(5, 90))
            retry_event["ingested_at"] = _format_utc(ingested_dt + retry_delay)
            events.append(retry_event)

    return events


def build_synthetic_speech_parquet(
    sentences_parquet_path: Path,
    audio_parquet_path: Path,
    output_dir: Path,
    config: SyntheticSpeechConfig | None = None,
) -> dict[str, int]:
    """Read raw Tatoeba Parquet files and emit raw_learners and raw_speech_practice_events."""
    cfg = config or SyntheticSpeechConfig()
    rng = random.Random(cfg.seed)
    output_dir.mkdir(parents=True, exist_ok=True)

    # Cap sampled sentences per language so synthetic generation stays fast on full dumps
    sentences_by_lang: dict[str, list[tuple[int, int]]] = {lang: [] for lang in SUPPORTED_LANGS}
    sent_table = pq.read_table(sentences_parquet_path, columns=["sentence_id", "lang", "text"])
    for sid, lang, text in zip(
        sent_table.column("sentence_id").to_pylist(),
        sent_table.column("lang").to_pylist(),
        sent_table.column("text").to_pylist(),
        strict=True,
    ):
        bucket = sentences_by_lang.get(lang)
        if bucket is not None and len(bucket) < 20_000:
            bucket.append((int(sid), len((text or "").strip())))

    audio_table = pq.read_table(audio_parquet_path, columns=["sentence_id"])
    audio_sentence_ids = {int(sid) for sid in audio_table.column("sentence_id").to_pylist()}

    learners = generate_learners(cfg.num_learners, rng, cfg.reference_end_utc)
    events = generate_speech_events(learners, sentences_by_lang, audio_sentence_ids, cfg, rng)

    learners_out = output_dir / "raw_learners.parquet"
    events_out = output_dir / "raw_speech_practice_events.parquet"

    pq.write_table(
        pa.Table.from_pylist(learners, schema=LEARNERS_SCHEMA),
        learners_out,
        compression="snappy",
    )
    pq.write_table(
        pa.Table.from_pylist(events, schema=SPEECH_EVENTS_SCHEMA),
        events_out,
        compression="snappy",
    )

    return {
        "raw_learners": len(learners),
        "raw_speech_practice_events": len(events),
    }
