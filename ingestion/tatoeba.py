"""Streaming extractor for Tatoeba weekly TSV archives (.tar.bz2 -> Parquet).

Design notes (ELT Raw layer):
- Streams rows directly from compressed .tar.bz2 archives so memory stays bounded
  instead of loading 10M+ global sentences into pandas RAM.
- Filters sentences to target ISO 639-3 languages (default: eng, swe, jpn), then
  filters links, tags, and reference audio metadata against those kept sentence IDs.
- Converts MySQL NULL sentinels ('\\N') to None (analogous to Snowflake COPY INTO
  NULL_IF = ('\\\\N')), while keeping raw timestamp strings intact so dbt staging
  owns explicit type casting and malformed-date handling (e.g., '0000-00-00 00:00:00').
"""

from __future__ import annotations

import io
import tarfile
from collections.abc import Iterable, Iterator
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import requests

TATOEBA_EXPORT_BASE_URL = "https://downloads.tatoeba.org/exports"
DEFAULT_TARGET_LANGUAGES: frozenset[str] = frozenset({"eng", "swe", "jpn"})
DEFAULT_BATCH_SIZE = 50_000

EXPORT_FILES: dict[str, str] = {
    "sentences": "sentences_detailed.tar.bz2",
    "links": "links.tar.bz2",
    "tags": "tags.tar.bz2",
    "audio": "sentences_with_audio.tar.bz2",
}

SENTENCES_SCHEMA = pa.schema(
    [
        pa.field("sentence_id", pa.int64(), nullable=False),
        pa.field("lang", pa.string(), nullable=False),
        pa.field("text", pa.string(), nullable=False),
        pa.field("username", pa.string(), nullable=True),
        pa.field("date_added", pa.string(), nullable=True),
        pa.field("date_last_modified", pa.string(), nullable=True),
    ]
)

LINKS_SCHEMA = pa.schema(
    [
        pa.field("sentence_id", pa.int64(), nullable=False),
        pa.field("translation_id", pa.int64(), nullable=False),
    ]
)

TAGS_SCHEMA = pa.schema(
    [
        pa.field("sentence_id", pa.int64(), nullable=False),
        pa.field("tag_name", pa.string(), nullable=False),
    ]
)

AUDIO_SCHEMA = pa.schema(
    [
        pa.field("sentence_id", pa.int64(), nullable=False),
        pa.field("audio_id", pa.string(), nullable=True),
        pa.field("username", pa.string(), nullable=True),
        pa.field("license", pa.string(), nullable=True),
        pa.field("attribution_url", pa.string(), nullable=True),
    ]
)


def _normalize_mysql_null(value: str) -> str | None:
    """Convert Tatoeba/MySQL '\\N' null sentinel or empty field to None."""
    if value == r"\N" or value == "":
        return None
    return value


def download_export(
    archive_name: str,
    download_dir: Path,
    *,
    force: bool = False,
    timeout_seconds: int = 120,
) -> Path:
    """Download a Tatoeba .tar.bz2 archive idempotently using an atomic temp file."""
    download_dir.mkdir(parents=True, exist_ok=True)
    target_path = download_dir / archive_name
    if target_path.exists() and not force:
        return target_path

    url = f"{TATOEBA_EXPORT_BASE_URL}/{archive_name}"
    part_path = download_dir / f"{archive_name}.part"

    with requests.get(url, stream=True, timeout=timeout_seconds) as response:
        response.raise_for_status()
        with part_path.open("wb") as fh:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    fh.write(chunk)

    part_path.replace(target_path)
    return target_path


def iter_tar_bz2_lines(archive_path: Path) -> Iterator[str]:
    """Stream UTF-8 lines from the first regular file inside a .tar.bz2 archive."""
    with tarfile.open(archive_path, mode="r:bz2") as tar:
        member = next((m for m in tar.getmembers() if m.isfile()), None)
        if member is None:
            raise ValueError(f"No regular file found in archive: {archive_path}")

        extracted = tar.extractfile(member)
        if extracted is None:
            raise ValueError(f"Could not extract {member.name} from {archive_path}")

        with io.TextIOWrapper(extracted, encoding="utf-8", errors="replace", newline="") as text_fh:
            for line in text_fh:
                yield line.rstrip("\r\n")


def _write_batches_to_parquet(
    rows: Iterable[dict[str, object]],
    schema: pa.Schema,
    output_path: Path,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> int:
    """Write an iterable of row dicts to Parquet in fixed-size Arrow batches."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    total_rows = 0
    buffer: list[dict[str, object]] = []

    with pq.ParquetWriter(output_path, schema=schema, compression="snappy") as writer:
        for row in rows:
            buffer.append(row)
            if len(buffer) >= batch_size:
                writer.write_table(pa.Table.from_pylist(buffer, schema=schema))
                total_rows += len(buffer)
                buffer.clear()

        if buffer:
            writer.write_table(pa.Table.from_pylist(buffer, schema=schema))
            total_rows += len(buffer)
        elif total_rows == 0:
            # Always emit a valid empty Parquet file with the expected schema
            writer.write_table(pa.Table.from_pylist([], schema=schema))

    return total_rows


def extract_sentences_from_lines(
    lines: Iterable[str],
    output_path: Path,
    target_languages: frozenset[str] = DEFAULT_TARGET_LANGUAGES,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> set[int]:
    """Filter sentences_detailed TSV lines to target languages and write Parquet.

    Returns the set of kept sentence_ids for downstream filtering of links/tags/audio.
    """
    kept_ids: set[int] = set()

    def _filtered_rows() -> Iterator[dict[str, object]]:
        for line in lines:
            parts = line.split("\t")
            if len(parts) < 6:
                continue
            lang = parts[1]
            if lang not in target_languages:
                continue
            try:
                sentence_id = int(parts[0])
            except ValueError:
                continue

            kept_ids.add(sentence_id)
            yield {
                "sentence_id": sentence_id,
                "lang": lang,
                "text": parts[2],
                "username": _normalize_mysql_null(parts[3]),
                "date_added": _normalize_mysql_null(parts[4]),
                "date_last_modified": _normalize_mysql_null(parts[5]),
            }

    _write_batches_to_parquet(_filtered_rows(), SENTENCES_SCHEMA, output_path, batch_size)
    return kept_ids


def extract_links_from_lines(
    lines: Iterable[str],
    kept_sentence_ids: set[int],
    output_path: Path,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> int:
    """Filter links TSV lines where both endpoints belong to target languages."""

    def _filtered_rows() -> Iterator[dict[str, object]]:
        for line in lines:
            parts = line.split("\t")
            if len(parts) < 2:
                continue
            try:
                sentence_id = int(parts[0])
                translation_id = int(parts[1])
            except ValueError:
                continue

            if sentence_id in kept_sentence_ids and translation_id in kept_sentence_ids:
                yield {
                    "sentence_id": sentence_id,
                    "translation_id": translation_id,
                }

    return _write_batches_to_parquet(_filtered_rows(), LINKS_SCHEMA, output_path, batch_size)


def extract_tags_from_lines(
    lines: Iterable[str],
    kept_sentence_ids: set[int],
    output_path: Path,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> int:
    """Filter tags TSV lines for kept sentences."""

    def _filtered_rows() -> Iterator[dict[str, object]]:
        for line in lines:
            parts = line.split("\t")
            if len(parts) < 2:
                continue
            try:
                sentence_id = int(parts[0])
            except ValueError:
                continue

            if sentence_id in kept_sentence_ids and parts[1]:
                yield {
                    "sentence_id": sentence_id,
                    "tag_name": parts[1],
                }

    return _write_batches_to_parquet(_filtered_rows(), TAGS_SCHEMA, output_path, batch_size)


def extract_audio_from_lines(
    lines: Iterable[str],
    kept_sentence_ids: set[int],
    output_path: Path,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> int:
    """Filter sentences_with_audio TSV lines for kept sentences."""

    def _filtered_rows() -> Iterator[dict[str, object]]:
        for line in lines:
            parts = line.split("\t")
            if len(parts) < 5:
                continue
            try:
                sentence_id = int(parts[0])
            except ValueError:
                continue

            if sentence_id in kept_sentence_ids:
                yield {
                    "sentence_id": sentence_id,
                    "audio_id": _normalize_mysql_null(parts[1]),
                    "username": _normalize_mysql_null(parts[2]),
                    "license": _normalize_mysql_null(parts[3]),
                    "attribution_url": _normalize_mysql_null(parts[4]),
                }

    return _write_batches_to_parquet(_filtered_rows(), AUDIO_SCHEMA, output_path, batch_size)


def ingest_tatoeba(
    download_dir: Path,
    output_dir: Path,
    *,
    target_languages: frozenset[str] = DEFAULT_TARGET_LANGUAGES,
    force_download: bool = False,
) -> dict[str, int]:
    """Download and extract all 4 Tatoeba tables into Raw Parquet files."""
    archive_paths = {
        key: download_export(archive_name, download_dir, force=force_download)
        for key, archive_name in EXPORT_FILES.items()
    }

    kept_ids = extract_sentences_from_lines(
        iter_tar_bz2_lines(archive_paths["sentences"]),
        output_dir / "raw_sentences.parquet",
        target_languages=target_languages,
    )
    links_count = extract_links_from_lines(
        iter_tar_bz2_lines(archive_paths["links"]),
        kept_ids,
        output_dir / "raw_links.parquet",
    )
    tags_count = extract_tags_from_lines(
        iter_tar_bz2_lines(archive_paths["tags"]),
        kept_ids,
        output_dir / "raw_tags.parquet",
    )
    audio_count = extract_audio_from_lines(
        iter_tar_bz2_lines(archive_paths["audio"]),
        kept_ids,
        output_dir / "raw_sentence_audio.parquet",
    )

    return {
        "raw_sentences": len(kept_ids),
        "raw_links": links_count,
        "raw_tags": tags_count,
        "raw_sentence_audio": audio_count,
    }
