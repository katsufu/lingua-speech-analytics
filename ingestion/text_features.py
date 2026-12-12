"""Lightweight, language-aware text feature extraction (ELT enrichment layer).

Design notes:
- Keeps raw_sentences.parquet immutable and writes text features into a separate
  table (raw_sentence_text_features.parquet) to be joined in dbt intermediate models.
- Uses explicit Unicode script checks so eng (space-delimited Latin), swe (Latin with
  Nordic diacritics), and jpn (non-space-delimited CJK/kana) are measured accurately
  without heavy ML model downloads in CI.
- Purely descriptive signals live here; business-facing difficulty buckets belong in dbt SQL.
"""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

DEFAULT_BATCH_SIZE = 50_000
NORDIC_DIACRITICS = frozenset("åäöÅÄÖæøÆØ")

TEXT_FEATURES_SCHEMA = pa.schema(
    [
        pa.field("sentence_id", pa.int64(), nullable=False),
        pa.field("char_count", pa.int32(), nullable=False),
        pa.field("whitespace_token_count", pa.int32(), nullable=False),
        pa.field("cjk_char_count", pa.int32(), nullable=False),
        pa.field("latin_char_count", pa.int32(), nullable=False),
        pa.field("has_nordic_diacritics", pa.bool_(), nullable=False),
        pa.field("digit_count", pa.int32(), nullable=False),
    ]
)


def _is_cjk_or_kana(char: str) -> bool:
    """Return True if char is Hiragana, Katakana, or CJK Unified Ideograph."""
    code = ord(char)
    return (
        0x3040 <= code <= 0x309F  # Hiragana
        or 0x30A0 <= code <= 0x30FF  # Katakana
        or 0x3400 <= code <= 0x4DBF  # CJK Unified Ideographs Extension A
        or 0x4E00 <= code <= 0x9FFF  # CJK Unified Ideographs
        or 0xFF65 <= code <= 0xFF9F  # Halfwidth Katakana
    )


def _is_latin_letter(char: str) -> bool:
    """Return True if char is an ASCII or Latin Extended letter."""
    code = ord(char)
    return (
        0x0041 <= code <= 0x005A  # A-Z
        or 0x0061 <= code <= 0x007A  # a-z
        or 0x00C0 <= code <= 0x00D6  # Latin-1 Supplement letters (excl. ×)
        or 0x00D8 <= code <= 0x00F6  # Latin-1 Supplement letters (excl. ÷)
        or 0x00F8 <= code <= 0x024F  # Latin-1 / Latin Extended-A & B
    )


def extract_features_for_text(sentence_id: int, text: str) -> dict[str, object]:
    """Compute script-aware text features for a single sentence."""
    stripped = text.strip()
    cjk_count = 0
    latin_count = 0
    digit_count = 0
    has_nordic = False

    for ch in stripped:
        if _is_cjk_or_kana(ch):
            cjk_count += 1
        elif _is_latin_letter(ch):
            latin_count += 1
            if not has_nordic and ch in NORDIC_DIACRITICS:
                has_nordic = True
        elif ch.isdigit():
            digit_count += 1

    return {
        "sentence_id": sentence_id,
        "char_count": len(stripped),
        "whitespace_token_count": len(stripped.split()) if stripped else 0,
        "cjk_char_count": cjk_count,
        "latin_char_count": latin_count,
        "has_nordic_diacritics": has_nordic,
        "digit_count": digit_count,
    }


def build_text_features_parquet(
    sentences_parquet_path: Path,
    output_path: Path,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> int:
    """Stream raw_sentences.parquet and write raw_sentence_text_features.parquet."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    parquet_file = pq.ParquetFile(sentences_parquet_path)
    total_rows = 0

    with pq.ParquetWriter(output_path, schema=TEXT_FEATURES_SCHEMA, compression="snappy") as writer:
        for batch in parquet_file.iter_batches(
            batch_size=batch_size,
            columns=["sentence_id", "text"],
        ):
            sentence_ids = batch.column("sentence_id").to_pylist()
            texts = batch.column("text").to_pylist()
            feature_rows = [
                extract_features_for_text(sid, txt or "")
                for sid, txt in zip(sentence_ids, texts, strict=True)
            ]
            writer.write_table(pa.Table.from_pylist(feature_rows, schema=TEXT_FEATURES_SCHEMA))
            total_rows += len(feature_rows)

        if total_rows == 0:
            writer.write_table(pa.Table.from_pylist([], schema=TEXT_FEATURES_SCHEMA))

    return total_rows
