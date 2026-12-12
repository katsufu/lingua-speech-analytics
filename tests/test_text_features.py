"""Unit tests for script-aware text feature extraction."""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.tatoeba import SENTENCES_SCHEMA
from ingestion.text_features import build_text_features_parquet, extract_features_for_text


def test_extract_features_handles_eng_swe_jpn_scripts() -> None:
    eng = extract_features_for_text(1, "The train leaves at 14:30.")
    assert eng["char_count"] == 26
    assert eng["whitespace_token_count"] == 5
    assert eng["latin_char_count"] == 16
    assert eng["cjk_char_count"] == 0
    assert eng["has_nordic_diacritics"] is False
    assert eng["digit_count"] == 4

    swe = extract_features_for_text(2, "Övning ger färdighet i språk!")
    assert swe["whitespace_token_count"] == 5
    assert swe["has_nordic_diacritics"] is True
    assert swe["cjk_char_count"] == 0
    assert swe["latin_char_count"] == 24

    jpn = extract_features_for_text(3, "電車は14時30分に出発します。")
    assert jpn["whitespace_token_count"] == 1  # Non-space-delimited!
    assert jpn["cjk_char_count"] == 11
    assert jpn["latin_char_count"] == 0
    assert jpn["has_nordic_diacritics"] is False
    assert jpn["digit_count"] == 4


def test_build_text_features_parquet_preserves_sentence_ids(tmp_path: Path) -> None:
    sentences_path = tmp_path / "raw_sentences.parquet"
    features_path = tmp_path / "raw_sentence_text_features.parquet"

    rows = [
        {
            "sentence_id": 10,
            "lang": "swe",
            "text": "Hej världen!",
            "username": "erik",
            "date_added": "2024-01-01 00:00:00",
            "date_last_modified": "2024-01-01 00:00:00",
        },
        {
            "sentence_id": 20,
            "lang": "jpn",
            "text": "こんにちは",
            "username": "yuki",
            "date_added": "2024-01-02 00:00:00",
            "date_last_modified": "2024-01-02 00:00:00",
        },
    ]
    pq.write_table(pa.Table.from_pylist(rows, schema=SENTENCES_SCHEMA), sentences_path)

    count = build_text_features_parquet(sentences_path, features_path)
    assert count == 2

    out_rows = pq.read_table(features_path).to_pylist()
    assert [r["sentence_id"] for r in out_rows] == [10, 20]
    assert out_rows[0]["has_nordic_diacritics"] is True
    assert out_rows[1]["cjk_char_count"] == 5
