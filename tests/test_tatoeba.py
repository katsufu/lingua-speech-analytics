"""Unit tests for streaming Tatoeba TSV -> Parquet extraction."""

from pathlib import Path

import pyarrow.parquet as pq

from ingestion.tatoeba import (
    extract_audio_from_lines,
    extract_links_from_lines,
    extract_sentences_from_lines,
    extract_tags_from_lines,
)


def test_extract_sentences_filters_languages_and_handles_mysql_nulls(tmp_path: Path) -> None:
    lines = [
        "1\teng\tHello, \"world\"!\talice\t2024-01-01 10:00:00\t2024-01-02 12:00:00",
        "2\tswe\tHej världen!\t\\N\t0000-00-00 00:00:00\t\\N",
        "3\tjpn\tこんにちは世界！\ttaro\t2024-02-01 08:30:00\t2024-02-01 08:30:00",
        "4\tfra\tBonjour le monde!\tmarie\t2024-03-01 09:00:00\t2024-03-01 09:00:00",
        "malformed_line_without_tabs",
    ]
    output = tmp_path / "raw_sentences.parquet"

    kept_ids = extract_sentences_from_lines(lines, output)

    assert kept_ids == {1, 2, 3}
    table = pq.read_table(output)
    assert table.num_rows == 3

    rows = table.to_pylist()
    assert rows[0]["text"] == 'Hello, "world"!'
    assert rows[1]["username"] is None
    # Raw layer intentionally preserves malformed timestamp strings for dbt staging to handle
    assert rows[1]["date_added"] == "0000-00-00 00:00:00"
    assert rows[1]["date_last_modified"] is None


def test_extract_links_keeps_only_in_scope_edges(tmp_path: Path) -> None:
    kept_ids = {1, 2, 3}
    lines = [
        "1\t2",  # eng -> swe (keep)
        "2\t1",  # swe -> eng (keep)
        "1\t4",  # eng -> fra (drop: 4 out of scope)
        "4\t1",  # fra -> eng (drop: 4 out of scope)
    ]
    output = tmp_path / "raw_links.parquet"

    count = extract_links_from_lines(lines, kept_ids, output)

    assert count == 2
    rows = pq.read_table(output).to_pylist()
    assert rows == [
        {"sentence_id": 1, "translation_id": 2},
        {"sentence_id": 2, "translation_id": 1},
    ]


def test_extract_tags_and_audio_filter_by_kept_ids(tmp_path: Path) -> None:
    kept_ids = {1, 2}

    tags_out = tmp_path / "raw_tags.parquet"
    tags_count = extract_tags_from_lines(
        ["1\tgreeting", "2\tneeds native check", "99\tignored"],
        kept_ids,
        tags_out,
    )
    assert tags_count == 2
    assert pq.read_table(tags_out).to_pylist() == [
        {"sentence_id": 1, "tag_name": "greeting"},
        {"sentence_id": 2, "tag_name": "needs native check"},
    ]

    audio_out = tmp_path / "raw_sentence_audio.parquet"
    audio_count = extract_audio_from_lines(
        [
            "1\t1001\tspeaker_a\tCC-BY 2.0 FR\thttps://tatoeba.org/user/speaker_a",
            "2\t1002\t\\N\tCC0\t\\N",
            "99\t9999\tother\tCC0\t\\N",
        ],
        kept_ids,
        audio_out,
    )
    assert audio_count == 2
    audio_rows = pq.read_table(audio_out).to_pylist()
    assert audio_rows[1]["username"] is None
    assert audio_rows[1]["attribution_url"] is None
