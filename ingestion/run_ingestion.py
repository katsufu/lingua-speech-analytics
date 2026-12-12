"""CLI entry point for running ingestion in 'fixtures' (CI/offline) or 'full' (Tatoeba) mode.

Usage:
    python -m ingestion.run_ingestion --mode fixtures
    python -m ingestion.run_ingestion --mode full
"""

from __future__ import annotations

import argparse
from pathlib import Path

from ingestion.synthetic_speech import SyntheticSpeechConfig, build_synthetic_speech_parquet
from ingestion.tatoeba import (
    DEFAULT_TARGET_LANGUAGES,
    extract_audio_from_lines,
    extract_links_from_lines,
    extract_sentences_from_lines,
    extract_tags_from_lines,
    ingest_tatoeba,
)
from ingestion.text_features import build_text_features_parquet

PROJECT_ROOT = Path(__file__).resolve().parent.parent

def _tsv(*fields: str) -> str:
    return "\t".join(fields)


# Compact, realistic 3-language corpus for fast offline CI (exercises edge cases:
# Nordic diacritics, CJK/kana, digits, quotes, '\N' nulls, '0000-00-00 00:00:00' legacy dates,
# quality-warning tags, bidirectional + asymmetric links, and orphan sentences).
FIXTURE_SENTENCES_TSV: list[str] = [
    # English sentences (101-110)
    _tsv("101", "eng", "Good morning!", "alice", "2024-01-10 08:00:00", "2024-01-10 08:00:00"),
    _tsv(
        "102", "eng", "Where is the nearest train station?",
        "alice", "2024-02-14 09:30:00", "2024-03-01 11:15:00",
    ),
    _tsv(
        "103", "eng", "I am studying language technology in Uppsala.",
        "bob", "2024-04-05 14:20:00", "2024-04-05 14:20:00",
    ),
    _tsv(
        "104", "eng", "The train leaves at 14:30 from track 3.",
        "bob", "2024-05-12 16:45:00", "2024-05-12 16:45:00",
    ),
    _tsv("105", "eng", "Practice makes perfect.", r"\N", "0000-00-00 00:00:00", r"\N"),
    _tsv(
        "106", "eng", "Could you speak a little more slowly, please?",
        "carol", "2024-06-20 10:00:00", "2024-06-21 10:00:00",
    ),
    _tsv(
        "107", "eng", 'She said, "Let\'s grab a coffee after class!"',
        "carol", "2024-07-08 13:10:00", "2024-07-08 13:10:00",
    ),
    _tsv(
        "108", "eng", "Winter in Sweden is dark but cozy.",
        "alice", "2024-11-01 18:00:00", "2024-11-02 09:00:00",
    ),
    _tsv(
        "109", "eng", "This sentence has no translations yet.",
        "dave", "2025-01-15 12:00:00", "2025-01-15 12:00:00",
    ),
    _tsv(
        "110", "eng", "How do you pronounce this word?",
        "alice", "2025-02-10 15:30:00", "2025-02-10 15:30:00",
    ),
    # Swedish sentences (201-210)
    _tsv("201", "swe", "God morgon!", "erik", "2024-01-11 08:15:00", "2024-01-11 08:15:00"),
    _tsv(
        "202", "swe", "Var ligger närmaste tågstation?",
        "erik", "2024-02-15 10:00:00", "2024-03-02 10:30:00",
    ),
    _tsv(
        "203", "swe", "Jag studerar språkteknologi i Uppsala.",
        "astrid", "2024-04-06 15:00:00", "2024-04-06 15:00:00",
    ),
    _tsv(
        "204", "swe", "Tåget avgår klockan 14:30 från spår 3.",
        "astrid", "2024-05-13 17:00:00", "2024-05-13 17:00:00",
    ),
    _tsv("205", "swe", "Övning ger färdighet.", r"\N", "2024-05-20 07:00:00", r"\N"),
    _tsv(
        "206", "swe", "Kan du tala lite långsammare, tack?",
        "sven", "2024-06-21 11:00:00", "2024-06-21 11:00:00",
    ),
    _tsv(
        "207", "swe", 'Hon sa: "Ska vi ta en fika efter lektionen?"',
        "sven", "2024-07-09 14:00:00", "2024-07-09 14:00:00",
    ),
    _tsv(
        "208", "swe", "Vintern i Sverige är mörk men mysig.",
        "astrid", "2024-11-03 19:00:00", "2024-11-04 08:00:00",
    ),
    _tsv(
        "209", "swe", "Den här meningen saknar översättning.",
        "erik", "2025-01-20 09:00:00", "2025-01-20 09:00:00",
    ),
    _tsv(
        "210", "swe", "Hur uttalar man det här ordet?",
        "astrid", "2025-02-11 16:00:00", "2025-02-11 16:00:00",
    ),
    # Japanese sentences (301-310)
    _tsv(
        "301", "jpn", "おはようございます！",
        "yuki", "2024-01-12 07:30:00", "2024-01-12 07:30:00",
    ),
    _tsv(
        "302", "jpn", "一番近い駅はどこですか？",
        "yuki", "2024-02-16 11:00:00", "2024-03-03 12:00:00",
    ),
    _tsv(
        "303", "jpn", "私はウプサラで言語テクノロジーを学んでいます。",
        "kenji", "2024-04-07 16:00:00", "2024-04-07 16:00:00",
    ),
    _tsv(
        "304", "jpn", "電車は14時30分に3番線から出発します。",
        "kenji", "2024-05-14 18:00:00", "2024-05-14 18:00:00",
    ),
    _tsv("305", "jpn", "継続は力なり。", r"\N", "0000-00-00 00:00:00", r"\N"),
    _tsv(
        "306", "jpn", "もう少しゆっくり話していただけますか？",
        "hana", "2024-06-22 12:00:00", "2024-06-22 12:00:00",
    ),
    _tsv(
        "307", "jpn", "彼女は「授業のあとでコーヒーを飲もう！」と言った。",
        "hana", "2024-07-10 15:00:00", "2024-07-10 15:00:00",
    ),
    _tsv(
        "308", "jpn", "スウェーデンの冬は暗いけれど心地よい。",
        "kenji", "2024-11-05 20:00:00", "2024-11-05 20:00:00",
    ),
    _tsv(
        "309", "jpn", "この例文にはまだ翻訳がありません。",
        "yuki", "2025-01-25 10:00:00", "2025-01-25 10:00:00",
    ),
    _tsv(
        "310", "jpn", "この単語はどう発音しますか？",
        "hana", "2025-02-12 17:00:00", "2025-02-12 17:00:00",
    ),
    # Out-of-scope language row to verify ingestion filtering
    _tsv("401", "fra", "Bonjour !", "marie", "2024-01-10 08:00:00", "2024-01-10 08:00:00"),
]

FIXTURE_LINKS_TSV: list[str] = [
    # Bidirectional eng <-> swe (101..108 <-> 201..208)
    "101\t201", "201\t101",
    "102\t202", "202\t102",
    "103\t203", "203\t103",
    "104\t204", "204\t104",
    "105\t205", "205\t105",
    "106\t206", "206\t106",
    "107\t207", "207\t107",
    "108\t208", "208\t108",
    # Asymmetric (one-way) link to exercise dbt link-symmetry checks
    "110\t210",
    # Bidirectional eng <-> jpn (101..106, 110 <-> 301..306, 310)
    "101\t301", "301\t101",
    "102\t302", "302\t102",
    "103\t303", "303\t103",
    "104\t304", "304\t104",
    "105\t305", "305\t105",
    "106\t306", "306\t106",
    "110\t310", "310\t110",
    # Direct swe <-> jpn links (sparser than eng pairs, realistic!)
    "201\t301", "301\t201",
    "203\t303", "303\t203",
    "208\t308", "308\t208",
    # Out-of-scope French link (must be filtered out)
    "101\t401", "401\t101",
]

FIXTURE_TAGS_TSV: list[str] = [
    "101\tgreeting",
    "201\tgreeting",
    "301\tgreeting",
    "102\ttravel",
    "202\ttravel",
    "302\ttravel",
    "105\tproverb",
    "205\tproverb",
    "305\tproverb",
    "107\tcolloquial",
    "207\tcolloquial",
    "207\tneeds native check",
    "308\tneeds native check",
    "109\t@needs native check",
]

FIXTURE_AUDIO_TSV: list[str] = [
    "101\t5001\tspeaker_en\tCC-BY 2.0 FR\thttps://tatoeba.org/user/speaker_en",
    "102\t5002\tspeaker_en\tCC-BY 2.0 FR\thttps://tatoeba.org/user/speaker_en",
    "103\t5003\tspeaker_en\tCC0\t\\N",
    "106\t5004\tspeaker_en\tCC0\t\\N",
    "110\t5005\tspeaker_en\tCC-BY 2.0 FR\thttps://tatoeba.org/user/speaker_en",
    "201\t6001\tspeaker_sv\tCC0\t\\N",
    "202\t6002\tspeaker_sv\tCC0\t\\N",
    "203\t6003\tspeaker_sv\tCC-BY 2.0 FR\thttps://tatoeba.org/user/speaker_sv",
    "206\t6004\tspeaker_sv\tCC0\t\\N",
    "301\t7001\tspeaker_ja\tCC0\t\\N",
    "302\t7002\tspeaker_ja\tCC-BY 2.0 FR\thttps://tatoeba.org/user/speaker_ja",
    "303\t7003\tspeaker_ja\tCC0\t\\N",
    "306\t7004\tspeaker_ja\tCC0\t\\N",
    "310\t7005\tspeaker_ja\tCC0\t\\N",
]


def run_fixtures_mode(output_dir: Path) -> dict[str, int]:
    """Build deterministic offline fixture Parquet files for CI and fast local dev."""
    kept_ids = extract_sentences_from_lines(
        FIXTURE_SENTENCES_TSV,
        output_dir / "raw_sentences.parquet",
        target_languages=DEFAULT_TARGET_LANGUAGES,
    )
    links_count = extract_links_from_lines(
        FIXTURE_LINKS_TSV, kept_ids, output_dir / "raw_links.parquet"
    )
    tags_count = extract_tags_from_lines(
        FIXTURE_TAGS_TSV, kept_ids, output_dir / "raw_tags.parquet"
    )
    audio_count = extract_audio_from_lines(
        FIXTURE_AUDIO_TSV, kept_ids, output_dir / "raw_sentence_audio.parquet"
    )
    features_count = build_text_features_parquet(
        output_dir / "raw_sentences.parquet",
        output_dir / "raw_sentence_text_features.parquet",
    )
    speech_counts = build_synthetic_speech_parquet(
        output_dir / "raw_sentences.parquet",
        output_dir / "raw_sentence_audio.parquet",
        output_dir,
        config=SyntheticSpeechConfig(num_learners=18, num_base_events=240, seed=42),
    )

    return {
        "raw_sentences": len(kept_ids),
        "raw_links": links_count,
        "raw_tags": tags_count,
        "raw_sentence_audio": audio_count,
        "raw_sentence_text_features": features_count,
        **speech_counts,
    }


def run_full_mode(
    download_dir: Path,
    output_dir: Path,
    *,
    force_download: bool = False,
) -> dict[str, int]:
    """Download real Tatoeba weekly exports, enrich with text features, and generate telemetry."""
    tatoeba_counts = ingest_tatoeba(
        download_dir,
        output_dir,
        target_languages=DEFAULT_TARGET_LANGUAGES,
        force_download=force_download,
    )
    features_count = build_text_features_parquet(
        output_dir / "raw_sentences.parquet",
        output_dir / "raw_sentence_text_features.parquet",
    )
    speech_counts = build_synthetic_speech_parquet(
        output_dir / "raw_sentences.parquet",
        output_dir / "raw_sentence_audio.parquet",
        output_dir,
        config=SyntheticSpeechConfig(num_learners=120, num_base_events=5_000, seed=42),
    )
    return {
        **tatoeba_counts,
        "raw_sentence_text_features": features_count,
        **speech_counts,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Ingest Tatoeba open corpus + synthetic learner speech telemetry into Parquet."
    )
    parser.add_argument(
        "--mode",
        choices=("fixtures", "full"),
        default="fixtures",
        help="'fixtures' writes compact offline CI data; 'full' downloads live Tatoeba dumps.",
    )
    parser.add_argument(
        "--force-download",
        action="store_true",
        help="Re-download Tatoeba archives even if cached in data/downloads/ (full mode only).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if args.mode == "fixtures":
        out_dir = PROJECT_ROOT / "data" / "fixtures"
        counts = run_fixtures_mode(out_dir)
    else:
        out_dir = PROJECT_ROOT / "data" / "raw"
        dl_dir = PROJECT_ROOT / "data" / "downloads"
        counts = run_full_mode(dl_dir, out_dir, force_download=args.force_download)

    print(f"Ingestion complete ({args.mode} mode) -> {out_dir}")
    for table_name, row_count in counts.items():
        print(f"  - {table_name}: {row_count:,} rows")


if __name__ == "__main__":
    main()
