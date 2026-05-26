from __future__ import annotations

import atexit
import argparse
import csv
import json
import logging
import os
import re
import subprocess
import sys
import time
import unicodedata
from collections import Counter, defaultdict
from contextlib import ExitStack
from dataclasses import dataclass, field
from datetime import date, datetime
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Callable


"""
Production-ready streaming pipeline for arXiv NDJSON bibliometric filtering.

Usage:
    python arxiv_bibliometric_pipeline.py

Optional sample run:
    python arxiv_bibliometric_pipeline.py --limit 50000 --progress-every 10000
"""


# ============================================================================
# Configuration
# Edit these values first if you want to change file locations or term sets.
# ============================================================================

INPUT_FILE = Path("Data Export") / "arxiv-metadata-oai-snapshot.json"
OUTPUT_ROOT = Path("outputs")
SUMMARIES_DIRNAME = "summaries"
FILTERED_JSONL_DIRNAME = "filtered_jsonl"
FILTERED_CSV_DIRNAME = "filtered_csv"
TERM_FREQUENCIES_DIRNAME = "term_frequencies"
ANALYSIS_DIRNAME = "analysis"
VOSVIEWER_DIRNAME = "vosviewer"
LOGS_DIRNAME = "logs"

PROGRESS_EVERY = 100_000
TOP_NGRAMS = 100
TOP_CATEGORIES = 30
TOP_KEYWORD_TERMS = 30
TITLE_SAMPLE_SIZE = 30
TOP_VOSVIEWER_TERMS = 140
TOP_COWORD_LINKS = 1_500
MIN_VOSVIEWER_TERM_OCCURRENCES = 2

# The full snapshot is large enough that n-gram counting should be memory-aware.
# These counters keep exact counts for the retained heavy hitters and prune infrequent
# entries when the vocabulary grows beyond the configured threshold.
FULL_DATASET_NGRAM_LIMITS = {
    1: {"max_size": 200_000, "prune_to": 120_000},
    2: {"max_size": 250_000, "prune_to": 150_000},
    3: {"max_size": 250_000, "prune_to": 150_000},
}

# Filtered datasets are expected to be much smaller, so exact counters are safe.
FILTERED_DATASET_NGRAM_LIMITS = {
    1: {"max_size": 0, "prune_to": 0},
    2: {"max_size": 0, "prune_to": 0},
    3: {"max_size": 0, "prune_to": 0},
}

# British/American normalization rules used before matching and n-gram cleaning.
SPELLING_NORMALIZATION_RULES = (
    (re.compile(r"\borganisationally\b"), "organizationally"),
    (re.compile(r"\borganisational\b"), "organizational"),
    (re.compile(r"\borganisations\b"), "organizations"),
    (re.compile(r"\borganisation\b"), "organization"),
    (re.compile(r"\boptimisation\b"), "optimization"),
    (re.compile(r"\bdigitisation\b"), "digitization"),
    (re.compile(r"\bdigitise\b"), "digitize"),
    (re.compile(r"\bbehaviour\b"), "behavior"),
    (re.compile(r"\bfulfilment\b"), "fulfillment"),
)

STOPWORDS = {
    "a",
    "about",
    "above",
    "after",
    "again",
    "against",
    "all",
    "am",
    "an",
    "and",
    "any",
    "are",
    "as",
    "at",
    "be",
    "because",
    "been",
    "before",
    "being",
    "below",
    "between",
    "both",
    "but",
    "by",
    "can",
    "could",
    "did",
    "do",
    "does",
    "doing",
    "down",
    "during",
    "each",
    "few",
    "for",
    "from",
    "further",
    "had",
    "has",
    "have",
    "having",
    "he",
    "her",
    "here",
    "hers",
    "herself",
    "him",
    "himself",
    "his",
    "how",
    "i",
    "if",
    "in",
    "into",
    "is",
    "it",
    "its",
    "itself",
    "just",
    "me",
    "more",
    "most",
    "my",
    "myself",
    "no",
    "nor",
    "not",
    "now",
    "of",
    "off",
    "on",
    "once",
    "only",
    "or",
    "other",
    "our",
    "ours",
    "ourselves",
    "out",
    "over",
    "own",
    "s",
    "same",
    "she",
    "should",
    "so",
    "some",
    "such",
    "t",
    "than",
    "that",
    "the",
    "their",
    "theirs",
    "them",
    "themselves",
    "then",
    "there",
    "these",
    "they",
    "this",
    "those",
    "through",
    "to",
    "too",
    "under",
    "until",
    "up",
    "very",
    "was",
    "we",
    "were",
    "what",
    "when",
    "where",
    "which",
    "while",
    "who",
    "whom",
    "why",
    "will",
    "with",
    "you",
    "your",
    "yours",
    "yourself",
    "yourselves",
}

# Canonical labels are what will appear in hit columns and summaries.
KEYWORD_GROUPS = {
    "ai": {
        "display_name": "AI",
        "terms": {
            "artificial intelligence": ["artificial intelligence"],
            "ai": ["ai"],
            "machine learning": ["machine learning"],
            "deep learning": ["deep learning"],
            "neural network": ["neural network", "neural networks"],
            "large language model": ["large language model", "large language models"],
            "llm": ["llm", "llms"],
            "generative ai": ["generative ai"],
            "computer vision": ["computer vision"],
            "natural language processing": ["natural language processing"],
            "nlp": ["nlp"],
            "reinforcement learning": ["reinforcement learning"],
            "expert system": ["expert system", "expert systems"],
        },
    },
    "scm": {
        "display_name": "Supply Chain / SCM",
        "terms": {
            "supply chain": ["supply chain"],
            "supply chain management": ["supply chain management"],
            "logistics": ["logistics"],
            "inventory management": ["inventory management"],
            "inventory control": ["inventory control"],
            "operations management": ["operations management"],
            "demand planning": ["demand planning"],
            "demand forecasting": ["demand forecasting"],
            "warehouse": ["warehouse", "warehousing"],
            "procurement": ["procurement"],
            "sourcing": ["sourcing"],
            "freight": ["freight"],
            "transportation management": ["transportation management"],
            "supplier management": ["supplier management"],
            "supplier selection": ["supplier selection"],
            "distribution network": ["distribution network", "distribution networks"],
            "distribution channel": ["distribution channel", "distribution channels"],
            "supply network": ["supply network", "supply networks"],
        },
    },
    "leadership": {
        "display_name": "Leadership",
        "terms": {
            "leadership": ["leadership"],
            "transformational leadership": ["transformational leadership"],
            "strategic leadership": ["strategic leadership"],
            "ethical leadership": ["ethical leadership"],
            "leadership style": ["leadership style", "leadership styles"],
            "leadership engagement": ["leadership engagement"],
            "top management support": ["top management support"],
            "executive support": ["executive support"],
            "managerial support": ["managerial support"],
            "senior management": ["senior management"],
            "decision making": ["decision making", "decision-making"],
            "strategic direction": ["strategic direction"],
        },
    },
    "change": {
        "display_name": "Change Management",
        "terms": {
            "change management": ["change management"],
            "organizational change": ["organizational change", "organisational change"],
            "digital transformation": ["digital transformation"],
            "transformation": ["transformation"],
            "implementation": ["implementation"],
            "adoption": ["adoption"],
            "resistance to change": ["resistance to change"],
            "stakeholder engagement": ["stakeholder engagement"],
            "training": ["training"],
            "communication": ["communication"],
            "organizational adaptation": ["organizational adaptation", "organisational adaptation"],
        },
    },
    "readiness": {
        "display_name": "Readiness",
        "terms": {
            "organizational readiness": ["organizational readiness", "organisational readiness"],
            "technology readiness": ["technology readiness"],
            "digital readiness": ["digital readiness"],
            "ai readiness": ["ai readiness"],
            "adoption readiness": ["adoption readiness"],
            "implementation readiness": ["implementation readiness"],
            "capability development": ["capability development"],
            "absorptive capacity": ["absorptive capacity"],
            "digital maturity": ["digital maturity"],
        },
    },
    "governance": {
        "display_name": "Governance / Ethics",
        "terms": {
            "governance": ["governance"],
            "data governance": ["data governance"],
            "responsible ai": ["responsible ai"],
            "ethical ai": ["ethical ai"],
            "accountability": ["accountability"],
            "transparency": ["transparency"],
            "fairness": ["fairness"],
            "trust": ["trust"],
            "risk management": ["risk management"],
            "decision governance": ["decision governance"],
        },
    },
}

OPERATIONAL_SCM_TERMS = frozenset(
    {
        "supply chain",
        "supply chain management",
        "logistics",
        "inventory management",
        "inventory control",
        "procurement",
        "freight",
        "transportation management",
        "supplier management",
        "supplier selection",
        "demand planning",
        "operations management",
    }
)

FOCUSED_OPERATIONAL_SCM_TERMS = frozenset(
    {
        "supply chain",
        "supply chain management",
        "inventory management",
        "inventory control",
        "procurement",
        "supplier management",
        "supplier selection",
        "demand planning",
        "transportation management",
    }
)

TITLE_LEVEL_OPERATIONAL_SCM_TERMS = frozenset(
    {
        "logistics",
        "freight",
        "operations management",
    }
)

STRICT_ORGANISATIONAL_TERMS = {
    "leadership": frozenset(
        {
            "leadership",
            "transformational leadership",
            "strategic leadership",
            "ethical leadership",
            "leadership style",
            "leadership engagement",
            "top management support",
            "executive support",
            "managerial support",
            "senior management",
            "strategic direction",
        }
    ),
    "change": frozenset(
        {
            "change management",
            "organizational change",
            "digital transformation",
            "transformation",
            "resistance to change",
            "stakeholder engagement",
            "organizational adaptation",
        }
    ),
    "readiness": frozenset(
        {
            "organizational readiness",
            "technology readiness",
            "digital readiness",
            "ai readiness",
            "adoption readiness",
            "implementation readiness",
            "capability development",
            "absorptive capacity",
            "digital maturity",
        }
    ),
    "governance": frozenset(
        {
            "governance",
            "data governance",
            "responsible ai",
            "ethical ai",
            "accountability",
            "transparency",
            "fairness",
            "risk management",
            "decision governance",
        }
    ),
}

TECHNICAL_SUPPLY_CHAIN_EXCLUSION_PATTERNS = tuple(
    re.compile(pattern)
    for pattern in (
        r"\bsoftware supply chain\b",
        r"\bmodel supply chain\b",
        r"\bmachine learning model supply chain\b",
        r"\bml supply chain\b",
        r"\bai supply chain\b",
        r"\bartificial intelligence supply chain\b",
        r"\bdata supply chain\b",
        r"\bsupply chain attack\b",
        r"\bsupply chain attacks\b",
        r"\bsupply chain compromise\b",
        r"\bsupply chain poisoning\b",
        r"\bsupply chain vulnerability\b",
        r"\bsupply chain vulnerabilities\b",
        r"\blogic locking\b",
        r"\bhardware trojan\b",
        r"\bbackdoor\b",
        r"\bmalware\b",
        r"\bintrusion detection\b",
        r"\bdata warehouse\b",
        r"\bmachine learning warehouse\b",
    )
)

CONCEPT_GROUP_CLUSTERS = {
    "ai": 1,
    "scm": 2,
    "leadership": 3,
    "change": 4,
    "readiness": 5,
    "governance": 6,
    "concept": 7,
}

CONCEPT_GROUP_LABELS = {
    "ai": "AI keyword",
    "scm": "Supply chain keyword",
    "leadership": "Leadership keyword",
    "change": "Change management keyword",
    "readiness": "Readiness keyword",
    "governance": "Governance / ethics keyword",
    "concept": "Abstract/title concept",
}

GENERIC_CONCEPT_TERMS = frozenset(
    {
        "paper",
        "study",
        "studies",
        "result",
        "results",
        "method",
        "methods",
        "approach",
        "approaches",
        "model",
        "models",
        "system",
        "systems",
        "using",
        "based",
        "propose",
        "proposed",
        "novel",
        "new",
        "show",
        "demonstrate",
        "different",
        "several",
        "first",
        "two",
        "three",
        "also",
        "however",
        "problem",
        "problems",
        "performance",
        "framework",
        "frameworks",
    }
)

CSV_COLUMNS = [
    "id",
    "title",
    "abstract",
    "authors",
    "categories",
    "doi",
    "journal_ref",
    "first_submission_date",
    "first_submission_year",
    "update_date",
    "ai_terms_hit",
    "scm_terms_hit",
    "leadership_terms_hit",
    "change_terms_hit",
    "readiness_terms_hit",
    "governance_terms_hit",
    "organisational_signal",
    "management_scm_signal",
    "focused_management_scm_signal",
    "strict_organisational_signal",
    "technical_supply_chain_exclusion",
    "thesis_corpus_eligible",
    "word_count_abstract",
]

SIGNAL_GROUPS = ("ai", "scm", "leadership", "change", "readiness", "governance")

SEARCHABLE_FIELDS = ("title", "abstract", "categories")
NGRAM_FIELDS = ("title", "abstract")
EXPLICIT_SUPPLY_CHAIN_PHRASE = "supply chain"


WORD_RE = re.compile(r"[a-z]+")
WHITESPACE_RE = re.compile(r"\s+")
NON_LETTER_RE = re.compile(r"[^a-z\s]")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Stream the arXiv NDJSON snapshot and export bibliometric subsets."
    )
    parser.add_argument("--input", type=Path, default=INPUT_FILE, help="Path to the NDJSON input file.")
    parser.add_argument(
        "--output-root",
        type=Path,
        default=OUTPUT_ROOT,
        help="Root folder for all output subdirectories.",
    )
    parser.add_argument(
        "--progress-every",
        type=int,
        default=PROGRESS_EVERY,
        help="Print progress every N successfully parsed records.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Optional record limit for testing. Use 0 to process the full file.",
    )
    return parser.parse_args()


def normalize_whitespace(value: str) -> str:
    return WHITESPACE_RE.sub(" ", value).strip()


def safe_string(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return normalize_whitespace(value)
    return normalize_whitespace(str(value))


def normalize_for_matching(value: str) -> str:
    text = unicodedata.normalize("NFKC", value).lower()
    text = text.replace("&", " and ")
    text = text.replace("/", " ")
    text = text.replace("-", " ")
    for pattern, replacement in SPELLING_NORMALIZATION_RULES:
        text = pattern.sub(replacement, text)
    text = NON_LETTER_RE.sub(" ", text)
    return normalize_whitespace(text)


def tokenize_for_matching(value: str) -> list[str]:
    if not value:
        return []
    return WORD_RE.findall(value)


def tokens_for_ngrams(value: str) -> list[str]:
    normalized = normalize_for_matching(value)
    return [
        token
        for token in tokenize_for_matching(normalized)
        if token not in STOPWORDS and len(token) > 1
    ]


def count_words(value: str) -> int:
    return len(WORD_RE.findall(normalize_for_matching(value)))


def parse_first_submission(record: dict[str, Any]) -> date | None:
    versions = record.get("versions") or []
    if not isinstance(versions, list) or not versions:
        return None
    first_version = versions[0] or {}
    created = first_version.get("created")
    if not created:
        return None
    try:
        return parsedate_to_datetime(created).date()
    except (TypeError, ValueError, IndexError):
        return None


def parse_update_date(record: dict[str, Any]) -> date | None:
    value = safe_string(record.get("update_date"))
    if not value:
        return None
    try:
        return date.fromisoformat(value)
    except ValueError:
        return None


def derive_authors(record: dict[str, Any]) -> str:
    authors = safe_string(record.get("authors"))
    if authors:
        return authors

    authors_parsed = record.get("authors_parsed") or []
    if not isinstance(authors_parsed, list):
        return ""

    names: list[str] = []
    for author_parts in authors_parsed:
        if not isinstance(author_parts, list):
            continue
        names.append(" ".join(part.strip() for part in author_parts if safe_string(part)))
    return "; ".join(name for name in names if name)


def counter_median(freq_counter: Counter[int], count: int) -> float:
    if count == 0:
        return 0.0

    midpoint_one = (count - 1) // 2
    midpoint_two = count // 2
    running = 0
    first_value: int | None = None
    second_value: int | None = None

    for value in sorted(freq_counter):
        running += freq_counter[value]
        if first_value is None and running > midpoint_one:
            first_value = value
        if running > midpoint_two:
            second_value = value
            break

    assert first_value is not None
    assert second_value is not None
    return (first_value + second_value) / 2


def format_pct(numerator: int, denominator: int) -> str:
    if denominator == 0:
        return "0.00%"
    return f"{(numerator / denominator) * 100:.2f}%"


def table_from_counter(counter: Counter[str], top_n: int, label_header: str = "Item") -> str:
    if not counter:
        return "_No data available._"
    lines = [f"| Rank | {label_header} | Count |", "|---:|---|---:|"]
    for rank, (label, count) in enumerate(counter.most_common(top_n), start=1):
        lines.append(f"| {rank} | {label} | {count:,} |")
    return "\n".join(lines)


def table_from_years(counter: Counter[int]) -> str:
    if not counter:
        return "_No year data available._"
    lines = ["| Year | Records |", "|---:|---:|"]
    for year in sorted(counter):
        lines.append(f"| {year} | {counter[year]:,} |")
    return "\n".join(lines)


def titles_markdown(titles: list[str]) -> str:
    if not titles:
        return "_No titles available._"
    return "\n".join(f"- {title}" for title in titles)


def serialise_counter(counter: Counter[str], top_n: int) -> list[dict[str, Any]]:
    return [{"term": label, "count": count} for label, count in counter.most_common(top_n)]


def make_ngrams(tokens: list[str], n: int) -> set[str]:
    if len(tokens) < n:
        return set()
    if n == 1:
        return set(tokens)
    return {" ".join(tokens[index : index + n]) for index in range(len(tokens) - n + 1)}


def has_any_term(hits: list[str], allowed_terms: frozenset[str]) -> bool:
    return any(term in allowed_terms for term in hits)


def strict_hits_by_group(hits: dict[str, list[str]]) -> dict[str, list[str]]:
    return {
        group_key: [term for term in hits.get(group_key, []) if term in strict_terms]
        for group_key, strict_terms in STRICT_ORGANISATIONAL_TERMS.items()
    }


def matches_technical_supply_chain_exclusion(normalized_text: str) -> bool:
    return any(pattern.search(normalized_text) for pattern in TECHNICAL_SUPPLY_CHAIN_EXCLUSION_PATTERNS)


def is_useful_concept_ngram(term: str) -> bool:
    tokens = term.split()
    if len(tokens) < 2:
        return False
    if all(token in GENERIC_CONCEPT_TERMS for token in tokens):
        return False
    if tokens[0] in GENERIC_CONCEPT_TERMS and tokens[-1] in GENERIC_CONCEPT_TERMS:
        return False
    return True


def concept_terms_for_record(record: "PreparedRecord") -> dict[str, str]:
    terms: dict[str, str] = {}
    for group_key, hits in record.hits.items():
        for hit in hits:
            terms[hit] = group_key

    for n in (2, 3):
        for ngram in make_ngrams(record.ngram_tokens, n):
            if is_useful_concept_ngram(ngram):
                terms.setdefault(ngram, "concept")

    return terms


def format_float(value: float) -> str:
    return f"{value:.4f}".rstrip("0").rstrip(".")


class KeywordMatcher:
    def __init__(self, keyword_groups: dict[str, dict[str, Any]]) -> None:
        self.group_terms: dict[str, list[tuple[str, list[str], list[str]]]] = {}
        self.display_names: dict[str, str] = {}

        for group_key, group_config in keyword_groups.items():
            self.display_names[group_key] = group_config["display_name"]
            compiled_terms: list[tuple[str, list[str], list[str]]] = []
            for canonical_label, aliases in group_config["terms"].items():
                token_aliases: list[str] = []
                phrase_aliases: list[str] = []
                all_aliases = [canonical_label, *aliases]
                seen_aliases: set[str] = set()
                for alias in all_aliases:
                    normalized_alias = normalize_for_matching(alias)
                    if not normalized_alias or normalized_alias in seen_aliases:
                        continue
                    seen_aliases.add(normalized_alias)
                    if " " in normalized_alias:
                        phrase_aliases.append(normalized_alias)
                    else:
                        token_aliases.append(normalized_alias)
                compiled_terms.append((normalize_for_matching(canonical_label), phrase_aliases, token_aliases))
            self.group_terms[group_key] = compiled_terms

    def match(self, normalized_text: str, token_set: set[str]) -> dict[str, list[str]]:
        padded_text = f" {normalized_text} " if normalized_text else " "
        hit_map: dict[str, list[str]] = {}
        for group_key, compiled_terms in self.group_terms.items():
            hits: list[str] = []
            for canonical_label, phrase_aliases, token_aliases in compiled_terms:
                phrase_match = any(f" {phrase} " in padded_text for phrase in phrase_aliases)
                token_match = any(token in token_set for token in token_aliases)
                if phrase_match or token_match:
                    hits.append(canonical_label)
            hit_map[group_key] = hits
        return hit_map


class ManagedCounter:
    def __init__(self, max_size: int = 0, prune_to: int = 0) -> None:
        self.counter: Counter[str] = Counter()
        self.max_size = max_size
        self.prune_to = prune_to
        self.prune_events = 0

    def update(self, values: set[str] | list[str]) -> None:
        if not values:
            return
        self.counter.update(values)
        if self.max_size and len(self.counter) > self.max_size:
            self.prune()

    def prune(self) -> None:
        if not self.max_size or not self.prune_to or len(self.counter) <= self.max_size:
            return
        self.counter = Counter(dict(self.counter.most_common(self.prune_to)))
        self.prune_events += 1

    def most_common(self, top_n: int) -> list[tuple[str, int]]:
        return self.counter.most_common(top_n)


class PipelineLock:
    def __init__(self, lock_path: Path) -> None:
        self.lock_path = lock_path
        self.fd: int | None = None

    def acquire(self) -> None:
        if self.lock_path.exists() and self._lock_is_stale():
            self.lock_path.unlink()

        try:
            self.fd = os.open(self.lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError as exc:
            existing = self.lock_path.read_text(encoding="utf-8", errors="replace").strip()
            raise RuntimeError(
                f"Another pipeline run appears to be active. Lock file: {self.lock_path}. "
                f"Existing lock content: {existing}"
            ) from exc

        payload = f"pid={os.getpid()}\nstarted_at={datetime.now().isoformat(timespec='seconds')}\n"
        os.write(self.fd, payload.encode("utf-8"))

    def release(self) -> None:
        if self.fd is not None:
            os.close(self.fd)
            self.fd = None
        try:
            self.lock_path.unlink()
        except FileNotFoundError:
            pass

    def _lock_is_stale(self) -> bool:
        pid = self._read_pid()
        if pid is None:
            return True
        return not process_exists(pid)

    def _read_pid(self) -> int | None:
        try:
            content = self.lock_path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return None
        match = re.search(r"pid=(\d+)", content)
        return int(match.group(1)) if match else None


def process_exists(pid: int) -> bool:
    if pid <= 0:
        return False

    if os.name == "nt":
        completed = subprocess.run(
            ["tasklist", "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"],
            capture_output=True,
            text=True,
            check=False,
        )
        return f'"{pid}"' in completed.stdout

    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


@dataclass
class PreparedRecord:
    source_record: dict[str, Any]
    record_id: str
    title: str
    abstract: str
    authors: str
    categories: str
    category_list: list[str]
    doi: str
    journal_ref: str
    first_submission_date: str
    first_submission_year: int | None
    update_date: str
    word_count_abstract: int
    searchable_text: str
    ngram_tokens: list[str]
    hits: dict[str, list[str]]
    explicit_supply_chain: bool

    @property
    def organisational_signal(self) -> bool:
        return any(self.hits[group] for group in ("leadership", "change", "readiness", "governance"))

    @property
    def management_scm_signal(self) -> bool:
        return has_any_term(self.hits["scm"], OPERATIONAL_SCM_TERMS)

    @property
    def focused_management_scm_signal(self) -> bool:
        if has_any_term(self.hits["scm"], FOCUSED_OPERATIONAL_SCM_TERMS):
            return True
        normalized_title = normalize_for_matching(self.title)
        padded_title = f" {normalized_title} " if normalized_title else " "
        return any(f" {term} " in padded_title for term in TITLE_LEVEL_OPERATIONAL_SCM_TERMS)

    @property
    def strict_organisational_hits(self) -> dict[str, list[str]]:
        return strict_hits_by_group(self.hits)

    @property
    def strict_organisational_signal(self) -> bool:
        return any(self.strict_organisational_hits.values())

    @property
    def technical_supply_chain_exclusion(self) -> bool:
        return matches_technical_supply_chain_exclusion(self.searchable_text)

    @property
    def thesis_corpus_eligible(self) -> bool:
        return (
            self.signal("ai")
            and self.focused_management_scm_signal
            and self.strict_organisational_signal
            and not self.technical_supply_chain_exclusion
        )

    def signal(self, group_key: str) -> bool:
        return bool(self.hits[group_key])

    def to_csv_row(self) -> dict[str, Any]:
        return {
            "id": self.record_id,
            "title": self.title,
            "abstract": self.abstract,
            "authors": self.authors,
            "categories": self.categories,
            "doi": self.doi,
            "journal_ref": self.journal_ref,
            "first_submission_date": self.first_submission_date,
            "first_submission_year": self.first_submission_year or "",
            "update_date": self.update_date,
            "ai_terms_hit": "; ".join(self.hits["ai"]),
            "scm_terms_hit": "; ".join(self.hits["scm"]),
            "leadership_terms_hit": "; ".join(self.hits["leadership"]),
            "change_terms_hit": "; ".join(self.hits["change"]),
            "readiness_terms_hit": "; ".join(self.hits["readiness"]),
            "governance_terms_hit": "; ".join(self.hits["governance"]),
            "organisational_signal": int(self.organisational_signal),
            "management_scm_signal": int(self.management_scm_signal),
            "focused_management_scm_signal": int(self.focused_management_scm_signal),
            "strict_organisational_signal": int(self.strict_organisational_signal),
            "technical_supply_chain_exclusion": int(self.technical_supply_chain_exclusion),
            "thesis_corpus_eligible": int(self.thesis_corpus_eligible),
            "word_count_abstract": self.word_count_abstract,
        }

    def to_json_record(self) -> dict[str, Any]:
        return {
            "id": self.record_id,
            "title": self.title,
            "abstract": self.abstract,
            "authors": self.authors,
            "authors_parsed": self.source_record.get("authors_parsed") or [],
            "categories": self.categories,
            "doi": self.doi,
            "journal_ref": self.journal_ref,
            "versions": self.source_record.get("versions") or [],
            "update_date": self.update_date,
            "first_submission_date": self.first_submission_date,
            "first_submission_year": self.first_submission_year,
            "ai_signal": self.signal("ai"),
            "scm_signal": self.signal("scm"),
            "leadership_signal": self.signal("leadership"),
            "change_signal": self.signal("change"),
            "readiness_signal": self.signal("readiness"),
            "governance_signal": self.signal("governance"),
            "organisational_signal": self.organisational_signal,
            "management_scm_signal": self.management_scm_signal,
            "focused_management_scm_signal": self.focused_management_scm_signal,
            "strict_organisational_signal": self.strict_organisational_signal,
            "technical_supply_chain_exclusion": self.technical_supply_chain_exclusion,
            "thesis_corpus_eligible": self.thesis_corpus_eligible,
            "explicit_supply_chain_signal": self.explicit_supply_chain,
            "ai_terms_hit": self.hits["ai"],
            "scm_terms_hit": self.hits["scm"],
            "leadership_terms_hit": self.hits["leadership"],
            "change_terms_hit": self.hits["change"],
            "readiness_terms_hit": self.hits["readiness"],
            "governance_terms_hit": self.hits["governance"],
            "strict_organisational_terms_hit": self.strict_organisational_hits,
            "word_count_abstract": self.word_count_abstract,
        }


@dataclass
class PipelineMetrics:
    total_records: int = 0
    invalid_json_lines: int = 0
    abstract_present: int = 0
    abstract_missing: int = 0
    abstract_word_total: int = 0
    abstract_word_frequencies: Counter[int] = field(default_factory=Counter)
    doi_present: int = 0
    journal_present: int = 0
    signal_totals: Counter[str] = field(default_factory=Counter)
    screening_totals: Counter[str] = field(default_factory=Counter)
    overlap_counts: Counter[str] = field(default_factory=Counter)

    def observe(self, record: PreparedRecord) -> None:
        self.total_records += 1

        if record.abstract:
            self.abstract_present += 1
            self.abstract_word_total += record.word_count_abstract
            self.abstract_word_frequencies[record.word_count_abstract] += 1
        else:
            self.abstract_missing += 1

        if record.doi:
            self.doi_present += 1
        if record.journal_ref:
            self.journal_present += 1

        has_ai = record.signal("ai")
        has_scm = record.signal("scm")
        has_leadership = record.signal("leadership")
        has_change = record.signal("change")
        has_readiness = record.signal("readiness")
        has_governance = record.signal("governance")
        has_org = record.organisational_signal

        for group_key in SIGNAL_GROUPS:
            if record.signal(group_key):
                self.signal_totals[group_key] += 1

        if record.management_scm_signal:
            self.screening_totals["management_scm_signal"] += 1
        if record.focused_management_scm_signal:
            self.screening_totals["focused_management_scm_signal"] += 1
        if record.strict_organisational_signal:
            self.screening_totals["strict_organisational_signal"] += 1
        if record.technical_supply_chain_exclusion:
            self.screening_totals["technical_supply_chain_exclusion"] += 1
        if record.thesis_corpus_eligible:
            self.screening_totals["thesis_corpus_eligible"] += 1

        if has_ai and not has_scm:
            self.overlap_counts["ai_only"] += 1
        if has_scm and not has_ai:
            self.overlap_counts["scm_only"] += 1
        if has_ai and has_scm:
            self.overlap_counts["ai_scm"] += 1
        if has_ai and has_scm and has_leadership:
            self.overlap_counts["ai_scm_leadership"] += 1
        if has_ai and has_scm and has_change:
            self.overlap_counts["ai_scm_change"] += 1
        if has_ai and has_scm and has_readiness:
            self.overlap_counts["ai_scm_readiness"] += 1
        if has_ai and has_scm and has_governance:
            self.overlap_counts["ai_scm_governance"] += 1
        if has_ai and has_scm and has_org:
            self.overlap_counts["ai_scm_any_org"] += 1
        if has_ai and record.explicit_supply_chain:
            self.overlap_counts["ai_explicit_supply_chain"] += 1
        if has_ai and record.explicit_supply_chain and has_org:
            self.overlap_counts["ai_explicit_supply_chain_any_org"] += 1
        if record.thesis_corpus_eligible:
            self.overlap_counts["ai_management_scm_strict_org_screened"] += 1


class CorpusAccumulator:
    def __init__(
        self,
        dataset_key: str,
        keyword_groups: dict[str, dict[str, Any]],
        ngram_limits: dict[int, dict[str, int]],
        sample_titles_limit: int = 0,
        collect_concepts: bool = False,
    ) -> None:
        self.dataset_key = dataset_key
        self.display_names = {key: config["display_name"] for key, config in keyword_groups.items()}
        self.record_count = 0
        self.records_per_year: Counter[int] = Counter()
        self.signal_records_per_year: dict[str, Counter[int]] = {group_key: Counter() for group_key in SIGNAL_GROUPS}
        self.strict_signal_records_per_year: dict[str, Counter[int]] = {
            group_key: Counter() for group_key in STRICT_ORGANISATIONAL_TERMS
        }
        self.screening_records_per_year: dict[str, Counter[int]] = {
            "explicit_supply_chain": Counter(),
            "management_scm_signal": Counter(),
            "focused_management_scm_signal": Counter(),
            "strict_organisational_signal": Counter(),
            "technical_supply_chain_exclusion": Counter(),
            "thesis_corpus_eligible": Counter(),
        }
        self.all_categories: Counter[str] = Counter()
        self.primary_categories: Counter[str] = Counter()
        self.first_submission_min: date | None = None
        self.first_submission_max: date | None = None
        self.update_date_min: date | None = None
        self.update_date_max: date | None = None
        self.term_hits: dict[str, Counter[str]] = {group_key: Counter() for group_key in keyword_groups}
        self.term_hits_by_year: dict[str, defaultdict[str, Counter[int]]] = {
            group_key: defaultdict(Counter) for group_key in keyword_groups
        }
        self.ngram_counters = {
            n: ManagedCounter(**ngram_limits[n])
            for n in (1, 2, 3)
        }
        self.sample_titles_limit = sample_titles_limit
        self.sample_titles: list[str] = []
        self.collect_concepts = collect_concepts
        self.concept_documents: list[tuple[int | None, set[str]]] = []
        self.concept_groups: dict[str, str] = {}

    def observe(self, record: PreparedRecord) -> None:
        self.record_count += 1

        if record.first_submission_date:
            parsed_first = date.fromisoformat(record.first_submission_date)
            self.first_submission_min = (
                parsed_first if self.first_submission_min is None else min(self.first_submission_min, parsed_first)
            )
            self.first_submission_max = (
                parsed_first if self.first_submission_max is None else max(self.first_submission_max, parsed_first)
            )

        if record.first_submission_year is not None:
            self.records_per_year[record.first_submission_year] += 1
            for group_key in SIGNAL_GROUPS:
                if record.signal(group_key):
                    self.signal_records_per_year[group_key][record.first_submission_year] += 1
            for group_key, hits in record.strict_organisational_hits.items():
                if hits:
                    self.strict_signal_records_per_year[group_key][record.first_submission_year] += 1
            if record.explicit_supply_chain:
                self.screening_records_per_year["explicit_supply_chain"][record.first_submission_year] += 1
            if record.management_scm_signal:
                self.screening_records_per_year["management_scm_signal"][record.first_submission_year] += 1
            if record.focused_management_scm_signal:
                self.screening_records_per_year["focused_management_scm_signal"][record.first_submission_year] += 1
            if record.strict_organisational_signal:
                self.screening_records_per_year["strict_organisational_signal"][record.first_submission_year] += 1
            if record.technical_supply_chain_exclusion:
                self.screening_records_per_year["technical_supply_chain_exclusion"][record.first_submission_year] += 1
            if record.thesis_corpus_eligible:
                self.screening_records_per_year["thesis_corpus_eligible"][record.first_submission_year] += 1

        if record.update_date:
            parsed_update = date.fromisoformat(record.update_date)
            self.update_date_min = parsed_update if self.update_date_min is None else min(self.update_date_min, parsed_update)
            self.update_date_max = parsed_update if self.update_date_max is None else max(self.update_date_max, parsed_update)

        if record.category_list:
            self.primary_categories[record.category_list[0]] += 1
            self.all_categories.update(record.category_list)

        for group_key, hits in record.hits.items():
            if hits:
                self.term_hits[group_key].update(hits)
                if record.first_submission_year is not None:
                    for hit in hits:
                        self.term_hits_by_year[group_key][hit][record.first_submission_year] += 1

        tokens = record.ngram_tokens
        if tokens:
            for n in (1, 2, 3):
                self.ngram_counters[n].update(make_ngrams(tokens, n))

        if self.collect_concepts:
            concepts = concept_terms_for_record(record)
            if concepts:
                self.concept_documents.append((record.first_submission_year, set(concepts)))
                for term, group_key in concepts.items():
                    self.concept_groups.setdefault(term, group_key)

        if self.sample_titles_limit and record.title and len(self.sample_titles) < self.sample_titles_limit:
            self.sample_titles.append(record.title)

    def year_range(self) -> str:
        if self.first_submission_min is None or self.first_submission_max is None:
            return "Unknown"
        return f"{self.first_submission_min.isoformat()} to {self.first_submission_max.isoformat()}"

    def export_term_frequency_payload(self, top_ngrams: int, top_keyword_terms: int) -> dict[str, Any]:
        return {
            "dataset_key": self.dataset_key,
            "record_count": self.record_count,
            "year_range": self.year_range(),
            "records_per_year": [{"year": year, "count": self.records_per_year[year]} for year in sorted(self.records_per_year)],
            "top_categories": serialise_counter(self.all_categories, TOP_CATEGORIES),
            "top_primary_categories": serialise_counter(self.primary_categories, TOP_CATEGORIES),
            "keyword_document_frequencies": {
                group_key: serialise_counter(counter, top_keyword_terms)
                for group_key, counter in self.term_hits.items()
            },
            "screening_counts": {
                "explicit_supply_chain": sum(self.screening_records_per_year["explicit_supply_chain"].values()),
                "management_scm_signal": sum(self.screening_records_per_year["management_scm_signal"].values()),
                "focused_management_scm_signal": sum(
                    self.screening_records_per_year["focused_management_scm_signal"].values()
                ),
                "strict_organisational_signal": sum(
                    self.screening_records_per_year["strict_organisational_signal"].values()
                ),
                "technical_supply_chain_exclusion": sum(
                    self.screening_records_per_year["technical_supply_chain_exclusion"].values()
                ),
                "thesis_corpus_eligible": sum(self.screening_records_per_year["thesis_corpus_eligible"].values()),
            },
            "top_ngrams": {
                "unigrams": serialise_counter(self.ngram_counters[1].counter, top_ngrams),
                "bigrams": serialise_counter(self.ngram_counters[2].counter, top_ngrams),
                "trigrams": serialise_counter(self.ngram_counters[3].counter, top_ngrams),
            },
            "sample_titles": self.sample_titles,
            "ngram_prune_events": {
                "unigrams": self.ngram_counters[1].prune_events,
                "bigrams": self.ngram_counters[2].prune_events,
                "trigrams": self.ngram_counters[3].prune_events,
            },
        }


@dataclass
class DatasetDefinition:
    key: str
    description: str
    predicate: Callable[[PreparedRecord], bool]


class DatasetExporter:
    def __init__(
        self,
        definition: DatasetDefinition,
        output_root: Path,
        keyword_groups: dict[str, dict[str, Any]],
    ) -> None:
        self.definition = definition
        self.accumulator = CorpusAccumulator(
            dataset_key=definition.key,
            keyword_groups=keyword_groups,
            ngram_limits=FILTERED_DATASET_NGRAM_LIMITS,
            sample_titles_limit=TITLE_SAMPLE_SIZE,
            collect_concepts=True,
        )

        jsonl_dir = output_root / FILTERED_JSONL_DIRNAME
        csv_dir = output_root / FILTERED_CSV_DIRNAME
        analysis_dir = output_root / ANALYSIS_DIRNAME
        vosviewer_dir = output_root / VOSVIEWER_DIRNAME
        self.jsonl_path = jsonl_dir / f"{definition.key}.jsonl"
        self.csv_path = csv_dir / f"{definition.key}.csv"
        self.summary_path = output_root / SUMMARIES_DIRNAME / f"{definition.key}_summary.md"
        self.term_frequency_path = output_root / TERM_FREQUENCIES_DIRNAME / f"{definition.key}_term_frequencies.json"
        self.analysis_summary_path = analysis_dir / f"{definition.key}_analysis_summary.md"
        self.records_per_year_path = analysis_dir / f"{definition.key}_records_per_year.csv"
        self.signals_by_year_path = analysis_dir / f"{definition.key}_signals_by_year.csv"
        self.keyword_year_matrix_path = analysis_dir / f"{definition.key}_keyword_year_matrix.csv"
        self.top_terms_path = analysis_dir / f"{definition.key}_top_terms.csv"
        self.coword_edges_path = analysis_dir / f"{definition.key}_coword_edges.csv"
        self.vosviewer_map_path = vosviewer_dir / f"{definition.key}_map.txt"
        self.vosviewer_network_path = vosviewer_dir / f"{definition.key}_network.txt"

        self.jsonl_handle = None
        self.csv_handle = None
        self.csv_writer: csv.DictWriter | None = None

    def open(self, stack: ExitStack) -> None:
        self.jsonl_handle = stack.enter_context(self.jsonl_path.open("w", encoding="utf-8"))
        self.csv_handle = stack.enter_context(self.csv_path.open("w", encoding="utf-8", newline=""))
        self.csv_writer = csv.DictWriter(self.csv_handle, fieldnames=CSV_COLUMNS)
        self.csv_writer.writeheader()

    def matches(self, record: PreparedRecord) -> bool:
        return self.definition.predicate(record)

    def write(self, record: PreparedRecord) -> None:
        assert self.jsonl_handle is not None
        assert self.csv_writer is not None
        self.jsonl_handle.write(json.dumps(record.to_json_record(), ensure_ascii=False) + "\n")
        self.csv_writer.writerow(record.to_csv_row())
        self.accumulator.observe(record)


def prepare_record(record: dict[str, Any], matcher: KeywordMatcher) -> PreparedRecord:
    record_id = safe_string(record.get("id"))
    title = safe_string(record.get("title"))
    abstract = safe_string(record.get("abstract"))
    authors = derive_authors(record)
    categories = safe_string(record.get("categories"))
    category_list = categories.split() if categories else []
    doi = safe_string(record.get("doi"))
    journal_ref = safe_string(record.get("journal-ref"))

    first_submission = parse_first_submission(record)
    update_date_value = parse_update_date(record)

    searchable_text = normalize_for_matching(" ".join(safe_string(record.get(field)) for field in SEARCHABLE_FIELDS))
    token_set = set(tokenize_for_matching(searchable_text))
    hits = matcher.match(searchable_text, token_set)

    padded_searchable = f" {searchable_text} " if searchable_text else " "
    explicit_supply_chain = f" {EXPLICIT_SUPPLY_CHAIN_PHRASE} " in padded_searchable

    ngram_text = " ".join(safe_string(record.get(field)) for field in NGRAM_FIELDS)
    ngram_tokens = tokens_for_ngrams(ngram_text)

    return PreparedRecord(
        source_record=record,
        record_id=record_id,
        title=title,
        abstract=abstract,
        authors=authors,
        categories=categories,
        category_list=category_list,
        doi=doi,
        journal_ref=journal_ref,
        first_submission_date=first_submission.isoformat() if first_submission else "",
        first_submission_year=first_submission.year if first_submission else None,
        update_date=update_date_value.isoformat() if update_date_value else "",
        word_count_abstract=count_words(abstract),
        searchable_text=searchable_text,
        ngram_tokens=ngram_tokens,
        hits=hits,
        explicit_supply_chain=explicit_supply_chain,
    )


def dataset_definitions() -> list[DatasetDefinition]:
    return [
        DatasetDefinition(
            key="filtered_ai_scm_core",
            description="AI signal AND SCM signal",
            predicate=lambda record: record.signal("ai") and record.signal("scm"),
        ),
        DatasetDefinition(
            key="filtered_ai_supply_chain_explicit",
            description="AI signal AND exact phrase 'supply chain'",
            predicate=lambda record: record.signal("ai") and record.explicit_supply_chain,
        ),
        DatasetDefinition(
            key="filtered_ai_scm_organisational",
            description="AI signal AND SCM signal AND any organisational signal",
            predicate=lambda record: record.signal("ai") and record.signal("scm") and record.organisational_signal,
        ),
        DatasetDefinition(
            key="filtered_ai_supply_chain_organisational",
            description="AI signal AND exact phrase 'supply chain' AND any organisational signal",
            predicate=lambda record: record.signal("ai") and record.explicit_supply_chain and record.organisational_signal,
        ),
        DatasetDefinition(
            key="filtered_ai_scm_thesis_corpus",
            description=(
                "AI signal AND focused operational SCM signal AND strict organisational signal "
                "AND excludes technical software/model supply-chain false positives"
            ),
            predicate=lambda record: record.thesis_corpus_eligible,
        ),
        DatasetDefinition(
            key="filtered_ai_scm_leadership",
            description="AI signal AND SCM signal AND leadership signal",
            predicate=lambda record: record.signal("ai") and record.signal("scm") and record.signal("leadership"),
        ),
        DatasetDefinition(
            key="filtered_ai_scm_change_readiness_governance",
            description="AI signal AND SCM signal AND at least one of change/readiness/governance",
            predicate=lambda record: record.signal("ai")
            and record.signal("scm")
            and (record.signal("change") or record.signal("readiness") or record.signal("governance")),
        ),
    ]


def build_summary_lines(
    title: str,
    input_path: Path,
    runtime_seconds: float,
    metrics: PipelineMetrics,
    full_accumulator: CorpusAccumulator,
    recommendation_lines: list[str],
) -> list[str]:
    abstract_mean = (metrics.abstract_word_total / metrics.abstract_present) if metrics.abstract_present else 0.0
    abstract_median = counter_median(metrics.abstract_word_frequencies, metrics.abstract_present)

    return [
        f"# {title}",
        "",
        f"- Input file: `{input_path.resolve()}`",
        f"- Total records: **{metrics.total_records:,}**",
        f"- Invalid JSON lines skipped: **{metrics.invalid_json_lines:,}**",
        f"- Runtime: **{runtime_seconds / 60:.2f} minutes**",
        "",
        "## 1. Dataset Coverage",
        "",
        f"- First submission range: **{full_accumulator.year_range()}**",
        f"- Update-date range: **{full_accumulator.update_date_min}** to **{full_accumulator.update_date_max}**",
        "",
        "## 2. Records Per Year",
        "",
        table_from_years(full_accumulator.records_per_year),
        "",
        "## 3. Top arXiv Categories",
        "",
        "### All category tags",
        "",
        table_from_counter(full_accumulator.all_categories, TOP_CATEGORIES, "Category"),
        "",
        "### Primary categories",
        "",
        table_from_counter(full_accumulator.primary_categories, TOP_CATEGORIES, "Primary Category"),
        "",
        "## 4. Metadata Completeness",
        "",
        f"- Abstract present: **{metrics.abstract_present:,}** ({format_pct(metrics.abstract_present, metrics.total_records)})",
        f"- Abstract missing: **{metrics.abstract_missing:,}** ({format_pct(metrics.abstract_missing, metrics.total_records)})",
        f"- Mean abstract length: **{abstract_mean:.1f} words**",
        f"- Median abstract length: **{abstract_median:.0f} words**",
        f"- DOI present: **{metrics.doi_present:,}** ({format_pct(metrics.doi_present, metrics.total_records)})",
        f"- Journal reference present: **{metrics.journal_present:,}** ({format_pct(metrics.journal_present, metrics.total_records)})",
        "",
        "## 5. Signal Coverage",
        "",
        f"- AI signal: **{metrics.signal_totals['ai']:,}** ({format_pct(metrics.signal_totals['ai'], metrics.total_records)})",
        f"- SCM signal: **{metrics.signal_totals['scm']:,}** ({format_pct(metrics.signal_totals['scm'], metrics.total_records)})",
        f"- Leadership signal: **{metrics.signal_totals['leadership']:,}** ({format_pct(metrics.signal_totals['leadership'], metrics.total_records)})",
        f"- Change management signal: **{metrics.signal_totals['change']:,}** ({format_pct(metrics.signal_totals['change'], metrics.total_records)})",
        f"- Readiness signal: **{metrics.signal_totals['readiness']:,}** ({format_pct(metrics.signal_totals['readiness'], metrics.total_records)})",
        f"- Governance / ethics signal: **{metrics.signal_totals['governance']:,}** ({format_pct(metrics.signal_totals['governance'], metrics.total_records)})",
        "",
        "## 6. Overlap Counts",
        "",
        f"- AI only: **{metrics.overlap_counts['ai_only']:,}**",
        f"- SCM only: **{metrics.overlap_counts['scm_only']:,}**",
        f"- AI + SCM: **{metrics.overlap_counts['ai_scm']:,}**",
        f"- AI + SCM + leadership: **{metrics.overlap_counts['ai_scm_leadership']:,}**",
        f"- AI + SCM + change management: **{metrics.overlap_counts['ai_scm_change']:,}**",
        f"- AI + SCM + readiness: **{metrics.overlap_counts['ai_scm_readiness']:,}**",
        f"- AI + SCM + governance/ethics: **{metrics.overlap_counts['ai_scm_governance']:,}**",
        f"- AI + SCM + any organisational signal: **{metrics.overlap_counts['ai_scm_any_org']:,}**",
        f"- AI + explicit 'supply chain': **{metrics.overlap_counts['ai_explicit_supply_chain']:,}**",
        f"- AI + explicit 'supply chain' + any organisational signal: **{metrics.overlap_counts['ai_explicit_supply_chain_any_org']:,}**",
        f"- AI + focused operational SCM + strict organisational signal, screened: **{metrics.overlap_counts['ai_management_scm_strict_org_screened']:,}**",
        "",
        "## 7. Screening Flags",
        "",
        f"- Operational SCM signal: **{metrics.screening_totals['management_scm_signal']:,}** ({format_pct(metrics.screening_totals['management_scm_signal'], metrics.total_records)})",
        f"- Focused operational SCM signal: **{metrics.screening_totals['focused_management_scm_signal']:,}** ({format_pct(metrics.screening_totals['focused_management_scm_signal'], metrics.total_records)})",
        f"- Strict organisational signal: **{metrics.screening_totals['strict_organisational_signal']:,}** ({format_pct(metrics.screening_totals['strict_organisational_signal'], metrics.total_records)})",
        f"- Technical software/model supply-chain exclusion flag: **{metrics.screening_totals['technical_supply_chain_exclusion']:,}** ({format_pct(metrics.screening_totals['technical_supply_chain_exclusion'], metrics.total_records)})",
        f"- Thesis corpus eligible: **{metrics.screening_totals['thesis_corpus_eligible']:,}** ({format_pct(metrics.screening_totals['thesis_corpus_eligible'], metrics.total_records)})",
        "",
        "## 8. Top Keyword Hits",
        "",
        "### AI terms",
        "",
        table_from_counter(full_accumulator.term_hits["ai"], TOP_KEYWORD_TERMS, "AI Term"),
        "",
        "### SCM terms",
        "",
        table_from_counter(full_accumulator.term_hits["scm"], TOP_KEYWORD_TERMS, "SCM Term"),
        "",
        "### Leadership terms",
        "",
        table_from_counter(full_accumulator.term_hits["leadership"], TOP_KEYWORD_TERMS, "Leadership Term"),
        "",
        "### Change management terms",
        "",
        table_from_counter(full_accumulator.term_hits["change"], TOP_KEYWORD_TERMS, "Change Term"),
        "",
        "### Readiness terms",
        "",
        table_from_counter(full_accumulator.term_hits["readiness"], TOP_KEYWORD_TERMS, "Readiness Term"),
        "",
        "### Governance / ethics terms",
        "",
        table_from_counter(full_accumulator.term_hits["governance"], TOP_KEYWORD_TERMS, "Governance Term"),
        "",
        "## 9. Top 100 Unigrams",
        "",
        table_from_counter(full_accumulator.ngram_counters[1].counter, TOP_NGRAMS, "Unigram"),
        "",
        "## 10. Top 100 Bigrams",
        "",
        table_from_counter(full_accumulator.ngram_counters[2].counter, TOP_NGRAMS, "Bigram"),
        "",
        "## 11. Top 100 Trigrams",
        "",
        table_from_counter(full_accumulator.ngram_counters[3].counter, TOP_NGRAMS, "Trigram"),
        "",
        "## 12. Recommendation",
        "",
        *[f"- {line}" for line in recommendation_lines],
        "",
        "## Notes",
        "",
        "- Keyword matching uses title + abstract + categories as searchable text.",
        "- Phrase matching is whitespace-normalized so multi-word concepts are matched as phrases.",
        "- Single-token items such as `ai`, `llm`, and `nlp` are matched as standalone tokens only.",
        "- N-gram frequencies are document frequencies over cleaned title + abstract text, not raw token totals.",
        "- Full-dataset n-gram counters prune low-frequency items to stay memory-safe on the 5GB snapshot.",
    ]


def build_filtered_summary_lines(
    title: str,
    description: str,
    accumulator: CorpusAccumulator,
) -> list[str]:
    screening_counts = {
        key: sum(counter.values())
        for key, counter in accumulator.screening_records_per_year.items()
    }
    return [
        f"# {title}",
        "",
        f"- Filter definition: **{description}**",
        f"- Number of records: **{accumulator.record_count:,}**",
        f"- Year range: **{accumulator.year_range()}**",
        f"- Update-date range: **{accumulator.update_date_min}** to **{accumulator.update_date_max}**",
        f"- Operational SCM signal: **{screening_counts['management_scm_signal']:,}**",
        f"- Focused operational SCM signal: **{screening_counts['focused_management_scm_signal']:,}**",
        f"- Strict organisational signal: **{screening_counts['strict_organisational_signal']:,}**",
        f"- Technical software/model supply-chain exclusion flag: **{screening_counts['technical_supply_chain_exclusion']:,}**",
        f"- Thesis corpus eligible records in this subset: **{screening_counts['thesis_corpus_eligible']:,}**",
        "",
        "## 1. Records Per Year",
        "",
        table_from_years(accumulator.records_per_year),
        "",
        "## 2. Top Categories",
        "",
        "### All category tags",
        "",
        table_from_counter(accumulator.all_categories, TOP_CATEGORIES, "Category"),
        "",
        "### Primary categories",
        "",
        table_from_counter(accumulator.primary_categories, TOP_CATEGORIES, "Primary Category"),
        "",
        "## 3. Top AI Terms",
        "",
        table_from_counter(accumulator.term_hits["ai"], TOP_KEYWORD_TERMS, "AI Term"),
        "",
        "## 4. Top SCM Terms",
        "",
        table_from_counter(accumulator.term_hits["scm"], TOP_KEYWORD_TERMS, "SCM Term"),
        "",
        "## 5. Top Leadership Terms",
        "",
        table_from_counter(accumulator.term_hits["leadership"], TOP_KEYWORD_TERMS, "Leadership Term"),
        "",
        "## 6. Top Change Management Terms",
        "",
        table_from_counter(accumulator.term_hits["change"], TOP_KEYWORD_TERMS, "Change Term"),
        "",
        "## 7. Top Readiness Terms",
        "",
        table_from_counter(accumulator.term_hits["readiness"], TOP_KEYWORD_TERMS, "Readiness Term"),
        "",
        "## 8. Top Governance / Ethics Terms",
        "",
        table_from_counter(accumulator.term_hits["governance"], TOP_KEYWORD_TERMS, "Governance Term"),
        "",
        "## 9. Top 100 Unigrams",
        "",
        table_from_counter(accumulator.ngram_counters[1].counter, TOP_NGRAMS, "Unigram"),
        "",
        "## 10. Top 100 Bigrams",
        "",
        table_from_counter(accumulator.ngram_counters[2].counter, TOP_NGRAMS, "Bigram"),
        "",
        "## 11. Top 100 Trigrams",
        "",
        table_from_counter(accumulator.ngram_counters[3].counter, TOP_NGRAMS, "Trigram"),
        "",
        "## 12. Manual Inspection Sample",
        "",
        titles_markdown(accumulator.sample_titles),
        "",
        "## Notes",
        "",
        "- Term counts are document frequencies within this filtered dataset.",
        "- N-gram frequencies are based on cleaned title + abstract text.",
    ]


def ensure_output_dirs(output_root: Path) -> dict[str, Path]:
    directories = {
        "root": output_root,
        "summaries": output_root / SUMMARIES_DIRNAME,
        "filtered_jsonl": output_root / FILTERED_JSONL_DIRNAME,
        "filtered_csv": output_root / FILTERED_CSV_DIRNAME,
        "term_frequencies": output_root / TERM_FREQUENCIES_DIRNAME,
        "analysis": output_root / ANALYSIS_DIRNAME,
        "vosviewer": output_root / VOSVIEWER_DIRNAME,
        "logs": output_root / LOGS_DIRNAME,
    }
    for path in directories.values():
        path.mkdir(parents=True, exist_ok=True)
    return directories


def configure_logging(logs_dir: Path) -> Path:
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    log_path = logs_dir / f"pipeline_{timestamp}.log"

    logger = logging.getLogger()
    logger.setLevel(logging.INFO)
    logger.handlers.clear()

    formatter = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")

    file_handler = logging.FileHandler(log_path, encoding="utf-8")
    file_handler.setFormatter(formatter)

    stream_handler = logging.StreamHandler(stream=sys.stdout)
    stream_handler.setFormatter(formatter)

    logger.addHandler(file_handler)
    logger.addHandler(stream_handler)
    return log_path


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")


def write_markdown(path: Path, lines: list[str]) -> None:
    path.write_text("\n".join(lines), encoding="utf-8")


def write_csv_rows(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def write_vosviewer_map(path: Path, rows: list[dict[str, Any]]) -> None:
    fieldnames = [
        "id",
        "label",
        "description",
        "cluster",
        "weight<Occurrences>",
        "weight<Total link strength>",
        "score<Avg. publication year>",
    ]
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, delimiter="\t", lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def write_vosviewer_network(path: Path, rows: list[dict[str, Any]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, delimiter="\t", lineterminator="\n")
        for row in rows:
            writer.writerow([row["source_id"], row["target_id"], row["weight"]])


def dataset_use_note(dataset_key: str) -> str:
    notes = {
        "filtered_ai_scm_core": "Broad sensitivity corpus for AI + SCM keyword overlap.",
        "filtered_ai_supply_chain_explicit": "Explicit supply-chain corpus for checking supply-chain phrase relevance.",
        "filtered_ai_scm_organisational": "Broad organisational corpus; useful for sensitivity checks but noisier.",
        "filtered_ai_supply_chain_organisational": "Explicit supply-chain organisational corpus; useful comparison corpus.",
        "filtered_ai_scm_thesis_corpus": "Primary thesis corpus for analysis and discussion.",
        "filtered_ai_scm_leadership": "Leadership-focused sensitivity corpus.",
        "filtered_ai_scm_change_readiness_governance": "Change/readiness/governance-focused sensitivity corpus.",
    }
    return notes.get(dataset_key, "Filtered corpus.")


def records_per_year_rows(accumulator: CorpusAccumulator) -> list[dict[str, Any]]:
    return [
        {"year": year, "records": accumulator.records_per_year[year]}
        for year in sorted(accumulator.records_per_year)
    ]


def signal_year_rows(accumulator: CorpusAccumulator) -> list[dict[str, Any]]:
    years = set(accumulator.records_per_year)
    for counters in accumulator.signal_records_per_year.values():
        years.update(counters)
    for counters in accumulator.strict_signal_records_per_year.values():
        years.update(counters)
    for counters in accumulator.screening_records_per_year.values():
        years.update(counters)

    rows: list[dict[str, Any]] = []
    for year in sorted(years):
        row: dict[str, Any] = {
            "year": year,
            "records": accumulator.records_per_year[year],
        }
        for group_key in SIGNAL_GROUPS:
            row[f"{group_key}_signal"] = accumulator.signal_records_per_year[group_key][year]
        for group_key in STRICT_ORGANISATIONAL_TERMS:
            row[f"{group_key}_strict_signal"] = accumulator.strict_signal_records_per_year[group_key][year]
        for flag_key in accumulator.screening_records_per_year:
            row[flag_key] = accumulator.screening_records_per_year[flag_key][year]
        rows.append(row)
    return rows


def keyword_year_matrix_rows(accumulator: CorpusAccumulator) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for group_key in SIGNAL_GROUPS:
        for term, year_counter in sorted(accumulator.term_hits_by_year[group_key].items()):
            for year in sorted(year_counter):
                rows.append(
                    {
                        "year": year,
                        "group": group_key,
                        "term": term,
                        "records": year_counter[year],
                    }
                )
    return rows


def selected_vosviewer_terms(accumulator: CorpusAccumulator) -> set[str]:
    selected: list[str] = []
    seen: set[str] = set()

    for group_key in SIGNAL_GROUPS:
        for term, count in accumulator.term_hits[group_key].most_common():
            if count < 1 or term in seen:
                continue
            selected.append(term)
            seen.add(term)

    ngram_counter: Counter[str] = Counter()
    ngram_counter.update(accumulator.ngram_counters[2].counter)
    ngram_counter.update(accumulator.ngram_counters[3].counter)

    for term, count in ngram_counter.most_common():
        if len(selected) >= TOP_VOSVIEWER_TERMS:
            break
        if count < MIN_VOSVIEWER_TERM_OCCURRENCES or term in seen:
            continue
        if not is_useful_concept_ngram(term):
            continue
        selected.append(term)
        seen.add(term)

    return set(selected)


def build_coword_outputs(
    accumulator: CorpusAccumulator,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    selected_terms = selected_vosviewer_terms(accumulator)
    occurrences: Counter[str] = Counter()
    year_totals: defaultdict[str, float] = defaultdict(float)
    year_counts: Counter[str] = Counter()
    edges: Counter[tuple[str, str]] = Counter()

    for year, document_terms in accumulator.concept_documents:
        filtered_terms = sorted(term for term in document_terms if term in selected_terms)
        if not filtered_terms:
            continue
        occurrences.update(filtered_terms)
        if year is not None:
            for term in filtered_terms:
                year_totals[term] += year
                year_counts[term] += 1
        for index, source in enumerate(filtered_terms):
            for target in filtered_terms[index + 1 :]:
                edges[(source, target)] += 1

    link_strength: Counter[str] = Counter()
    for (source, target), weight in edges.items():
        link_strength[source] += weight
        link_strength[target] += weight

    sorted_terms = sorted(
        occurrences,
        key=lambda term: (-occurrences[term], -link_strength[term], accumulator.concept_groups.get(term, "concept"), term),
    )
    term_ids = {term: index for index, term in enumerate(sorted_terms, start=1)}

    term_rows: list[dict[str, Any]] = []
    map_rows: list[dict[str, Any]] = []
    for term in sorted_terms:
        group_key = accumulator.concept_groups.get(term, "concept")
        avg_year = (year_totals[term] / year_counts[term]) if year_counts[term] else 0.0
        avg_year_value = format_float(avg_year) if avg_year else ""
        row = {
            "term": term,
            "group": group_key,
            "group_label": CONCEPT_GROUP_LABELS.get(group_key, group_key),
            "occurrences": occurrences[term],
            "total_link_strength": link_strength[term],
            "avg_publication_year": avg_year_value,
        }
        term_rows.append(row)
        map_rows.append(
            {
                "id": term_ids[term],
                "label": term,
                "description": CONCEPT_GROUP_LABELS.get(group_key, group_key),
                "cluster": CONCEPT_GROUP_CLUSTERS.get(group_key, 7),
                "weight<Occurrences>": occurrences[term],
                "weight<Total link strength>": link_strength[term],
                "score<Avg. publication year>": avg_year_value,
            }
        )

    edge_rows: list[dict[str, Any]] = []
    network_rows: list[dict[str, Any]] = []
    for (source, target), weight in edges.most_common(TOP_COWORD_LINKS):
        if source not in term_ids or target not in term_ids:
            continue
        edge_rows.append(
            {
                "source": source,
                "target": target,
                "weight": weight,
                "source_group": accumulator.concept_groups.get(source, "concept"),
                "target_group": accumulator.concept_groups.get(target, "concept"),
            }
        )
        network_rows.append(
            {
                "source_id": term_ids[source],
                "target_id": term_ids[target],
                "weight": weight,
            }
        )

    return term_rows, edge_rows, map_rows, network_rows


def build_dataset_analysis_summary_lines(
    exporter: DatasetExporter,
    term_rows: list[dict[str, Any]],
    edge_rows: list[dict[str, Any]],
) -> list[str]:
    accumulator = exporter.accumulator
    screening_counts = {
        key: sum(counter.values())
        for key, counter in accumulator.screening_records_per_year.items()
    }
    top_terms = ", ".join(row["term"] for row in term_rows[:10]) if term_rows else "No terms available"
    return [
        f"# {exporter.definition.key} Analysis Summary",
        "",
        f"- Dataset definition: **{exporter.definition.description}**",
        f"- Recommended use: **{dataset_use_note(exporter.definition.key)}**",
        f"- Records: **{accumulator.record_count:,}**",
        f"- Year range: **{accumulator.year_range()}**",
        f"- Operational SCM signal: **{screening_counts['management_scm_signal']:,}**",
        f"- Focused operational SCM signal: **{screening_counts['focused_management_scm_signal']:,}**",
        f"- Strict organisational signal: **{screening_counts['strict_organisational_signal']:,}**",
        f"- Technical software/model supply-chain exclusion flag: **{screening_counts['technical_supply_chain_exclusion']:,}**",
        f"- Thesis corpus eligible: **{screening_counts['thesis_corpus_eligible']:,}**",
        "",
        "## Thesis Discussion Cues",
        "",
        f"- Publication trend table: `{exporter.records_per_year_path.name}`",
        f"- Signal evolution table: `{exporter.signals_by_year_path.name}`",
        f"- Keyword-by-year matrix: `{exporter.keyword_year_matrix_path.name}`",
        f"- Top co-word terms: `{exporter.top_terms_path.name}`",
        f"- Co-word edge list: `{exporter.coword_edges_path.name}`",
        f"- VOSviewer map/network files: `{exporter.vosviewer_map_path.name}` and `{exporter.vosviewer_network_path.name}`",
        "",
        "## Co-Word Snapshot",
        "",
        f"- Terms exported to VOSviewer: **{len(term_rows):,}**",
        f"- Co-word links exported: **{len(edge_rows):,}**",
        f"- Highest-frequency exported terms: {top_terms}",
        "",
        "## Interpretation Notes",
        "",
        "- Use this summary to connect descriptive publication growth with the conceptual network produced in VOSviewer.",
        "- Treat broad corpora as sensitivity checks; use the thesis corpus for the most defensible discussion of AI-enabled supply chain transformation.",
        "- Readiness is expected to remain sparse in arXiv metadata, so interview findings should carry much of the organisational-readiness interpretation.",
    ]


def export_dataset_analysis_outputs(exporter: DatasetExporter) -> None:
    records_rows = records_per_year_rows(exporter.accumulator)
    signal_rows = signal_year_rows(exporter.accumulator)
    keyword_rows = keyword_year_matrix_rows(exporter.accumulator)
    term_rows, edge_rows, map_rows, network_rows = build_coword_outputs(exporter.accumulator)

    write_csv_rows(exporter.records_per_year_path, ["year", "records"], records_rows)
    write_csv_rows(
        exporter.signals_by_year_path,
        [
            "year",
            "records",
            "ai_signal",
            "scm_signal",
            "leadership_signal",
            "change_signal",
            "readiness_signal",
            "governance_signal",
            "leadership_strict_signal",
            "change_strict_signal",
            "readiness_strict_signal",
            "governance_strict_signal",
            "explicit_supply_chain",
            "management_scm_signal",
            "focused_management_scm_signal",
            "strict_organisational_signal",
            "technical_supply_chain_exclusion",
            "thesis_corpus_eligible",
        ],
        signal_rows,
    )
    write_csv_rows(exporter.keyword_year_matrix_path, ["year", "group", "term", "records"], keyword_rows)
    write_csv_rows(
        exporter.top_terms_path,
        ["term", "group", "group_label", "occurrences", "total_link_strength", "avg_publication_year"],
        term_rows,
    )
    write_csv_rows(
        exporter.coword_edges_path,
        ["source", "target", "weight", "source_group", "target_group"],
        edge_rows,
    )
    write_vosviewer_map(exporter.vosviewer_map_path, map_rows)
    write_vosviewer_network(exporter.vosviewer_network_path, network_rows)
    write_markdown(exporter.analysis_summary_path, build_dataset_analysis_summary_lines(exporter, term_rows, edge_rows))


def write_corpus_selection_summary(path: Path, exporters: list[DatasetExporter]) -> None:
    rows: list[dict[str, Any]] = []
    for exporter in exporters:
        accumulator = exporter.accumulator
        screening_counts = {
            key: sum(counter.values())
            for key, counter in accumulator.screening_records_per_year.items()
        }
        rows.append(
            {
                "dataset_key": exporter.definition.key,
                "recommended_use": dataset_use_note(exporter.definition.key),
                "definition": exporter.definition.description,
                "records": accumulator.record_count,
                "year_range": accumulator.year_range(),
                "operational_scm_signal": screening_counts["management_scm_signal"],
                "focused_operational_scm_signal": screening_counts["focused_management_scm_signal"],
                "strict_organisational_signal": screening_counts["strict_organisational_signal"],
                "technical_supply_chain_exclusion": screening_counts["technical_supply_chain_exclusion"],
                "thesis_corpus_eligible": screening_counts["thesis_corpus_eligible"],
                "summary_file": exporter.summary_path.name,
                "analysis_summary_file": exporter.analysis_summary_path.name,
                "vosviewer_map_file": exporter.vosviewer_map_path.name,
                "vosviewer_network_file": exporter.vosviewer_network_path.name,
            }
        )
    write_csv_rows(
        path,
        [
            "dataset_key",
            "recommended_use",
            "definition",
            "records",
            "year_range",
            "operational_scm_signal",
            "focused_operational_scm_signal",
            "strict_organisational_signal",
            "technical_supply_chain_exclusion",
            "thesis_corpus_eligible",
            "summary_file",
            "analysis_summary_file",
            "vosviewer_map_file",
            "vosviewer_network_file",
        ],
        rows,
    )


def build_methodology_alignment_lines(
    input_path: Path,
    metrics: PipelineMetrics,
    exporters: list[DatasetExporter],
) -> list[str]:
    thesis_exporter = next(
        (exporter for exporter in exporters if exporter.definition.key == "filtered_ai_scm_thesis_corpus"),
        None,
    )
    thesis_count = thesis_exporter.accumulator.record_count if thesis_exporter else 0
    return [
        "# Methodology Alignment Report",
        "",
        "## What The Pipeline Now Covers",
        "",
        f"- Large-scale metadata processing: **{metrics.total_records:,}** arXiv records from `{input_path.name}`.",
        "- Dataset refinement: broad AI/SCM corpora are retained for transparency, while `filtered_ai_scm_thesis_corpus` provides the screened corpus for the dissertation analysis.",
        f"- Final thesis corpus size: **{thesis_count:,}** records.",
        "- Descriptive bibliometrics: records per year, arXiv category distributions, metadata completeness, keyword document frequencies and n-gram frequencies.",
        "- Temporal trend analysis: each filtered dataset now has a yearly signal table and a keyword-by-year matrix.",
        "- Co-word analysis: each filtered dataset now has a top-term table and co-word edge list.",
        "- VOSviewer visualisation inputs: each filtered dataset now has a tab-delimited map file and matching network file.",
        "",
        "## Primary Files For Chapter 4",
        "",
        "- `outputs/analysis/corpus_selection_summary.csv` explains which corpus should be used for each analytical purpose.",
        "- `outputs/analysis/filtered_ai_scm_thesis_corpus_analysis_summary.md` is the short discussion-facing summary for the main corpus.",
        "- `outputs/analysis/filtered_ai_scm_thesis_corpus_records_per_year.csv` supports publication trend discussion.",
        "- `outputs/analysis/filtered_ai_scm_thesis_corpus_signals_by_year.csv` supports temporal discussion of leadership, change, readiness and governance.",
        "- `outputs/analysis/filtered_ai_scm_thesis_corpus_keyword_year_matrix.csv` supports deeper trend tables and figures.",
        "- `outputs/analysis/filtered_ai_scm_thesis_corpus_top_terms.csv` and `outputs/analysis/filtered_ai_scm_thesis_corpus_coword_edges.csv` support co-word analysis.",
        "- `outputs/vosviewer/filtered_ai_scm_thesis_corpus_map.txt` and `outputs/vosviewer/filtered_ai_scm_thesis_corpus_network.txt` can be opened together in VOSviewer.",
        "",
        "## Methodological Limits To State Clearly",
        "",
        "- The source is arXiv metadata, so the bibliometric stage maps preprint metadata rather than the full management-journal literature.",
        "- Citation, affiliation and country analysis are not included because the arXiv snapshot does not provide reliable citation or institutional metadata.",
        "- Organisational readiness is sparse in the metadata; the interview stage should be used to interpret readiness in depth.",
        "- Broad keyword corpora remain useful as sensitivity checks, but thesis claims should rely on the screened thesis corpus and manual interpretation of the most relevant records.",
    ]


def build_recommendations(exporters: list[DatasetExporter]) -> list[str]:
    counts = {exporter.definition.key: exporter.accumulator.record_count for exporter in exporters}

    leadership_count = counts["filtered_ai_scm_leadership"]
    broader_org_count = counts["filtered_ai_scm_change_readiness_governance"]
    thesis_count = counts["filtered_ai_scm_thesis_corpus"]

    leadership_focus_dataset = (
        "filtered_ai_scm_leadership"
        if leadership_count >= broader_org_count
        else "filtered_ai_scm_change_readiness_governance"
    )

    return [
        f"For the main dissertation analysis, use `filtered_ai_scm_thesis_corpus` because it applies focused operational SCM, stricter organisational, and technical false-positive screening ({thesis_count:,} records in this run).",
        "For a core technical AI-SCM analysis, start with `filtered_ai_scm_core` because it preserves the broadest AI + SCM overlap before tightening organisational constructs.",
        "For sensitivity checks, compare the thesis corpus against `filtered_ai_scm_organisational` and `filtered_ai_supply_chain_organisational` to show how broad keyword choices affect the literature map.",
        f"For a leadership/change/readiness-focused analysis, start with `{leadership_focus_dataset}` because it is the most targeted filtered set for explicit organisational constructs in this run.",
        "Treat these filtered outputs as candidate corpora for bibliometric analysis rather than as proof that arXiv fully represents management scholarship.",
    ]


def progress_message(
    processed_records: int,
    started_at: float,
    exporters: list[DatasetExporter],
) -> str:
    elapsed = max(time.perf_counter() - started_at, 1e-9)
    rate = processed_records / elapsed
    exporter_counts = ", ".join(
        f"{exporter.definition.key}={exporter.accumulator.record_count:,}"
        for exporter in exporters
    )
    return f"Processed {processed_records:,} records at {rate:,.0f} records/sec | {exporter_counts}"


def main() -> None:
    args = parse_args()
    directories = ensure_output_dirs(args.output_root.resolve())

    lock = PipelineLock(directories["root"] / "pipeline.lock")
    lock.acquire()
    atexit.register(lock.release)

    log_path = configure_logging(directories["logs"])

    input_path = args.input.resolve()
    if not input_path.exists():
        raise FileNotFoundError(f"Input file not found: {input_path}")

    logging.info("Starting bibliometric pipeline")
    logging.info("Input file: %s", input_path)
    logging.info("Output root: %s", directories["root"])
    if args.limit:
        logging.info("Record limit enabled: %s", f"{args.limit:,}")

    matcher = KeywordMatcher(KEYWORD_GROUPS)
    metrics = PipelineMetrics()
    full_accumulator = CorpusAccumulator(
        dataset_key="full_dataset",
        keyword_groups=KEYWORD_GROUPS,
        ngram_limits=FULL_DATASET_NGRAM_LIMITS,
        sample_titles_limit=0,
    )

    exporters = [DatasetExporter(definition, directories["root"], KEYWORD_GROUPS) for definition in dataset_definitions()]

    started_at = time.perf_counter()

    with ExitStack() as stack:
        for exporter in exporters:
            exporter.open(stack)

        with input_path.open("r", encoding="utf-8", errors="replace") as handle:
            for line_number, line in enumerate(handle, start=1):
                if not line.strip():
                    continue

                try:
                    raw_record = json.loads(line)
                except json.JSONDecodeError:
                    metrics.invalid_json_lines += 1
                    if metrics.invalid_json_lines <= 5:
                        logging.warning("Invalid JSON at line %s", line_number)
                    continue

                prepared = prepare_record(raw_record, matcher)
                metrics.observe(prepared)
                full_accumulator.observe(prepared)

                for exporter in exporters:
                    if exporter.matches(prepared):
                        exporter.write(prepared)

                if args.progress_every and metrics.total_records % args.progress_every == 0:
                    logging.info(progress_message(metrics.total_records, started_at, exporters))

                if args.limit and metrics.total_records >= args.limit:
                    logging.info("Stopped after reaching requested limit of %s records.", f"{args.limit:,}")
                    break

    runtime_seconds = time.perf_counter() - started_at
    recommendations = build_recommendations(exporters)

    full_summary_lines = build_summary_lines(
        title="arXiv Bibliometric Pipeline Summary",
        input_path=input_path,
        runtime_seconds=runtime_seconds,
        metrics=metrics,
        full_accumulator=full_accumulator,
        recommendation_lines=recommendations,
    )

    full_summary_path = directories["summaries"] / "full_dataset_summary.md"
    full_term_frequency_path = directories["term_frequencies"] / "full_dataset_term_frequencies.json"

    write_markdown(full_summary_path, full_summary_lines)
    write_json(
        full_term_frequency_path,
        full_accumulator.export_term_frequency_payload(
            top_ngrams=TOP_NGRAMS,
            top_keyword_terms=TOP_KEYWORD_TERMS,
        ),
    )

    for exporter in exporters:
        write_markdown(
            exporter.summary_path,
            build_filtered_summary_lines(
                title=f"{exporter.definition.key} Summary",
                description=exporter.definition.description,
                accumulator=exporter.accumulator,
            ),
        )
        write_json(
            exporter.term_frequency_path,
            exporter.accumulator.export_term_frequency_payload(
                top_ngrams=TOP_NGRAMS,
                top_keyword_terms=TOP_KEYWORD_TERMS,
            ),
        )
        export_dataset_analysis_outputs(exporter)

    corpus_selection_path = directories["analysis"] / "corpus_selection_summary.csv"
    methodology_alignment_path = directories["analysis"] / "methodology_alignment_report.md"
    write_corpus_selection_summary(corpus_selection_path, exporters)
    write_markdown(
        methodology_alignment_path,
        build_methodology_alignment_lines(
            input_path=input_path,
            metrics=metrics,
            exporters=exporters,
        ),
    )

    logging.info("Pipeline finished in %.2f minutes", runtime_seconds / 60)
    logging.info("Full summary: %s", full_summary_path)
    logging.info("Term frequencies: %s", full_term_frequency_path)
    logging.info("Corpus selection summary: %s", corpus_selection_path)
    logging.info("Methodology alignment report: %s", methodology_alignment_path)
    logging.info("Log file: %s", log_path)

    print("\nRecommended starting datasets:")
    for line in recommendations:
        print(f"- {line}")


if __name__ == "__main__":
    main()
