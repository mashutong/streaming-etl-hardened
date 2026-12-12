"""Production-hardened streaming CSV/ETL pipeline with fail-fast WAF detection.

Designed for 24/7 unattended execution on low-memory ($5 / 1 GB RAM) Linux VPS nodes:
- O(1) streaming row iteration via Python generators (no full-file list buffering)
- Deferred expensive string/URL transformations only on passing candidates
- Fail-fast HTML/CAPTCHA/WAF challenge detection (never mistakes HTTP 200 challenge pages for empty feeds)
- Deterministic SQLite idempotency ledger to prevent duplicate downstream alerts
"""
from __future__ import annotations

import csv
import hashlib
import io
import sqlite3
import urllib.parse
from dataclasses import dataclass
from typing import Callable, Dict, Iterable, Iterator, List, Optional


class FeedBlockedError(RuntimeError):
    """Raised when an upstream endpoint returns an HTML/WAF challenge instead of tabular data."""


WAF_SIGNATURES = (
    "<!doctype html",
    "<html",
    "cf-chl-",
    "just a moment",
    "verify you are human",
    "attention required",
    "perimeterx",
    "datadome",
    "access denied",
)


@dataclass(frozen=True)
class ScoredRecord:
    key: str
    value: float
    score: float
    canonical_url: str


def assert_not_waf_challenge(sample_text: str, min_expected_bytes: int = 32) -> None:
    """Fail fast on tiny stub payloads or HTML anti-bot challenge pages returning HTTP 200."""
    stripped = sample_text.strip()
    if len(stripped) < min_expected_bytes:
        raise FeedBlockedError(f"Payload too small ({len(stripped)} bytes); suspected stub or silent block.")
    low = stripped[:2048].lower()
    for sig in WAF_SIGNATURES:
        if sig in low:
            raise FeedBlockedError(f"Detected WAF/HTML challenge signature: {sig!r}")


def iter_csv_stream(lines: Iterable[str]) -> Iterator[Dict[str, str]]:
    """Yield CSV dict rows lazily in O(1) memory while validating the header line first."""
    it = iter(lines)
    try:
        first_line = next(it)
    except StopIteration:
        raise FeedBlockedError("Empty upstream stream (0 bytes).")
    assert_not_waf_challenge(first_line, min_expected_bytes=8)

    def _chained() -> Iterator[str]:
        yield first_line
        yield from it

    reader = csv.DictReader(_chained())
    if not reader.fieldnames or len(reader.fieldnames) < 2:
        raise FeedBlockedError(f"Unexpected CSV header: {reader.fieldnames!r}")
    for row in reader:
        if row:
            yield row


def stream_filter_and_score(
    lines: Iterable[str],
    min_score: float = 80.0,
    max_price: float = 50.0,
    base_url: str = "https://example.com/item/",
    max_rows_cap: Optional[int] = None,
) -> tuple[List[ScoredRecord], Dict[str, int]]:
    """Stream, filter, and defer URL quoting strictly to candidates passing thresholds."""
    kept: List[ScoredRecord] = []
    stats = {"scanned": 0, "malformed": 0, "passed": 0}

    for row in iter_csv_stream(lines):
        if max_rows_cap is not None and stats["scanned"] >= max_rows_cap:
            break
        stats["scanned"] += 1
        try:
            key = (row.get("item_id") or "").strip()
            price = float(row.get("price") or 0)
            metric = float(row.get("metric") or 0)
        except (TypeError, ValueError):
            stats["malformed"] += 1
            continue
        if not key or price <= 0 or price > max_price:
            continue
        score = metric / (price ** 0.5)
        if score >= min_score:
            stats["passed"] += 1
            # Deferred URL quoting: only allocate/quote for the ~0.1% passing rows.
            url = base_url + urllib.parse.quote(key, safe="")
            kept.append(ScoredRecord(key=key, value=price, score=round(score, 2), canonical_url=url))

    kept.sort(key=lambda r: -r.score)
    return kept, stats


class IdempotencyLedger:
    """SQLite-backed idempotency guard so retries/restarts never emit duplicate notifications."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self.conn = sqlite3.connect(db_path)
        self.conn.execute(
            "CREATE TABLE IF NOT EXISTS seen (fingerprint TEXT PRIMARY KEY, created_at DATETIME DEFAULT CURRENT_TIMESTAMP)"
        )
        self.conn.commit()

    def claim(self, namespace: str, key: str) -> bool:
        fp = hashlib.sha256(f"{namespace}:{key}".encode("utf-8")).hexdigest()
        cur = self.conn.execute("INSERT OR IGNORE INTO seen (fingerprint) VALUES (?)", (fp,))
        self.conn.commit()
        return cur.rowcount == 1

    def close(self) -> None:
        self.conn.close()
