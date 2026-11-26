"""Partner-airline redemption feed: nested JSON -> one row per transaction.

Accepted shapes: a single member document (the sample), a JSON array of them, or
newline-delimited JSON (one document per line), which is what a billion-record
feed would realistically be, since it can be split and loaded in parallel.

The grain of the flattened table is one redemption transaction, keyed by
``txn_id``. It joins back to member profiles on ``member_id``.
"""

from __future__ import annotations

import json
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path

from skypoints.dates import InvalidDate, parse_date
from skypoints.models import RawReject

SOURCE = "redemption_feed"
KNOWN_STATUSES = frozenset({"COMPLETED", "PENDING", "CANCELLED", "REVERSED"})
# Largest value a BIGINT column can hold; anything above is a data error, not a crash.
MAX_MILES = 2**63 - 1


@dataclass
class Redemption:
    source_file: str
    record_no: int  # document number within the file
    member_id: str
    feed_date: date | None
    txn_id: str | None
    txn_date: date | None
    partner: str | None
    miles_redeemed: int | None
    status: str | None
    errors: list[str] = field(default_factory=list)

    @property
    def is_valid(self) -> bool:
        return not self.errors


@dataclass
class RedemptionResult:
    rows: list[Redemption] = field(default_factory=list)
    rejects: list[RawReject] = field(default_factory=list)


def read_redemptions(path: Path) -> RedemptionResult:
    path = Path(path)
    result = RedemptionResult()
    for record_no, raw_text, document in _documents(path.read_text(encoding="utf-8")):
        if document is None:
            result.rejects.append(
                RawReject(SOURCE, path.name, record_no, raw_text[:500], "not valid JSON")
            )
            continue

        def reject(reason: str, record_no: int = record_no, raw_text: str = raw_text) -> None:
            result.rejects.append(RawReject(SOURCE, path.name, record_no, raw_text[:500], reason))

        if not isinstance(document, dict):
            reject("document is not a JSON object")
            continue
        if _member_id(document.get("member_id")) is None:
            reject("member_id is missing")
            continue
        entries = document.get("redemptions")
        if entries is None:
            entries = []
        if not isinstance(entries, list):
            reject("redemptions is not a list")
            continue
        transactions = [e for e in entries if isinstance(e, dict)]
        for bad in (e for e in entries if not isinstance(e, dict)):
            reject(f"redemption entry is not an object: {bad!r}"[:200])
        result.rows.extend(_flatten(document, transactions, path.name, record_no))
    _flag_duplicate_txn_ids(result.rows)
    return result


def _documents(text: str):
    """Yield (record_no, raw_text, parsed_or_None) for each member document."""
    stripped = text.strip()
    try:
        whole = json.loads(stripped)
    except json.JSONDecodeError:
        whole = None
    if isinstance(whole, dict):
        yield 1, stripped, whole
        return
    if isinstance(whole, list):
        for i, item in enumerate(whole, start=1):
            yield i, json.dumps(item), item
        return
    for line_no, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            yield line_no, line, json.loads(line)
        except json.JSONDecodeError:
            yield line_no, line, None


def _flatten(
    document: dict, transactions: list[dict], source_file: str, record_no: int
) -> list[Redemption]:
    member_id = _member_id(document["member_id"])
    doc_errors: list[str] = []
    try:
        feed_date = parse_date(document.get("feed_date"), ["%Y%m%d"])
    except InvalidDate as exc:
        feed_date = None
        doc_errors.append(f"feed_date: {exc}")
    else:
        # Versioning (latest valid version per txn_id) and the txn_date check
        # both depend on it, so a document without one cannot be trusted.
        if feed_date is None:
            doc_errors.append("feed_date is mandatory")

    rows = []
    for txn in transactions:
        errors = list(doc_errors)
        txn_id = _text(txn.get("txn_id"))
        if txn_id is None:
            errors.append("txn_id is mandatory")

        try:
            txn_date = parse_date(txn.get("txn_date"), ["%Y%m%d"])
        except InvalidDate as exc:
            txn_date = None
            errors.append(f"txn_date: {exc}")
        if txn_date and feed_date and txn_date > feed_date:
            errors.append(f"txn_date is after the feed date: {txn_date.isoformat()}")

        miles = txn.get("miles_redeemed")
        if isinstance(miles, bool) or not isinstance(miles, int) or not 0 <= miles <= MAX_MILES:
            errors.append(f"miles_redeemed must be a non-negative integer: {miles!r}")
            in_range = isinstance(miles, int) and not isinstance(miles, bool)
            miles = miles if in_range and abs(miles) <= MAX_MILES else None

        status = (_text(txn.get("status")) or "").upper() or None
        if status not in KNOWN_STATUSES:
            errors.append(f"status is not a known status: {status!r}")

        rows.append(
            Redemption(
                source_file=source_file,
                record_no=record_no,
                member_id=member_id,
                feed_date=feed_date,
                txn_id=txn_id,
                txn_date=txn_date,
                partner=_text(txn.get("partner")),
                miles_redeemed=miles,
                status=status,
                errors=errors,
            )
        )
    return rows


def _flag_duplicate_txn_ids(rows: list[Redemption]) -> None:
    counts = Counter(r.txn_id for r in rows if r.txn_id is not None)
    for row in rows:
        if row.txn_id is not None and counts[row.txn_id] > 1:
            row.errors.append(f"duplicate txn_id in feed: {row.txn_id!r}")


def _member_id(value: object) -> str | None:
    """A member_id is a non-blank string or an integer; anything else is missing."""
    if isinstance(value, bool) or not isinstance(value, str | int):
        return None
    text = str(value).strip()
    return text or None


def _text(value: object) -> str | None:
    if value is None or isinstance(value, bool | dict | list):
        return None  # not a usable txn_id, status, partner, ... (as scalar_text in SQL)
    if isinstance(value, datetime):
        return value.isoformat()
    text = str(value).strip()
    return text or None
