"""Clean, validate, enrich and de-duplicate crawled items, and flag anomalies.

Every source declares a type for each field (text, price, number, url). From that
we build a Pydantic schema, so bad data is rejected with a clear reason instead
of silently landing in the database.
"""

from __future__ import annotations

import hashlib
import json
import re
import statistics
from dataclasses import dataclass, field
from typing import Annotated, Any, Optional

from pydantic import BaseModel, Field, ValidationError, create_model

from dataharvest.config import SourceConfig

CURRENCY_SYMBOLS = {"$": "USD", "\u00a3": "GBP", "\u20ac": "EUR", "\u20b9": "INR"}
CURRENCY_CODES = ("USD", "GBP", "EUR", "INR")

MAX_MESSAGES = 10  # how many anomaly lines to keep per kind


def parse_number(raw: Any) -> float | None:
    """'1,234.50' -> 1234.5, '$900.00' -> 900.0, 'abc' -> None."""
    if isinstance(raw, (int, float)):
        return float(raw)
    if not isinstance(raw, str):
        return None
    cleaned = re.sub(r"[^0-9.,\-]", "", raw).replace(",", "")
    if not re.fullmatch(r"-?\d+(\.\d+)?", cleaned):
        return None
    return float(cleaned)


def detect_currency(raw: Any) -> str | None:
    if not isinstance(raw, str):
        return None
    for symbol, code in CURRENCY_SYMBOLS.items():
        if symbol in raw:
            return code
    upper = raw.upper()
    return next((code for code in CURRENCY_CODES if code in upper), None)


@dataclass
class Rejected:
    key: str | None
    reasons: list[str]


@dataclass
class Processed:
    items: list[dict[str, Any]] = field(default_factory=list)  # valid, unique, enriched
    rejected: list[Rejected] = field(default_factory=list)
    duplicates: int = 0
    anomalies: list[str] = field(default_factory=list)


def build_schema(source: SourceConfig) -> type[BaseModel]:
    """A Pydantic model made from the source's field types."""
    definitions: dict[str, Any] = {}
    for name, rule in source.fields.items():
        if rule.type == "price":
            annotation: Any = Annotated[float, Field(ge=0)]
        elif rule.type == "number":
            annotation = float
        elif rule.type == "url":
            annotation = Annotated[str, Field(pattern=r"^https?://")]
        else:
            annotation = Annotated[str, Field(min_length=1)]

        if rule.required or name == source.key_field:
            definitions[name] = (annotation, ...)
        else:
            definitions[name] = (Optional[annotation], None)
    return create_model(f"{source.name}_item", **definitions)


def _prepare(raw: dict[str, Any], source: SourceConfig) -> dict[str, Any]:
    """Tidy raw values before validation. Missing or empty values are left out."""
    prepared: dict[str, Any] = {}
    for name, rule in source.fields.items():
        value = raw.get(name)
        if isinstance(value, str):
            value = value.strip()
        if value in (None, ""):
            continue
        if rule.type in ("price", "number"):
            number = parse_number(value)
            value = number if number is not None else value  # unparseable text fails validation
        prepared[name] = value
    return prepared


def _item_hash(item: dict[str, Any]) -> str:
    visible = {k: v for k, v in item.items() if not k.startswith("_")}
    return hashlib.sha256(json.dumps(visible, sort_keys=True).encode()).hexdigest()[:16]


def validate_item(
    raw: dict[str, Any], source: SourceConfig, schema: type[BaseModel]
) -> tuple[dict[str, Any] | None, list[str]]:
    """Returns (clean enriched item, []) or (None, reasons it was rejected)."""
    try:
        clean = schema(**_prepare(raw, source)).model_dump()
    except ValidationError as exc:
        reasons = [f"{'.'.join(str(p) for p in e['loc'])}: {e['msg']}" for e in exc.errors()]
        return None, reasons

    for name, rule in source.fields.items():
        if rule.type == "price":
            currency = detect_currency(raw.get(name))
            if currency:
                clean[f"{name}_currency"] = currency
    clean["_hash"] = _item_hash(clean)  # fingerprint of the content, used for comparison
    return clean, []


def dedupe(items: list[dict[str, Any]], key_field: str) -> tuple[list[dict[str, Any]], int]:
    """Keep the first item for each key; count the rest as duplicates."""
    seen: set[str] = set()
    unique: list[dict[str, Any]] = []
    for item in items:
        key = str(item[key_field])
        if key in seen:
            continue
        seen.add(key)
        unique.append(item)
    return unique, len(items) - len(unique)


def _cap(messages: list[str]) -> list[str]:
    if len(messages) <= MAX_MESSAGES:
        return messages
    return messages[:MAX_MESSAGES] + [f"... and {len(messages) - MAX_MESSAGES} more"]


def find_anomalies(
    items: list[dict[str, Any]],
    previous: list[dict[str, Any]] | None,
    source: SourceConfig,
) -> list[str]:
    """Numeric values that look wrong: far from their peers, or a huge jump since last run."""
    outliers: list[str] = []
    jumps: list[str] = []
    old_by_key = {str(i.get(source.key_field)): i for i in (previous or [])}

    for name, rule in source.fields.items():
        if rule.type not in ("price", "number"):
            continue

        values = [i[name] for i in items if isinstance(i.get(name), (int, float))]
        if len(values) >= 8:
            median = statistics.median(values)
            mad = statistics.median(abs(v - median) for v in values)
            if mad > 0:
                for item in items:
                    value = item.get(name)
                    if isinstance(value, (int, float)) and abs(0.6745 * (value - median) / mad) > 3.5:
                        outliers.append(
                            f"Outlier: {item[source.key_field]} has {name} = {value:g} "
                            f"(typical value around {median:g})"
                        )

        for item in items:
            old = old_by_key.get(str(item[source.key_field]))
            new_value, old_value = item.get(name), (old or {}).get(name)
            if (
                isinstance(new_value, (int, float))
                and isinstance(old_value, (int, float))
                and old_value > 0
                and abs(new_value - old_value) / old_value > 0.5
            ):
                jumps.append(
                    f"Large change: {item[source.key_field]} {name} {old_value:g} -> {new_value:g} "
                    f"({(new_value - old_value) / old_value:+.0%})"
                )

    return _cap(outliers) + _cap(jumps)


def process(
    raw_items: list[dict[str, Any]],
    source: SourceConfig,
    previous: list[dict[str, Any]] | None = None,
) -> Processed:
    """Validate and enrich every item, drop duplicates, and flag anomalies."""
    schema = build_schema(source)
    result = Processed()

    valid: list[dict[str, Any]] = []
    for raw in raw_items:
        clean, reasons = validate_item(raw, source, schema)
        if clean is None:
            key = raw.get(source.key_field)
            result.rejected.append(Rejected(None if key is None else str(key), reasons))
        else:
            valid.append(clean)

    result.items, result.duplicates = dedupe(valid, source.key_field)
    result.anomalies = find_anomalies(result.items, previous, source)
    return result
