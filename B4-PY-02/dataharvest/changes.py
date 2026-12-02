"""Compare two crawls: which items are new, removed or changed, and did the layout break?

These are plain functions on lists of dicts, so they are easy to test.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class Change:
    change_type: str  # "new" | "removed" | "changed"
    item_key: str
    field: str | None = None
    old_value: str | None = None
    new_value: str | None = None


def _text(value: Any) -> str | None:
    return None if value is None else str(value)


def _by_key(items: list[dict[str, Any]], key_field: str) -> dict[str, dict[str, Any]]:
    keyed: dict[str, dict[str, Any]] = {}
    for item in items:
        key = item.get(key_field)
        if key not in (None, ""):
            keyed[str(key)] = item
    return keyed


def detect_changes(
    previous: list[dict[str, Any]], current: list[dict[str, Any]], key_field: str
) -> list[Change]:
    """New items, changed fields of existing items, and items that disappeared."""
    old = _by_key(previous, key_field)
    new = _by_key(current, key_field)

    added = [Change("new", key) for key in new if key not in old]

    changed: list[Change] = []
    for key, item in new.items():
        if key not in old:
            continue
        before = old[key]
        for field in sorted(set(before) | set(item)):
            if field == key_field or field.startswith("_"):
                continue  # the key itself and internal fields (like _hash) are not "changes"
            if before.get(field) != item.get(field):
                changed.append(
                    Change("changed", key, field, _text(before.get(field)), _text(item.get(field)))
                )

    removed = [Change("removed", key) for key in old if key not in new]
    return added + changed + removed


def fill_rates(
    items: list[dict[str, Any]], only_fields: set[str] | None = None
) -> dict[str, float]:
    """For each field, the share of items where it has a value (0.0 to 1.0).

    Internal fields (starting with "_") are skipped. `only_fields` limits the result to
    the fields the crawler actually extracts, ignoring ones added later by enrichment.
    """
    if not items:
        return {}
    fields = {field for item in items for field in item if not field.startswith("_")}
    if only_fields is not None:
        fields &= only_fields
    return {
        field: sum(1 for item in items if item.get(field) not in (None, "")) / len(items)
        for field in sorted(fields)
    }


def broken_fields(
    current: list[dict[str, Any]],
    previous: list[dict[str, Any]] | None,
    only_fields: set[str] | None = None,
) -> list[tuple[str, float, float]]:
    """Fields that were nearly always filled last run but are mostly empty now.

    Returns (field, old_rate, new_rate). This is the typical symptom of a site
    redesign: the page still loads, but the selector no longer finds the value.
    """
    if not previous or not current:
        return []
    before, now = fill_rates(previous, only_fields), fill_rates(current, only_fields)
    return [
        (field, old_rate, now.get(field, 0.0))
        for field, old_rate in before.items()
        if old_rate >= 0.8 and now.get(field, 0.0) < 0.5
    ]


def layout_warnings(
    current: list[dict[str, Any]],
    previous: list[dict[str, Any]] | None,
    pages_fetched: int,
    only_fields: set[str] | None = None,
) -> list[str]:
    """Signs that the website's layout changed and the selectors no longer fit."""
    warnings: list[str] = []

    if pages_fetched > 0 and not current:
        warnings.append(
            "No items found: the item selector matched nothing. The site layout may have changed."
        )
        return warnings

    for field, old_rate, new_rate in broken_fields(current, previous, only_fields):
        warnings.append(
            f"Field '{field}' was filled in {old_rate:.0%} of items last run but only "
            f"{new_rate:.0%} now: its selector may be broken."
        )

    if previous and len(current) < 0.5 * len(previous):
        warnings.append(
            f"Item count dropped from {len(previous)} to {len(current)}: "
            "the site may have changed or the data may be incomplete."
        )
    return warnings
