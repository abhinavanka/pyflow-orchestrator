from dataharvest.changes import Change, detect_changes, fill_rates, layout_warnings

OLD = [
    {"url": "a", "title": "A", "price": "10"},
    {"url": "b", "title": "B", "price": "20"},
    {"url": "c", "title": "C", "price": "30"},
]


def test_no_changes_when_data_is_identical():
    assert detect_changes(OLD, [dict(item) for item in OLD], "url") == []


def test_detects_new_removed_and_changed_items():
    current = [
        {"url": "a", "title": "A", "price": "12"},  # price changed
        {"url": "b", "title": "B", "price": "20"},  # same
        {"url": "d", "title": "D", "price": "40"},  # new; "c" is gone
    ]
    changes = detect_changes(OLD, current, "url")

    assert Change("new", "d") in changes
    assert Change("removed", "c") in changes
    assert Change("changed", "a", "price", "10", "12") in changes
    assert len(changes) == 3


def test_reports_each_changed_field_separately():
    current = [{"url": "a", "title": "A2", "price": "11"}]
    changes = [c for c in detect_changes(OLD[:1], current, "url") if c.change_type == "changed"]

    assert {c.field for c in changes} == {"title", "price"}


def test_items_without_a_key_are_ignored():
    current = OLD + [{"url": None, "title": "no key", "price": "1"}]
    assert detect_changes(OLD, current, "url") == []


def test_fill_rates():
    items = [{"a": "x", "b": None}, {"a": "y", "b": "z"}, {"a": "", "b": None}]
    rates = fill_rates(items)

    assert rates["a"] == 2 / 3
    assert rates["b"] == 1 / 3
    assert fill_rates([]) == {}


def test_warns_when_nothing_was_found():
    warnings = layout_warnings([], OLD, pages_fetched=2)
    assert len(warnings) == 1
    assert "selector matched nothing" in warnings[0]


def test_warns_when_a_field_stops_being_filled():
    broken = [{"url": "a", "title": "A", "price": None}, {"url": "b", "title": "B", "price": None}]
    warnings = layout_warnings(broken, OLD, pages_fetched=1)

    assert any("'price'" in w for w in warnings)


def test_warns_when_item_count_drops_sharply():
    one = [{"url": "a", "title": "A", "price": "10"}]
    warnings = layout_warnings(one, OLD, pages_fetched=1)

    assert any("Item count dropped" in w for w in warnings)


def test_no_warnings_for_a_healthy_crawl():
    assert layout_warnings([dict(i) for i in OLD], OLD, pages_fetched=1) == []
    assert layout_warnings(OLD, None, pages_fetched=1) == []
