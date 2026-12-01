from include.order_rules import check_row, delivered_total, drop_duplicates, split_rows
from decimal import Decimal
import pytest


def make_row(**kwargs):
    row = {
        "order_id": "1001",
        "customer_id": "C01",
        "order_date": "2026-11-01",
        "amount": "250.00",
        "status": "delivered",
    }

    row.update(kwargs)

    return row


def test_valid_row_is_cleaned():
    clean, reason = check_row(make_row(status="  Delivered "))

    assert reason is None

    assert clean == {
        "order_id": 1001,
        "customer_id": "C01",
        "order_date": "2026-11-01",
        "amount": "250.00",
        "status": "DELIVERED",
    }


@pytest.mark.parametrize(
    "bad",
    [
        {"order_id": ""},
        {"order_id": "10.5"},
        {"order_id": "abc"},
        {"customer_id": ""},
        {"customer_id": "   "},
        {"amount": "abc"},
        {"amount": "0"},
        {"amount": "-15.00"},
        {"amount": ""},
        {"amount": "NaN"},
    ],
)
def test_bad_rows_are_rejected(bad):
    clean, reason = check_row(make_row(**bad))

    assert clean is None
    assert reason


def test_duplicates_are_loaded_once_and_not_counted_as_rejected():
    rows = [
        make_row(order_id="1001"),
        make_row(order_id="1002", amount="120.50"),
        make_row(order_id="1002", amount="120.50"),
        make_row(order_id="1003", customer_id=""),
    ]

    good, bad = split_rows(rows)

    assert len(bad) == 1
    assert [r["order_id"] for r in drop_duplicates(good)] == [1001, 1002]


def test_delivered_total_only_counts_delivered():
    rows = [
        {"amount": "250.00", "status": "DELIVERED"},
        {"amount": "310.25", "status": "PENDING"},
        {"amount": "120.50", "status": "DELIVERED"},
    ]

    assert delivered_total(rows) == Decimal("370.50")
