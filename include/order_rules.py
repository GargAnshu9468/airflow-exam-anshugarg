from decimal import Decimal, InvalidOperation
from datetime import date
import re

COLUMNS = ["order_id", "customer_id", "order_date", "amount", "status"]


def check_row(row):
    customer_id = (row.get("customer_id") or "").strip()
    order_id = (row.get("order_id") or "").strip()
    amount = (row.get("amount") or "").strip()

    if not re.fullmatch(r"\d+", order_id):
        return None, "order_id missing or not a whole number"

    if not customer_id:
        return None, "customer_id is empty"

    try:
        amount = Decimal(amount)

    except InvalidOperation:
        return None, "amount is not a number"

    if not amount.is_finite() or amount <= 0:
        return None, "amount must be greater than zero"

    try:
        order_date = date.fromisoformat((row.get("order_date") or "").strip())

    except ValueError:
        return None, "order_date is not a valid date"

    clean = {
        "order_id": int(order_id),
        "customer_id": customer_id,
        "order_date": order_date.isoformat(),
        "amount": str(amount.quantize(Decimal("0.01"))),
        "status": (row.get("status") or "").strip().upper(),
    }

    return clean, None


def split_rows(rows):
    good, bad = [], []

    for row in rows:
        clean, reason = check_row(row)

        if clean:
            good.append(clean)

        else:
            bad.append({**row, "reason": reason})

    return good, bad


def drop_duplicates(rows):
    seen = set()
    unique = []

    for row in rows:
        if row["order_id"] not in seen:
            seen.add(row["order_id"])
            unique.append(row)

    return unique


def delivered_total(rows):
    return sum((Decimal(r["amount"]) for r in rows if r["status"] == "DELIVERED"), Decimal("0.00"))
