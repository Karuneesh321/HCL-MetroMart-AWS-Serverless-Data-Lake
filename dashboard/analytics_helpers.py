"""Pure helpers for the MetroMart dashboard. No AWS side effects."""
from __future__ import annotations

from collections.abc import Iterable
import re

import pandas as pd


SECTIONS = {
    "Daily Sales": ("daily_sales.sql", {"orders", "customers"}),
    "Top Products": ("top_products.sql", {"orders"}),
    "Payment Reconciliation": ("payment_reconciliation.sql", {"orders", "payments"}),
    "Inventory Movement": ("inventory_analysis.sql", {"inventory_events"}),
    "Delivery Performance": ("delivery_analysis.sql", {"orders", "delivery_events"}),
    "Data Quality & Freshness": ("data_quality.sql", {"data_quality"}),
}


def redact_error(error: Exception | str) -> str:
    """Avoid displaying AWS account IDs in errors and screenshots."""
    return re.sub(r"\b\d{12}\b", "ACCOUNT_ID", str(error))


def numeric(df: pd.DataFrame, columns: Iterable[str]) -> pd.DataFrame:
    out = df.copy()
    for col in columns:
        if col in out:
            out[col] = pd.to_numeric(out[col], errors="coerce")
    return out


def sum_or_none(df: pd.DataFrame, col: str):
    if col not in df or df.empty:
        return None
    value = pd.to_numeric(df[col], errors="coerce").sum(min_count=1)
    return None if pd.isna(value) else float(value)


def ratio(numerator, denominator):
    if numerator is None or denominator is None or denominator <= 0:
        return None
    return 100 * numerator / denominator


def quality_score(df: pd.DataFrame):
    return ratio(sum_or_none(df, "valid_records"), sum_or_none(df, "total_records"))


def payment_match_rate(df: pd.DataFrame):
    if df.empty or "reconciliation_status" not in df:
        return None
    return ratio(int(df["reconciliation_status"].eq("MATCHED").sum()), len(df))


def filter_choices(df: pd.DataFrame, column: str, selected: list[str]) -> pd.DataFrame:
    if not selected or column not in df:
        return df
    return df[df[column].astype("string").isin(selected)]


def filter_date_range(df: pd.DataFrame, column: str, start, end) -> pd.DataFrame:
    if column not in df or start is None or end is None:
        return df
    dates = pd.to_datetime(df[column], errors="coerce", utc=True).dt.date
    return df[dates.between(start, end)]


def fmt(value, prefix="", suffix="", digits=0):
    if value is None or pd.isna(value):
        return "—"
    return f"{prefix}{value:,.{digits}f}{suffix}"


def safe_identifier(identifier: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", identifier):
        raise ValueError("Unsupported database identifier")
    return identifier


def scan_estimate(bytes_scanned, rate_per_tb):
    """Illustrative raw scan volume x user-provided unit rate; not a bill."""
    if bytes_scanned is None or rate_per_tb is None:
        return None
    return float(bytes_scanned) / 1_000_000_000_000 * float(rate_per_tb)
