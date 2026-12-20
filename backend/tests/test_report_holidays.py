"""Emailed reports must honour the admin Holidays list: header dates and Daily Avg.

Run:  cd backend && PYTHONPATH=. ./venv/bin/python -m pytest tests/test_report_holidays.py -q
"""
from __future__ import annotations

from datetime import datetime

import pytest

from app import alerts_service as A
from app.routers import holidays, query


@pytest.fixture(autouse=True)
def monday_after_christmas(monkeypatch):
    class Clock(datetime):
        @classmethod
        def utcnow(cls):
            return cls(2026, 12, 28, 6, 35)  # Monday; Fri 25/12 is a holiday

    monkeypatch.setattr(A, "datetime", Clock)


def _header(monkeypatch, hol):
    monkeypatch.setattr(A, "_load_holidays", lambda: frozenset(hol))
    vs = [{"id": e, "name": e, "type": "datetime", "datetimeExpr": e} for e in ("last_working_day", "day_before_last_working_day")]
    r = A._resolve_report_variables(None, vs)
    cell = A._render_report_table_html({"cells": [[{"type": "period", "datetimeExpr": "last_working_day"}]], "rows": 1, "cols": 1}, [], {})
    return [str(v)[:10] for v in r.values()], "24 Dec" in cell, "25 Dec" in cell


def test_header_skips_holiday(monkeypatch):
    assert _header(monkeypatch, {"2026-12-25"}) == (["2026-12-24", "2026-12-23"], True, False)


def test_header_unchanged_without_holidays(monkeypatch):
    assert _header(monkeypatch, set()) == (["2026-12-25", "2026-12-24"], False, True)


@pytest.mark.parametrize("flag", [True, False])
def test_daily_avg_passes_holiday_setting(monkeypatch, flag):
    seen = []
    monkeypatch.setattr(A, "run_query_spec", lambda req, db: seen.append(req.spec) or query.QueryResponse(columns=["value"], rows=[[1.0]], elapsedMs=1))
    v = {"id": "a", "name": "Avg", "source": "t", "value": {"field": "x", "agg": "avg_wday", "avgDateField": "d", "applyHolidays": flag}}
    A._resolve_report_variables(None, [v])
    assert bool(seen[0].applyHolidays) is flag


def test_dates_endpoint(monkeypatch):
    monkeypatch.setattr(query, "_load_holidays", lambda: frozenset({"2027-01-01", "2026-12-25"}))
    assert holidays.holiday_dates() == ["2026-12-25", "2027-01-01"]
