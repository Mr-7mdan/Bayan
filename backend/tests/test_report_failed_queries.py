"""A failed query must never turn into a plausible number.

Observed in the United Executive Summary emails of 08-09/12/2026:
  * Gross Markup Today printed 0 (real: 6,127). Today = FXC + MT5; the FXC query
    failed and the expression counted it as 0.
  * Gross Markup LYTD printed 1,088,837 (real: ~302,428). The column probe hit a
    connection error, returned "no columns", and the date filter was then dropped
    as an unknown column, so all FXC markup ever was summed.

Run:  cd backend && PYTHONPATH=. ./venv/bin/python -m pytest tests/test_report_failed_queries.py -q
"""
from __future__ import annotations

import json

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app import alerts_service
from app.models import Base, Datasource
from app.routers import query
from app.schemas import QuerySpecRequest


class FlakyEngine:
    """Delegates to a real engine; the first `fail` connects raise like a dropped link."""

    def __init__(self, eng, fail=0):
        self._eng, self.fail = eng, fail

    def __getattr__(self, name):
        return getattr(self._eng, name)

    def connect(self):
        if self.fail > 0:
            self.fail -= 1
            raise ConnectionError("Can't connect to MySQL server (timed out)")
        return self._eng.connect()


def _setup(monkeypatch, transforms):
    data = create_engine("sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})
    with data.begin() as c:
        c.execute(text("create table orders (Day text, price real)"))
        c.execute(text("insert into orders values ('2025-06-01', 1), ('2026-06-01', 100)"))
    flaky = FlakyEngine(data)
    monkeypatch.setattr(query, "_engine_for_datasource", lambda *a, **k: flaky)
    monkeypatch.setattr(query, "_cache_get", lambda key: None)

    meta = create_engine("sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})
    Base.metadata.create_all(meta)
    db = sessionmaker(bind=meta)()
    db.add(Datasource(id="fxc", user_id="u", name="FXC", type="sqlite", options_json=json.dumps({"transforms": transforms})))
    db.commit()
    return db, flaky


COMPUTED = {"customColumns": [{"name": "Markup", "expr": "price * 1", "type": None,
                               "scope": {"level": "table", "widgetId": None, "table": "orders"}}],
            "transforms": [], "joins": []}


@pytest.mark.parametrize("transforms,field", [(COMPUTED, "Markup"), ({}, "price")])
@pytest.mark.parametrize("fail", [0, 1])
def test_filter_survives_a_failed_column_probe(monkeypatch, transforms, field, fail):
    db, flaky = _setup(monkeypatch, transforms)
    flaky.fail = fail
    spec = {"source": "orders", "agg": "sum", "y": field, "where": {"Day__gte": "2025-01-01", "Day__lt": "2025-12-09"}}
    res = query.run_query_spec(QuerySpecRequest(spec=spec, datasourceId="fxc", limit=10, offset=0, includeTotal=False), db)
    assert float(res.rows[0][list(res.columns).index("value")]) == 1.0


VARS = [
    {"id": "a", "name": "MarkupFXC", "source": "orders", "datasourceId": "fxc", "value": {"field": "price", "agg": "sum"}},
    {"id": "b", "name": "MarkupMT5", "source": "deals", "datasourceId": "mt5", "value": {"field": "price", "agg": "sum"}},
    {"id": "c", "name": "Markup", "type": "expression", "expression": "MarkupFXC + MarkupMT5"},
    {"id": "d", "name": "Revenue", "type": "expression", "expression": "Markup + MarkupMT5"},
]


def _resolve(monkeypatch, failures):
    """Resolve VARS where 'orders' fails `failures` times, then returns 6127; 'deals' returns 0."""
    left = {"n": failures}

    def fake(req, db):
        if req.spec.source == "orders":
            if left["n"] > 0:
                left["n"] -= 1
                raise ConnectionError("timed out")
            return query.QueryResponse(columns=["value"], rows=[[6127.0]], elapsedMs=1)
        return query.QueryResponse(columns=["value"], rows=[[0.0]], elapsedMs=1)

    monkeypatch.setattr(alerts_service, "run_query_spec", fake)
    monkeypatch.setattr(alerts_service.time, "sleep", lambda s: None)
    return alerts_service._resolve_report_variables(None, VARS)


def test_brief_failure_is_retried(monkeypatch):
    r = _resolve(monkeypatch, failures=1)
    assert r["c"] == 6127.0 and r["d"] == 6127.0


def test_lasting_failure_shows_missing_not_zero(monkeypatch):
    r = _resolve(monkeypatch, failures=99)
    assert r["a"] is None and r["c"] is None and r["d"] is None
    assert r["b"] == 0.0  # a genuine zero is still a zero
