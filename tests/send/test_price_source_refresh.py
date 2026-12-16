"""Exercise freshness and atomic source/receipt publication without databases."""
from datetime import datetime, timezone
import importlib
from types import SimpleNamespace

import pytest

refresh = importlib.import_module("scripts.send.refresh_t055_condcompra")


@pytest.fixture
def adapters(monkeypatch):
    events = []
    queries = []
    since = datetime(2026, 12, 16, 7, 15)
    origins = [("GENERAL", 2, since, since, 0), ("BARRIO", 1, since, since, 0)]
    class SqlCursor:
        description = [("c_proveedor",), ("c_articulo",), ("c_sucu_empr",)]
        copied = False
        def execute(self, query): self.query = query; events.append("sql_read"); queries.append(query)
        def fetchall(self): return origins
        def fetchmany(self, size):
            if self.copied: return []
            self.copied = True
            return [(1, 1, 1), (1, 1, 2), (1, 1, 300)]
    class SqlConnection:
        def cursor(self): return SqlCursor()
        def close(self): events.append("sql_close")
    class PgCursor:
        rowcount = 3
        def __enter__(self): return self
        def __exit__(self, *a): pass
        def execute(self, query, params=None):
            self.query = str(query)
            if "price_source_refresh" in self.query:
                events.append("receipt")
                if pg.fail_receipt: raise RuntimeError("receipt failed")
                pg.receipt = params[1].adapted
            elif "TRUNCATE" in self.query: events.append("replace")
            elif "INSERT INTO" in self.query: events.append("insert")
        def fetchall(self):
            return [(x,) for x in ["c_proveedor", "c_articulo", "c_sucu_empr", "fuente_origen",
                                   "fecha_extraccion", "estado_sincronizacion"]]
        def fetchone(self):
            if "count(*)" in self.query: return (3,)
            return (since, since)
        def copy_expert(self, query, stream):
            assert len(stream.read().splitlines()) == 3
            events.append("copy")
    class PgConnection:
        fail_receipt = False
        receipt = None
        def cursor(self): return PgCursor()
        def commit(self): events.append("commit")
        def rollback(self): events.append("rollback")
        def close(self): events.append("pg_close")
    pg = PgConnection()
    monkeypatch.setattr(refresh, "load_dotenv", lambda: None)
    monkeypatch.setattr(refresh.pyodbc, "connect", lambda *a, **kw: SqlConnection())
    monkeypatch.setattr(refresh.psycopg2, "connect", lambda **kw: pg)
    monkeypatch.setattr(refresh.sql.ext, "quote_ident", lambda text, context: '"' + text.replace('"', '""') + '"')
    monkeypatch.setattr(refresh, "MINIMUM_ROWS", 3)
    for name in ("SQL_SERVER", "SQL_DATABASE", "SQL_USER", "SQL_PASSWORD", "PG_HOST", "PG_PORT", "PG_DB", "PG_USER", "PG_PASSWORD"):
        monkeypatch.setenv(name, "5432" if name == "PG_PORT" else "test")
    return SimpleNamespace(pg=pg, events=events, origins=origins, since=since, queries=queries)


def call(adapters):
    return refresh.refresh_t055_condcompra(require_source_since=adapters.since,
        receipt_id="123", started_at_utc=adapters.since.replace(tzinfo=timezone.utc))


def test_receipt_and_postgres_snapshot_commit_together(adapters):
    result = call(adapters)
    assert result["refreshed_rows"] == 3
    assert set(adapters.pg.receipt["origins"]) == {"GENERAL", "BARRIO"}
    assert adapters.events.index("receipt") < adapters.events.index("commit")
    assert "rollback" not in adapters.events


def test_failed_receipt_rolls_back_the_source_replacement(adapters):
    adapters.pg.fail_receipt = True
    with pytest.raises(RuntimeError, match="receipt failed"): call(adapters)
    assert "replace" in adapters.events and "rollback" in adapters.events
    assert "commit" not in adapters.events


@pytest.mark.parametrize("change", ["old", "missing", "undated"])
def test_unproven_or_stale_origin_is_rejected_before_copy_or_replace(adapters, change):
    if change == "old":
        adapters.origins[1] = ("BARRIO", 1, datetime(2026, 12, 15), adapters.since, 0)
    elif change == "missing": adapters.origins.pop()
    else: adapters.origins[1] = ("BARRIO", 1, None, None, 1)
    with pytest.raises(RuntimeError, match="origenes"): call(adapters)
    assert "copy" not in adapters.events and "replace" not in adapters.events


def test_targeted_refresh_reads_fresh_stage_and_default_daily_path_is_preserved(adapters):
    refresh.refresh_t055_condcompra(require_source_since=adapters.since, fresh_stage=True,
        receipt_id="123", started_at_utc=adapters.since.replace(tzinfo=timezone.utc))
    assert "_STG]" in adapters.queries[-1]
    assert adapters.pg.receipt["source_table"].endswith("_STG]")
    adapters.queries.clear()
    refresh.refresh_t055_condcompra()
    assert "_STG]" not in adapters.queries[-1]


def test_changed_native_replica_contract_is_rejected_before_execution(tmp_path, monkeypatch):
    module = importlib.import_module("flows.refresh_purchase_prices")
    queries = []
    class Cursor:
        def execute(self, query): queries.append(query)
        def fetchone(self): return ("modified native procedure",)
    class Connection:
        def cursor(self): return Cursor()
        def close(self): pass
    monkeypatch.setattr(module, "load_dotenv", lambda *a,**kw: None)
    monkeypatch.setattr(refresh.pyodbc, "connect", lambda *a,**kw: Connection())
    for key in ("SQL_SERVER","SQL_USER","SQL_PASSWORD"): monkeypatch.setenv(key,"test")
    monkeypatch.setenv("SQL_DATABASE","data-sync")
    monkeypatch.setenv("CNX_PRICE_SOURCE_REFRESH_ENABLED","true")
    env = tmp_path / "test.env"; env.write_text("")
    with pytest.raises(RuntimeError,match="contrato"): module.refresh_purchase_price_source.fn(str(env))
    assert len(queries) == 1 and "OBJECT_DEFINITION" in queries[0]
