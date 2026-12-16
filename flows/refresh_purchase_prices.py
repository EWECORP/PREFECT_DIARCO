"""Targeted SGM -> DMZ -> PostgreSQL refresh, with extraction evidence."""
from contextlib import closing
from datetime import datetime, timezone
import os
import hashlib
from pathlib import Path
from zoneinfo import ZoneInfo

from dotenv import load_dotenv
from prefect import flow, get_run_logger
from prefect.runtime import flow_run

from scripts.send.refresh_t055_condcompra import refresh_t055_condcompra

SOURCE_PROCEDURE_SHA256 = "2887165de30298bb30184c783767816f78f2fdc2a322848cbb91ddc7d8ef66ca"


@flow(name="sgm-price-source-refresh", retries=0, log_prints=False)
def refresh_purchase_price_source(env_file: str, odbc_driver="ODBC Driver 18 for SQL Server"):
    if not Path(env_file).is_file():
        raise ValueError("Falta el archivo de entorno del servicio ETL")
    load_dotenv(env_file, override=False)
    if os.getenv("CNX_PRICE_SOURCE_REFRESH_ENABLED", "false").lower() != "true":
        raise RuntimeError("El refresco dirigido de precios no esta habilitado")
    import pyodbc
    def escaped(value):
        return "{" + str(value).replace("}", "}}") + "}"
    cs = ";".join(k + "=" + escaped(v) for k, v in {
        "DRIVER": odbc_driver, "SERVER": os.environ["SQL_SERVER"],
        "DATABASE": os.environ["SQL_DATABASE"], "UID": os.environ["SQL_USER"],
        "PWD": os.environ["SQL_PASSWORD"], "Encrypt": "yes", "TrustServerCertificate": "yes"}.items())
    if os.environ["SQL_DATABASE"] != "data-sync":
        raise RuntimeError("El refresco requiere el gateway data-sync")
    started = datetime.now(timezone.utc)
    with closing(pyodbc.connect(cs, timeout=15)) as conn:
        conn.timeout = 1800
        cur = conn.cursor()
        cur.execute("SELECT OBJECT_DEFINITION(OBJECT_ID('repl.usp_replicar_T055_ARTICULOS_CONDCOMPRA_COSTOS'))")
        body = cur.fetchone()[0]
        if not body or hashlib.sha256(body.replace("\r\n", "\n").replace("\r", "\n").strip().encode()).hexdigest() != SOURCE_PROCEDURE_SHA256:
            raise RuntimeError("Cambio el contrato del refresco T055; revisar antes de ejecutar")
        # Its own server clock avoids host-clock ambiguity in the provenance gate.
        cur.execute("SELECT GETDATE()")
        since = cur.fetchone()[0]
        cur.execute("EXEC repl.usp_replicar_T055_ARTICULOS_CONDCOMPRA_COSTOS")
        while cur.nextset():
            pass
        conn.commit()
    os.environ["SQL_DRIVER"] = odbc_driver
    result = refresh_t055_condcompra(logger=get_run_logger(), require_source_since=since,
                                    receipt_id=flow_run.id, started_at_utc=started, fresh_stage=True)
    return {"status": "completed", "started_at_utc": started.isoformat(),
            "finished_at_utc": datetime.now(timezone.utc).isoformat(),
            "postgres_extracted_at": datetime.fromisoformat(result["postgres_extracted_at"])
                .replace(tzinfo=ZoneInfo("America/Argentina/Buenos_Aires")).isoformat(), **{
                k: v for k, v in result.items() if k != "postgres_extracted_at"}}
