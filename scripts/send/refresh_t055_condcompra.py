"""Refresh the SGM purchase-cost table into diarco_data without CDC.

The destination is replaced only after the complete SQL Server snapshot has
been copied and checked in a PostgreSQL transaction. Any failure rolls back
the replacement and leaves the previous src table available.
"""

from __future__ import annotations

import io
import logging
import os
from datetime import datetime, timezone

import psycopg2
import pyodbc
from dotenv import load_dotenv
from psycopg2 import sql
from psycopg2.extras import Json


log = logging.getLogger(__name__)
SOURCE_TABLE = "[repl].[T055_ARTICULOS_CONDCOMPRA_COSTOS]"
TARGET_TABLE = "src.t055_articulos_condcompra_costos"
METADATA_COLUMNS = frozenset({
    "fuente_origen", "fecha_extraccion", "cdc_lsn", "estado_sincronizacion"
})
MINIMUM_ROWS = 1_000_000


def _copy_value(value: object) -> str:
    if value is None:
        return r"\N"
    return (str(value).replace("\\", "\\\\").replace("\t", r"\t")
            .replace("\n", r"\n").replace("\r", r"\r"))


def _require_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Falta variable de entorno: {name}")
    return value


def refresh_t055_condcompra(*, batch_size: int = 5000, logger=None,
                           require_source_since=None, receipt_id=None, started_at_utc=None,
                           fresh_stage=False) -> dict:
    """Copy into a temporary table, then atomically replace src.T055."""
    if batch_size <= 0:
        raise ValueError("batch_size debe ser positivo")
    if fresh_stage and require_source_since is None:
        raise ValueError("La tabla de extraccion exige evidencia de vigencia")
    source_table = "[repl].[T055_ARTICULOS_CONDCOMPRA_COSTOS_STG]" if fresh_stage else SOURCE_TABLE
    output = logger or log
    load_dotenv()
    driver = os.getenv("SQL_DRIVER", "ODBC Driver 17 for SQL Server")
    sql_conn = pyodbc.connect(
        f"DRIVER={{{driver}}};SERVER={_require_env('SQL_SERVER')};"
        f"DATABASE={_require_env('SQL_DATABASE')};UID={_require_env('SQL_USER')};"
        f"PWD={_require_env('SQL_PASSWORD')}",
        timeout=0,
    )
    pg_conn = None
    try:
        pg_conn = psycopg2.connect(
            host=_require_env("PG_HOST"), port=_require_env("PG_PORT"),
            dbname=_require_env("PG_DB"), user=_require_env("PG_USER"),
            password=_require_env("PG_PASSWORD"),
            application_name="etl_diarco_scheduled_t055_refresh",
        )
        source = sql_conn.cursor()
        evidence = None
        if require_source_since is not None:
            # Lock the same replica for provenance validation and the full COPY.
            # Keep the uniform PostgreSQL snapshot time expected by V2, but return
            # authoritative extraction times rather than confusing both clocks.
            source.execute("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
            source.execute(f"""SELECT CASE WHEN C_SUCU_EMPR<300 THEN 'GENERAL' ELSE 'BARRIO' END,
                COUNT_BIG(*),MIN(FECHA_EXTRACCION),MAX(FECHA_EXTRACCION),
                SUM(CASE WHEN FECHA_EXTRACCION IS NULL THEN 1 ELSE 0 END)
                FROM {source_table} WITH(HOLDLOCK) GROUP BY CASE WHEN C_SUCU_EMPR<300 THEN 'GENERAL' ELSE 'BARRIO' END""")
            evidence = {r[0]: {"rows": r[1], "observed_from": r[2].isoformat() if r[2] else None,
                               "observed_to": r[3].isoformat() if r[3] else None, "undated": r[4]}
                        for r in source.fetchall()}
            if (set(evidence) != {"GENERAL", "BARRIO"} or any(
                    not e["rows"] or e["undated"] or not e["observed_from"]
                    or e["observed_from"] < require_source_since.isoformat() for e in evidence.values())):
                raise RuntimeError("T055 no acredita una extraccion reciente de ambos origenes")
        source.execute(f"SELECT TOP 0 * FROM {source_table}")
        available = {column[0].lower() for column in source.description}
        with pg_conn.cursor() as target:
            target.execute("""SELECT column_name FROM information_schema.columns
                WHERE table_schema='src' AND table_name='t055_articulos_condcompra_costos'
                ORDER BY ordinal_position""")
            columns = [row[0] for row in target.fetchall()]
            if not columns:
                raise RuntimeError(f"No existe {TARGET_TABLE}")
            data_columns = [col for col in columns if col not in METADATA_COLUMNS]
            missing = set(data_columns) - available
            if missing:
                raise RuntimeError(f"Columnas T055 faltantes en SGM: {sorted(missing)}")
            quoted = ", ".join(f"[{col.replace(']', ']]')}]" for col in data_columns)
            source.execute(f"SELECT {quoted} FROM {source_table}")
            target.execute("""CREATE TEMP TABLE t055_scheduled_stage
                (LIKE src.t055_articulos_condcompra_costos INCLUDING DEFAULTS)
                ON COMMIT DROP""")
            copy_sql = sql.SQL("COPY t055_scheduled_stage ({}) FROM STDIN WITH (FORMAT text, NULL '\\N')").format(
                sql.SQL(", ").join(sql.Identifier(col) for col in data_columns)
            ).as_string(pg_conn)
            copied = 0
            while batch := source.fetchmany(batch_size):
                stream = io.StringIO()
                for row in batch:
                    stream.write("\t".join(_copy_value(value) for value in row) + "\n")
                stream.seek(0)
                target.copy_expert(copy_sql, stream)
                copied += len(batch)
                if copied % 100000 < len(batch):
                    output.info("T055 copiada a staging: %s filas", copied)
            target.execute(f"SELECT count(*) FROM {TARGET_TABLE}")
            previous = target.fetchone()[0]
            if copied < MINIMUM_ROWS or (previous and copied < previous * 0.8):
                raise RuntimeError(
                    f"T055 incompleta: fuente={copied}, destino anterior={previous}"
                )
            target.execute("SET LOCAL lock_timeout = '5s'")
            target.execute(f"TRUNCATE TABLE {TARGET_TABLE}")
            insert_cols = [*data_columns, "fuente_origen", "fecha_extraccion", "estado_sincronizacion"]
            target.execute(sql.SQL("""INSERT INTO {} ({})
                SELECT {}, %s, now() AT TIME ZONE 'America/Argentina/Buenos_Aires', 1
                FROM t055_scheduled_stage""").format(
                    sql.Identifier("src", "t055_articulos_condcompra_costos"),
                    sql.SQL(", ").join(sql.Identifier(col) for col in insert_cols),
                    sql.SQL(", ").join(sql.Identifier(col) for col in data_columns),
                ), ("scheduled:repl.T055_ARTICULOS_CONDCOMPRA_COSTOS",))
            if target.rowcount != copied:
                raise RuntimeError(f"T055: copia final {target.rowcount} != {copied}")
            if evidence is not None:
                target.execute(f"SELECT min(fecha_extraccion),max(fecha_extraccion) FROM {TARGET_TABLE}")
                first, last = target.fetchone()
                if first != last:
                    raise RuntimeError("La copia PostgreSQL no es un corte unico")
                if receipt_id is not None:
                    from zoneinfo import ZoneInfo
                    receipt = {"status": "completed", "origins": evidence, "refreshed_rows": copied,
                        "source_table": source_table,
                        "started_at_utc": started_at_utc.isoformat(),
                        "finished_at_utc": datetime.now(timezone.utc).isoformat(),
                        "postgres_extracted_at": first.replace(tzinfo=ZoneInfo("America/Argentina/Buenos_Aires")).isoformat()}
                    target.execute("INSERT INTO integration_control.price_source_refresh(flow_run_id,receipt) VALUES(%s,%s)",
                                   (str(receipt_id), Json(receipt)))
        pg_conn.commit()
        result = {"previous_rows": previous, "refreshed_rows": copied}
        if evidence is not None:
            result.update(origins=evidence, postgres_extracted_at=first.isoformat())
        output.info("T055 refrescada: %s", result)
        return result
    except BaseException:
        if pg_conn is not None:
            pg_conn.rollback()
        raise
    finally:
        if pg_conn is not None:
            pg_conn.close()
        sql_conn.close()
