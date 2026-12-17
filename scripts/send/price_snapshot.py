"""An isolated current-price cache; src remains the legacy ETL's cache."""
from psycopg2 import sql

SCHEMA = "price_snapshot"
TABLE = "t055_articulos_condcompra_costos"
TARGET = SCHEMA + "." + TABLE
MARKER = "connexa current SGM purchase-price source v1"
REFERENCES = ("t020_proveedor", "t050_articulos", "t100_empresa_suc")


def initialize_snapshot(conn, *, apply=False):
    """Provision with the ETL role, granting reads to the control-table owner.

    No source/business rows are changed. The connection must be to diarco_data;
    initialization of the exchange control must have completed first.
    """
    with conn.cursor() as cur:
        cur.execute("SELECT current_database()")
        if cur.fetchone()[0] != "diarco_data":
            raise RuntimeError("La instantanea requiere diarco_data")
        cur.execute("""SELECT pg_get_userbyid(relowner) FROM pg_class
            WHERE oid=to_regclass('integration_control.price_exchange_cursor')""")
        owner = cur.fetchone()
        if not owner:
            raise RuntimeError("Inicializar primero el control compartido de precios")
        reader = owner[0]
        cur.execute("SELECT obj_description(oid,'pg_namespace') FROM pg_namespace WHERE nspname=%s", (SCHEMA,))
        namespace = cur.fetchone()
        if namespace is not None and namespace[0] != MARKER:
            raise RuntimeError("El esquema price_snapshot existe y no pertenece a este contrato")
        result = {"status": "planned", "database": "diarco_data", "schema": SCHEMA,
                  "target_table": TARGET, "reader_role": reader, "reference_views": list(REFERENCES)}
        if not apply:
            return result
        if namespace is None:
            cur.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(SCHEMA)))
            cur.execute(sql.SQL("COMMENT ON SCHEMA {} IS %s").format(sql.Identifier(SCHEMA)), (MARKER,))
        cur.execute(sql.SQL("CREATE TABLE IF NOT EXISTS {} (LIKE {} INCLUDING DEFAULTS)").format(
            sql.Identifier(SCHEMA, TABLE), sql.Identifier("src", TABLE)))
        cur.execute(sql.SQL("CREATE UNIQUE INDEX IF NOT EXISTS t055_current_price_key ON {} (c_proveedor,c_articulo,c_sucu_empr)").format(sql.Identifier(SCHEMA, TABLE)))
        for name in REFERENCES:
            cur.execute("SELECT c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=%s AND c.relname=%s", (SCHEMA, name))
            existing = cur.fetchone()
            if existing is not None and existing[0] != "v":
                raise RuntimeError("Referencia de precios ocupada por otra relacion: " + name)
            cur.execute(sql.SQL("CREATE OR REPLACE VIEW {} AS SELECT * FROM {}").format(
                sql.Identifier(SCHEMA, name), sql.Identifier("src", name)))
        cur.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(sql.Identifier(SCHEMA), sql.Identifier(reader)))
        for name in (TABLE, *REFERENCES):
            cur.execute(sql.SQL("GRANT SELECT ON {} TO {}").format(sql.Identifier(SCHEMA, name), sql.Identifier(reader)))
        result["status"] = "initialized"
        return result


def validate_current_volume(copied, previous, evidence, previous_origins, *, minimum):
    """Compare like-for-like current snapshots; never rebase against legacy src."""
    if copied < minimum or (previous and copied < previous * 0.8):
        raise RuntimeError(f"T055 actual incompleta: fuente={copied}, instantanea anterior={previous}")
    if set(evidence or {}) != {"GENERAL", "BARRIO"}:
        raise RuntimeError("La instantanea exige ambos origenes SGM")
    expected = sum(part["rows"] for part in evidence.values())
    if copied != expected:
        raise RuntimeError(f"La copia no coincide con el corte SQL Server: copia={copied}, corte={expected}")
    for origin, part in evidence.items():
        before = previous_origins.get(origin, 0)
        if not part["rows"] or (before and part["rows"] < before * 0.8):
            raise RuntimeError("Caida de volumen del origen actual " + origin)
