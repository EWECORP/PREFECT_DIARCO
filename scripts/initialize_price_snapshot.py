"""Manually provision the isolated price cache; never executes SGM procedures."""
import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import sys

from dotenv import dotenv_values
import psycopg2

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.send.price_snapshot import initialize_snapshot


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path, required=True)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    if not args.env_file.is_file():
        raise ValueError("No existe el archivo de entorno ETL")
    values = {**dotenv_values(args.env_file), **os.environ}
    with closing(psycopg2.connect(host=values["PG_HOST"], port=values.get("PG_PORT") or 5432,
            dbname=values["PG_DB"], user=values["PG_USER"], password=values["PG_PASSWORD"],
            connect_timeout=10, application_name="initialize_price_snapshot",
            options="-c statement_timeout=120000 -c lock_timeout=5000")) as conn:
        with conn:
            result = initialize_snapshot(conn, apply=args.apply)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
