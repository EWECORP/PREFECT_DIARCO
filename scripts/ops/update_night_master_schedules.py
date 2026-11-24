"""Move the three source deployments earlier, preserving other Prefect config.

Run from the existing E:\\ETL\\ETL_DIARCO virtual environment on the DMZ worker.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from urllib.request import Request, urlopen


SCHEDULES = (
    ('REPL_SYNC_CDC_LOTES_PROD', b'"0 5 * * *"', b'"0 3 * * *"'),
    ('MASTER_SYNC_TABULARES_POSTGRES_PROD', b'"30 5 * * *"', b'"45 3 * * *"'),
    ('MASTER_SYNC_MAESTROS_POSTGRES_PROD', b'"50 5 * * *"', b'"15 4 * * *"'),
)
API_URL = 'https://orquestador.connexa-cloud.com/api'


def update_config(data: bytes) -> bytes:
    for name, previous, desired in SCHEDULES:
        marker = b'  - name: ' + name.encode('ascii')
        start = data.index(marker)
        end = data.find(b'  - name:', start + len(marker))
        if end < 0:
            end = len(data)
        block = data[start:end]
        if desired in block and previous not in block:
            continue
        if block.count(previous) != 1:
            raise RuntimeError(f'{name}: horario anterior inesperado; revisar prefect.yaml')
        data = data[:start] + block.replace(previous, desired, 1) + data[end:]
    return data


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('--project-root', type=Path, default=Path(r'E:\ETL\ETL_DIARCO'))
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    project = args.project_root.resolve()
    config = project / 'prefect.yaml'
    original = config.read_bytes()
    updated = update_config(original)
    if not args.apply:
        print('Plan: 03:00 réplica, 03:45 tabulares, 04:15 maestros; sin cambios')
        return 0
    if updated != original:
        backup = project / f'prefect.yaml.pre_night_{datetime.now():%Y%m%d_%H%M%S}'
        shutil.copy2(config, backup)
        config.write_bytes(updated)
        print(f'Respaldo: {backup}')
    env = os.environ.copy()
    env['PREFECT_API_URL'] = API_URL
    for name, _, desired in SCHEDULES:
        command = [sys.executable, '-m', 'prefect', 'deploy', '--name', name,
                   '--prefect-file', 'prefect.yaml']
        subprocess.run(command, cwd=project, env=env, check=True)
        print(f'Publicado {name}: {desired.decode()}')
    names = [name for name, _, _ in SCHEDULES]
    body = json.dumps({'deployments': {'name': {'any_': names}}}).encode('utf-8')
    request = Request(API_URL + '/deployments/filter', data=body,
                      headers={'Content-Type': 'application/json'}, method='POST')
    with urlopen(request, timeout=30) as response:
        deployed = {item['name']: item for item in json.load(response)}
    for name, _, desired in SCHEDULES:
        schedules = deployed[name]['schedules']
        cron = desired.decode('ascii').strip('"')
        if not any(item['active'] and item['schedule'].get('cron') == cron
                   and item['schedule'].get('timezone') == 'America/Argentina/Buenos_Aires'
                   for item in schedules):
            raise RuntimeError(f'{name}: horario publicado distinto de {cron}')
    print('Los tres horarios quedaron verificados en Prefect')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
