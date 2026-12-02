#!/bin/sh
set -e

echo "Esperando MinIO y el metastore de Hive..."
python3 - << 'PY'
import socket
import sys
import time

objetivos = [("minio", 9000), ("hive-metastore", 9083)]
for host, puerto in objetivos:
    listo = False
    for _ in range(60):
        try:
            with socket.create_connection((host, puerto), 3):
                listo = True
                break
        except OSError:
            time.sleep(2)
    if not listo:
        print(f"No responde {host}:{puerto}", file=sys.stderr)
        sys.exit(1)
    print(f"{host}:{puerto} listo")
PY

python3 - << 'PY'
import zipfile
from pathlib import Path

pares = [
    ("/zips/enasic_2022.zip", "/home/joyvan/work/cuidados_observatorio/datasets/enasic_2022/csv"),
    ("/zips/enut_2024.zip", "/home/joyvan/work/cuidados_observatorio/datasets/enut_2024/csv"),
]
for zip_path, destino in pares:
    destino_path = Path(destino)
    if any(destino_path.rglob("*.csv")):
        print(f"CSV ya presentes en {destino}")
        continue
    origen = Path(zip_path)
    if not origen.is_file():
        raise SystemExit(f"Falta el archivo {zip_path}. Copia los microdatos a la carpeta datos/.")
    destino_path.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(origen) as zf:
        zf.extractall(destino_path)
    print(f"Descomprimido {origen.name} en {destino}")
PY

exec /opt/venv/bin/python /opt/app/main.py
