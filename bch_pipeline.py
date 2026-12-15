#!/usr/bin/env python3
"""
bch_pipeline.py — Ingesta BCH Web-API -> Supabase (schema atlas)
Tarea 1.2 del plan MVP Atlas CA.

Flujo:
  1. Catalogo de indicadores -> upsert atlas.dim_indicador (filtrado por BCH_GRUPOS)
  2. Cifras por id individual (operacion 02, full-load) -> upsert atlas.fact_cifras
     Full-load captura revisiones retroactivas del BCH. Itera 1 llamada
     por indicador_id (mas llamadas que "por grupo", pero endpoint confirmado).

Variables de entorno (obligatorias salvo indicado):
  BCH_API_KEY        llave de suscripcion (header 'clave')
  DATABASE_URL       postgresql://etl_writer:...@<host-pooler-o-directo>:5432/postgres
  BCH_GRUPOS         csv de grupos, ej: ESR-IMAE-01,ESE-CEB-01,ESE-CEB-04,ESE-BP-01,ESE-IED-01
  BCH_ENDPOINT_CATALOGO    (opcional) default /indicadores — confirmado
  BCH_ENDPOINT_CIFRAS_POR_ID (opcional) default /indicadores/{id}/cifras — confirmado

Exit codes: 0 = OK · 1 = parcial (tasa de error > umbral) · 2 = fatal
"""

from __future__ import annotations  # permite 'str | None' etc. en Python 3.9

import os
import sys
import time
import logging
import requests
import psycopg2
from psycopg2.extras import execute_values

# ---------------------------------------------------------------- config
BASE_URL = "https://bchapi-am.azure-api.net/api/v1"

# Paths confirmados en el portal bchapi-am.developer.azure-api.net (jul-2026):
#   01 catalogo:        GET /v1/indicadores            -> BASE_URL ya incluye /api/v1
#   02 cifras por id:   GET /v1/indicadores/{id}/cifras
# Se usa la operacion 02 (por id individual) en vez de "por grupo": mas
# llamadas, pero evita depender de un endpoint de grupo no confirmado.
ENDPOINT_CATALOGO = os.getenv("BCH_ENDPOINT_CATALOGO", "/indicadores")
ENDPOINT_CIFRAS_POR_ID = os.getenv("BCH_ENDPOINT_CIFRAS_POR_ID", "/indicadores/{id}/cifras")

API_KEY = os.getenv("BCH_API_KEY")
DATABASE_URL = os.getenv("DATABASE_URL")
GRUPOS = [g.strip() for g in os.getenv("BCH_GRUPOS", "").split(",") if g.strip()]

MAX_RETRIES = 4
BACKOFF_BASE = 2.0          # segundos: 2, 4, 8, 16
TIMEOUT = 60
ERROR_RATE_THRESHOLD = 0.2  # >20% de grupos fallidos -> exit 1

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s bch_pipeline %(message)s",
)
log = logging.getLogger(__name__)


# ---------------------------------------------------------------- http
def fetch_json(path: str, params: dict | None = None) -> list | dict:
    """GET con retries/backoff. Maneja 429 (Retry-After) y 5xx."""
    url = BASE_URL + path
    params = dict(params or {})
    params.setdefault("formato", "json")
    headers = {"clave": API_KEY, "User-Agent": "BACG-AtlasCA-ETL/1.0"}

    last_exc: Exception | None = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            r = requests.get(url, headers=headers, params=params, timeout=TIMEOUT)
            if r.status_code == 429:
                wait = float(r.headers.get("Retry-After", BACKOFF_BASE * attempt))
                log.warning("429 en %s — espera %.0fs (intento %d)", path, wait, attempt)
                time.sleep(wait)
                continue
            if r.status_code >= 500:
                raise requests.HTTPError(f"{r.status_code} server error")
            r.raise_for_status()
            return r.json()
        except (requests.RequestException, ValueError) as exc:
            last_exc = exc
            wait = BACKOFF_BASE * (2 ** (attempt - 1))
            log.warning("Fallo %s (intento %d/%d): %s — reintento en %.0fs",
                        path, attempt, MAX_RETRIES, exc, wait)
            time.sleep(wait)
    raise RuntimeError(f"Agotados reintentos para {path}: {last_exc}")


# ---------------------------------------------------------------- db
UPSERT_DIM = """
    INSERT INTO atlas.dim_indicador
        (indicador_id, nombre, descripcion, periodicidad, grupo, correlativo_grupo)
    VALUES %s
    ON CONFLICT (indicador_id) DO UPDATE SET
        nombre = EXCLUDED.nombre,
        descripcion = EXCLUDED.descripcion,
        periodicidad = EXCLUDED.periodicidad,
        grupo = EXCLUDED.grupo,
        correlativo_grupo = EXCLUDED.correlativo_grupo,
        updated_at = now();
"""

UPSERT_FACT = """
    INSERT INTO atlas.fact_cifras (indicador_id, fecha, valor)
    VALUES %s
    ON CONFLICT (indicador_id, fecha) DO UPDATE SET
        valor = EXCLUDED.valor
    WHERE atlas.fact_cifras.valor IS DISTINCT FROM EXCLUDED.valor;
"""


def upsert(conn, sql: str, rows: list[tuple]) -> int:
    if not rows:
        return 0
    with conn.cursor() as cur:
        execute_values(cur, sql, rows, page_size=1000)
    conn.commit()
    return len(rows)


# ---------------------------------------------------------------- etapas
def load_catalogo(conn) -> set[int]:
    """Carga dim_indicador para los grupos configurados. Devuelve ids validos."""
    data = fetch_json(ENDPOINT_CATALOGO)
    if isinstance(data, dict):  # algunos endpoints envuelven en objeto
        data = data.get("value") or data.get("data") or []

    rows, ids = [], set()
    for item in data:
        grupo = item.get("Grupo")
        if GRUPOS and grupo not in GRUPOS:
            continue
        iid = int(item["Id"])
        ids.add(iid)
        rows.append((
            iid,
            item.get("Nombre"),
            item.get("Descripcion"),
            item.get("Periodicidad"),
            grupo,
            item.get("CorrelativoGrupo"),
        ))
    n = upsert(conn, UPSERT_DIM, rows)
    log.info("dim_indicador: %d indicadores upsertados (%d grupos)", n, len(GRUPOS))
    return ids


def load_cifras_indicador(conn, indicador_id: int) -> int:
    """Full-load de cifras de UN indicador (operacion 02) -> fact_cifras."""
    data = fetch_json(ENDPOINT_CIFRAS_POR_ID.format(id=indicador_id))
    if isinstance(data, dict):
        data = data.get("value") or data.get("data") or []

    # Algunas series devuelven la misma Fecha mas de una vez. Postgres
    # rechaza un upsert con PK repetida en el mismo comando, asi que se
    # deduplica antes: duplicados con el mismo valor se colapsan; si el
    # valor difiere, se falla el indicador (no se elige un valor a ciegas).
    por_fecha: dict[str, object] = {}
    duplicadas = 0
    conflictos: list[tuple[str, object, object]] = []
    for item in data:
        # La operacion 02 puede omitir IndicadorId en el payload (ya se
        # conoce por el path); usar el id del bucle como fuente de verdad.
        fecha = str(item["Fecha"])[:10]  # 'YYYY-MM-DD...' -> date
        valor = item.get("Valor")
        if fecha in por_fecha:
            duplicadas += 1
            if por_fecha[fecha] != valor:
                conflictos.append((fecha, por_fecha[fecha], valor))
            continue
        por_fecha[fecha] = valor

    if conflictos:
        raise ValueError(
            f"{len(conflictos)} fechas repetidas con valores distintos "
            f"(ej. {conflictos[:3]}); revisar si la serie trae varias "
            f"medidas por fecha antes de cargarla"
        )
    if duplicadas:
        log.warning("fact_cifras[id=%s]: %d fechas duplicadas con igual valor, colapsadas",
                    indicador_id, duplicadas)

    rows = [(indicador_id, f, v) for f, v in por_fecha.items()]
    n = upsert(conn, UPSERT_FACT, rows)
    log.info("fact_cifras[id=%s]: %d filas upsertadas", indicador_id, n)
    return n


# ---------------------------------------------------------------- main
def main() -> int:
    faltantes = [v for v in ("BCH_API_KEY", "DATABASE_URL", "BCH_GRUPOS")
                 if not os.getenv(v)]
    if faltantes:
        log.error("Variables de entorno faltantes: %s", ", ".join(faltantes))
        return 2

    try:
        conn = psycopg2.connect(DATABASE_URL)
    except psycopg2.Error as exc:
        log.error("Sin conexion a la base: %s", exc)
        return 2

    errores = 0
    try:
        ids = sorted(load_catalogo(conn))
        if not ids:
            log.error("Catalogo vacio para los grupos configurados — revisar paths/grupos")
            return 2

        for iid in ids:
            try:
                load_cifras_indicador(conn, iid)
            except Exception as exc:  # noqa: BLE001 — aislar fallo por indicador
                conn.rollback()
                errores += 1
                log.error("Indicador %s fallo: %s", iid, exc)
            time.sleep(0.2)  # cortesia de rate ante el gateway BCH

        tasa = errores / len(ids)
        log.info("Fin: %d/%d indicadores OK (tasa error %.0f%%)",
                 len(ids) - errores, len(ids), tasa * 100)
        return 1 if tasa > ERROR_RATE_THRESHOLD else 0
    except Exception as exc:  # noqa: BLE001
        log.error("Fallo fatal: %s", exc)
        return 2
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
