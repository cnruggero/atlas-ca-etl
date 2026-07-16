#!/usr/bin/env python3
"""
census_pipeline.py — US Census International Trade API -> Supabase (schema atlas)
Tarea 1.3 del plan MVP Atlas CA.

Flujo: por cada capitulo HS2 configurado y cada mes del rango, consulta
importaciones a nivel HS6 por pais de origen y upserta atlas.fact_imports_usa.

Peculiaridades manejadas (validadas en pruebas):
  - Respuesta array-of-arrays: header en fila 0, puede traer columnas
    duplicadas -> se parsea por nombre tomando la primera ocurrencia.
  - Mezcla paises reales con agregados (5XXX, 0017 CAFTA-DR, '-') ->
    solo se cargan codigos 1000-8000; agregados se calculan en Mosaic.
  - HTTP 204 = combinacion valida sin datos (no es error).
  - Plan B wildcard: si I_COMMODITY=61* falla, se consulta COMM_LVL=HS6
    sin filtro de commodity y se filtra por prefijo en cliente.
  - Plan B arancel: si CAL_DUT_MO no esta disponible, se carga NULL.

Variables de entorno:
  CENSUS_API_KEY   llave (gratuita, CC-Zero)
  DATABASE_URL     postgresql://etl_writer:...@db.<ref>.supabase.co:5432/postgres
  CENSUS_HS2       csv de capitulos, ej: 61,62,63
  CENSUS_MODE      backfill | incremental (default: incremental = ultimos 3 meses)
  CENSUS_START     YYYY-MM (solo backfill; default 2021-01)
  CENSUS_END       YYYY-MM (default: mes actual - 2, por rezago de publicacion)

Exit codes: 0 = OK · 1 = parcial (tasa error > umbral) · 2 = fatal
"""

from __future__ import annotations  # permite 'str | None' etc. en Python 3.9

import os
import sys
import time
import logging
from datetime import date

import requests
import psycopg2
from psycopg2.extras import execute_values

# ---------------------------------------------------------------- config
BASE_URL = "https://api.census.gov/data/timeseries/intltrade/imports/hs"

API_KEY = os.getenv("CENSUS_API_KEY")
DATABASE_URL = os.getenv("DATABASE_URL")
HS2_LIST = [h.strip() for h in os.getenv("CENSUS_HS2", "").split(",") if h.strip()]
MODE = os.getenv("CENSUS_MODE", "incremental").lower()

VARS_FULL = "CTY_CODE,CTY_NAME,I_COMMODITY,I_COMMODITY_LDESC,GEN_VAL_MO,CAL_DUT_MO"
VARS_NO_DUTY = "CTY_CODE,CTY_NAME,I_COMMODITY,I_COMMODITY_LDESC,GEN_VAL_MO"

MAX_RETRIES = 4
BACKOFF_BASE = 2.0
TIMEOUT = 300  # Census puede tardar ~3-4 min en result sets grandes (validado: 220s sin filtro de commodity)
ERROR_RATE_THRESHOLD = 0.1
PAUSA_ENTRE_LLAMADAS = 0.5  # cortesia de rate

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s census_pipeline %(message)s",
)
log = logging.getLogger(__name__)


# ---------------------------------------------------------------- fechas
def month_range(start: str, end: str) -> list[str]:
    """['2021-01', ..., '2026-05'] inclusivo."""
    sy, sm = map(int, start.split("-"))
    ey, em = map(int, end.split("-"))
    out = []
    y, m = sy, sm
    while (y, m) <= (ey, em):
        out.append(f"{y:04d}-{m:02d}")
        m += 1
        if m == 13:
            y, m = y + 1, 1
    return out


def default_end() -> str:
    """Mes actual - 2: el Census publica con ~6 semanas de rezago."""
    hoy = date.today()
    y, m = hoy.year, hoy.month - 2
    if m <= 0:
        y, m = y - 1, m + 12
    return f"{y:04d}-{m:02d}"


def resolve_months() -> list[str]:
    end = os.getenv("CENSUS_END", default_end())
    if MODE == "backfill":
        start = os.getenv("CENSUS_START", "2021-01")
    else:  # incremental: ultimos 3 meses publicados (captura revisiones)
        ey, em = map(int, end.split("-"))
        m = em - 2
        y = ey
        if m <= 0:
            y, m = y - 1, m + 12
        start = f"{y:04d}-{m:02d}"
    return month_range(start, end)


# ---------------------------------------------------------------- http
def census_get(params: dict) -> list | None:
    """GET con retries. Devuelve array-of-arrays, None si 204."""
    p = dict(params)
    p["key"] = API_KEY
    last_exc: Exception | None = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            r = requests.get(BASE_URL, params=p, timeout=TIMEOUT,
                             headers={"User-Agent": "BACG-AtlasCA-ETL/1.0"})
            if r.status_code == 204:
                return None
            if r.status_code == 400:
                # error de parametros: no reintentar, escalar al caller (plan B)
                raise ValueError(f"400 Bad Request: {r.text[:200]}")
            if r.status_code == 429 or r.status_code >= 500:
                raise requests.HTTPError(f"{r.status_code}")
            r.raise_for_status()
            return r.json()
        except ValueError:
            raise
        except requests.RequestException as exc:
            last_exc = exc
            wait = BACKOFF_BASE * (2 ** (attempt - 1))
            log.warning("Fallo Census (intento %d/%d): %s — reintento en %.0fs",
                        attempt, MAX_RETRIES, exc, wait)
            time.sleep(wait)
    raise RuntimeError(f"Agotados reintentos: {last_exc}")


def parse_rows(payload: list) -> list[dict]:
    """Header fila 0, columnas posiblemente duplicadas -> primera ocurrencia."""
    header = payload[0]
    idx: dict[str, int] = {}
    for i, name in enumerate(header):
        idx.setdefault(name, i)
    out = []
    for row in payload[1:]:
        out.append({name: row[i] for name, i in idx.items()})
    return out


def is_real_country(cty_code: str) -> bool:
    """Solo paises reales 1000-7999; excluye agregados/totales.

    Validado 15-jul-2026: el codigo 5700 (China) SI es un pais real —
    no debe excluirse. No se ha identificado aun ningun codigo de
    agregado regional que caiga dentro del rango 1000-7999; los
    agregados observados en pruebas ('-' total, '0017' CAFTA-DR) caen
    fuera de ese rango numerico y ya se filtran por el chequeo de
    digitos/rango. Si aparece un agregado real dentro de 1000-7999,
    agregarlo aqui de forma explicita y documentar la fuente.
    """
    if not cty_code or not cty_code.strip().isdigit():
        return False  # '-' (total) y similares
    n = int(cty_code)
    return 1000 <= n < 8000


# ---------------------------------------------------------------- db
UPSERT_IMPORTS = """
    INSERT INTO atlas.fact_imports_usa
        (hs_code, hs_desc, cty_code, cty_name, periodo, valor_usd, arancel_usd)
    VALUES %s
    ON CONFLICT (hs_code, cty_code, periodo) DO UPDATE SET
        hs_desc = EXCLUDED.hs_desc,
        cty_name = EXCLUDED.cty_name,
        valor_usd = EXCLUDED.valor_usd,
        arancel_usd = EXCLUDED.arancel_usd
    WHERE (atlas.fact_imports_usa.valor_usd, atlas.fact_imports_usa.arancel_usd)
          IS DISTINCT FROM (EXCLUDED.valor_usd, EXCLUDED.arancel_usd);
"""


def upsert(conn, rows: list[tuple]) -> int:
    if not rows:
        return 0
    with conn.cursor() as cur:
        execute_values(cur, UPSERT_IMPORTS, rows, page_size=2000)
    conn.commit()
    return len(rows)


# ---------------------------------------------------------------- etapa
def load_month_all_hs2(conn, hs2_list: list[str], ym: str) -> dict[str, int]:
    """Un mes, TODOS los capitulos HS2 configurados en una sola llamada.

    Optimizacion (validada 15-jul-2026): como el wildcard de commodity no
    es fiable (ver nota abajo) y la consulta sin filtro ya trae TODO HS6
    del mes, se hace una unica llamada por mes y se filtra cada capitulo
    en memoria — evita pagar el costo de ~220s por cada capitulo cuando
    ya se tienen todos los datos del mes en la primera respuesta.

    NOTA (validado 15-jul-2026): el wildcard I_COMMODITY={hs2}* combinado
    con COMM_LVL=HS6 produce un 500 lento (~150s) en este endpoint — no
    es fiable. Se confirmo por curl que la consulta SIN filtro de
    commodity SI funciona (220s para un mes completo, todos los HS6).
    """
    base_params = {"time": ym, "COMM_LVL": "HS6"}
    payload = None
    duty_available = True

    try:
        payload = census_get({**base_params, "get": VARS_FULL})
    except ValueError:
        payload = census_get({**base_params, "get": VARS_NO_DUTY})
        duty_available = False
        log.warning("[%s] CAL_DUT_MO no disponible — arancel NULL", ym)

    if payload is None:  # 204
        log.info("[%s] sin datos (204)", ym)
        return {hs2: 0 for hs2 in hs2_list}

    periodo = ym + "-01"
    parsed = parse_rows(payload)  # una sola pasada de parseo para todos los capitulos

    resultados: dict[str, int] = {}
    for hs2 in hs2_list:
        rows = []
        for rec in parsed:
            hs = (rec.get("I_COMMODITY") or "").strip()
            if not hs.startswith(hs2):
                continue
            if len(hs) != 6:
                continue  # solo HS6
            cty = (rec.get("CTY_CODE") or "").strip()
            if not is_real_country(cty):
                continue
            rows.append((
                hs,
                rec.get("I_COMMODITY_LDESC"),
                cty,
                rec.get("CTY_NAME"),
                periodo,
                rec.get("GEN_VAL_MO") or None,
                (rec.get("CAL_DUT_MO") or None) if duty_available else None,
            ))
        n = upsert(conn, rows)
        log.info("[%s %s] %d filas upsertadas", hs2, ym, n)
        resultados[hs2] = n
    return resultados


# ---------------------------------------------------------------- main
def main() -> int:
    faltantes = [v for v in ("CENSUS_API_KEY", "DATABASE_URL", "CENSUS_HS2")
                 if not os.getenv(v)]
    if faltantes:
        log.error("Variables de entorno faltantes: %s", ", ".join(faltantes))
        return 2

    months = resolve_months()
    log.info("Modo %s: %d meses (1 llamada c/u) x %d capitulos HS2 filtrados en memoria",
              MODE, len(months), len(HS2_LIST))

    try:
        conn = psycopg2.connect(DATABASE_URL)
    except psycopg2.Error as exc:
        log.error("Sin conexion a la base: %s", exc)
        return 2

    total_tareas = len(months)  # una llamada por mes, no por mes x capitulo
    errores = 0
    try:
        for ym in months:
            try:
                load_month_all_hs2(conn, HS2_LIST, ym)
            except Exception as exc:  # noqa: BLE001 — aislar por mes
                conn.rollback()
                errores += 1
                log.error("[%s] fallo: %s", ym, exc)
            time.sleep(PAUSA_ENTRE_LLAMADAS)

        tasa = errores / total_tareas if total_tareas else 0
        log.info("Fin: %d/%d meses OK (tasa error %.0f%%)",
                 total_tareas - errores, total_tareas, tasa * 100)
        return 1 if tasa > ERROR_RATE_THRESHOLD else 0
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
