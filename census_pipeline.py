#!/usr/bin/env python3
"""
census_pipeline.py — US Census International Trade API -> Supabase (schema atlas)
Tarea 1.3 del plan MVP Atlas CA. v2 (dic-2026).

Por que v2: desde dic-2026 api.census.gov esta detras de Cloudflare, que corta
con HTTP 524 toda respuesta que tarde mas de ~100 s. La consulta v1 (un mes
completo, todos los HS6, ~220 s) ya no puede completarse nunca.

Estrategia v2:
  - Unidad de consulta = (partida HS4, rango de meses). Consultas chicas.
  - Rango de meses por llamada configurable; si una llamada falla tras los
    reintentos, el rango se parte en dos y se reintenta (hasta 1 mes).
  - En backfill solo se piden los meses que faltan en la base por HS4
    (reanudable: si una corrida se corta, la siguiente sigue donde quedo).
  - La descripcion larga (I_COMMODITY_LDESC) sale de la consulta principal
    (encarece la respuesta) y se completa aparte solo para codigos sin
    descripcion. Nunca se sobreescribe una descripcion existente con NULL.

Peculiaridades ya conocidas (v1, se mantienen):
  - Respuesta array-of-arrays con header en fila 0 y columnas duplicadas.
  - Paises reales = codigos 1000-7999; agregados se calculan en Mosaic.
  - HTTP 204 = combinacion valida sin datos (no es error).
  - Si CAL_DUT_MO no esta disponible (400), se carga arancel NULL.
  - Desde dic-2026 la API exige llave incluso para consultas pequenas.

Variables de entorno:
  CENSUS_API_KEY            llave (obligatoria)
  DATABASE_URL              conexion Postgres (Session pooler)
  CENSUS_HS2                csv de capitulos, ej: 61,62,63,64
  CENSUS_HS4                (opcional) csv de partidas HS4 adicionales. Obligatoria
                            para un capitulo que aun no tiene datos en la base,
                            ej: 6401,6402,6403,6404,6405,6406
  CENSUS_MODE               backfill | incremental (default incremental = ultimos 3 meses)
  CENSUS_START              YYYY-MM (solo backfill; default 2021-01)
  CENSUS_END                YYYY-MM (default: mes actual - 2)
  CENSUS_MESES_POR_LLAMADA  meses por consulta (default 12)

Exit codes: 0 = OK · 1 = parcial (tasa error > umbral) · 2 = fatal
"""

from __future__ import annotations  # 'str | None' en Python 3.9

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
HS4_EXTRA = [h.strip() for h in os.getenv("CENSUS_HS4", "").split(",") if h.strip()]
MODE = os.getenv("CENSUS_MODE", "incremental").lower()
MESES_POR_LLAMADA = max(1, int(os.getenv("CENSUS_MESES_POR_LLAMADA", "12")))

VARS_FULL = "CTY_CODE,CTY_NAME,I_COMMODITY,GEN_VAL_MO,CAL_DUT_MO"
VARS_NO_DUTY = "CTY_CODE,CTY_NAME,I_COMMODITY,GEN_VAL_MO"

MAX_RETRIES = 3
BACKOFF = (15, 30, 60)       # segundos entre reintentos
TIMEOUT = 150                # > limite de Cloudflare (~100 s): el 524 llega antes
ERROR_RATE_THRESHOLD = 0.1
PAUSA_ENTRE_LLAMADAS = 1.0

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s census_pipeline %(message)s",
)
log = logging.getLogger(__name__)


class SinDatos(Exception):
    """204: combinacion valida sin datos."""


# ---------------------------------------------------------------- fechas
def month_range(start: str, end: str) -> list[str]:
    """['2021-01', ..., '2026-05'] inclusivo."""
    sy, sm = map(int, start.split("-"))
    ey, em = map(int, end.split("-"))
    out, y, m = [], sy, sm
    while (y, m) <= (ey, em):
        out.append(f"{y:04d}-{m:02d}")
        m += 1
        if m == 13:
            y, m = y + 1, 1
    return out


def shift_month(ym: str, delta: int) -> str:
    y, m = map(int, ym.split("-"))
    idx = y * 12 + (m - 1) + delta
    return f"{idx // 12:04d}-{idx % 12 + 1:02d}"


def default_end() -> str:
    """Mes actual - 2: el Census publica con ~6 semanas de rezago."""
    hoy = date.today()
    return shift_month(f"{hoy.year:04d}-{hoy.month:02d}", -2)


def resolve_months() -> list[str]:
    end = os.getenv("CENSUS_END") or default_end()
    if MODE == "backfill":
        start = os.getenv("CENSUS_START") or "2021-01"
    else:  # incremental: ultimos 3 meses publicados (captura revisiones)
        start = shift_month(end, -2)
    return month_range(start, end)


def contiguous_chunks(months: list[str], size: int) -> list[list[str]]:
    """Agrupa meses ordenados en tramos contiguos de a lo sumo `size`."""
    chunks: list[list[str]] = []
    for ym in sorted(months):
        if chunks and len(chunks[-1]) < size and shift_month(chunks[-1][-1], 1) == ym:
            chunks[-1].append(ym)
        else:
            chunks.append([ym])
    return chunks


# ---------------------------------------------------------------- http
def census_get(params: dict) -> list:
    """GET con reintentos. Devuelve array-of-arrays. SinDatos si 204.
    ValueError si 400 (parametros). RuntimeError si se agotan reintentos."""
    p = dict(params)
    p["key"] = API_KEY
    last: str = ""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            r = requests.get(BASE_URL, params=p, timeout=TIMEOUT,
                             headers={"User-Agent": "BACG-AtlasCA-ETL/2.0"},
                             allow_redirects=False)
            if r.status_code == 204:
                raise SinDatos()
            if r.status_code == 400:
                raise ValueError(f"400 Bad Request: {r.text[:200]}")
            if r.status_code in (301, 302):
                # p.ej. missing_key.html / invalid_key.html: no reintentar
                raise RuntimeError(f"Redireccion de Census ({r.headers.get('location')}) — revisar CENSUS_API_KEY")
            if r.status_code == 429 or r.status_code >= 500:
                last = f"HTTP {r.status_code}"
            else:
                r.raise_for_status()
                return r.json()
        except (SinDatos, ValueError, RuntimeError):
            raise
        except requests.RequestException as exc:
            last = str(exc)
        if attempt < MAX_RETRIES:
            wait = BACKOFF[min(attempt - 1, len(BACKOFF) - 1)]
            log.warning("Fallo Census (intento %d/%d): %s — reintento en %ds",
                        attempt, MAX_RETRIES, last, wait)
            time.sleep(wait)
    raise RuntimeError(f"Agotados reintentos: {last}")


def parse_rows(payload: list) -> list[dict]:
    """Header fila 0, columnas posiblemente duplicadas -> primera ocurrencia."""
    header = payload[0]
    idx: dict[str, int] = {}
    for i, name in enumerate(header):
        idx.setdefault(name, i)
    return [{name: row[i] for name, i in idx.items()} for row in payload[1:]]


def is_real_country(cty_code: str) -> bool:
    """Solo paises reales 1000-7999; excluye agregados/totales ('-', '0017', ...).
    Validado 15-jul-2026: 5700 (China) es pais real."""
    if not cty_code or not cty_code.strip().isdigit():
        return False
    return 1000 <= int(cty_code) < 8000


def time_param(months: list[str]) -> str:
    return months[0] if len(months) == 1 else f"from {months[0]} to {months[-1]}"


# ---------------------------------------------------------------- db
UPSERT_IMPORTS = """
    INSERT INTO atlas.fact_imports_usa
        (hs_code, hs_desc, cty_code, cty_name, periodo, valor_usd, arancel_usd)
    VALUES %s
    ON CONFLICT (hs_code, cty_code, periodo) DO UPDATE SET
        hs_desc = COALESCE(EXCLUDED.hs_desc, atlas.fact_imports_usa.hs_desc),
        cty_name = COALESCE(EXCLUDED.cty_name, atlas.fact_imports_usa.cty_name),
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


def hs4_desde_base(conn, hs2_list: list[str]) -> set[str]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT DISTINCT left(hs_code, 4) FROM atlas.fact_imports_usa "
            "WHERE left(hs_code, 2) = ANY(%s)", (hs2_list,))
        return {r[0] for r in cur.fetchall()}


def meses_cargados(conn, hs4: str) -> set[str]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT DISTINCT to_char(periodo, 'YYYY-MM') FROM atlas.fact_imports_usa "
            "WHERE left(hs_code, 4) = %s", (hs4,))
        return {r[0] for r in cur.fetchall()}


# ---------------------------------------------------------------- etapa
def fetch_tramo(hs4: str, months: list[str]) -> list[dict]:
    """Consulta (HS4, rango). Si falla, parte el rango en dos (hasta 1 mes)."""
    base = {"COMM_LVL": "HS6", "I_COMMODITY": f"{hs4}*", "time": time_param(months)}
    try:
        try:
            return parse_rows(census_get({**base, "get": VARS_FULL}))
        except ValueError:
            log.warning("[%s %s] CAL_DUT_MO no disponible — arancel NULL", hs4, base["time"])
            return parse_rows(census_get({**base, "get": VARS_NO_DUTY}))
    except SinDatos:
        return []
    except RuntimeError as exc:
        if len(months) == 1 or "CENSUS_API_KEY" in str(exc):
            raise
        mitad = len(months) // 2
        log.warning("[%s %s] %s — se parte en %d + %d meses",
                    hs4, base["time"], exc, mitad, len(months) - mitad)
        return fetch_tramo(hs4, months[:mitad]) + fetch_tramo(hs4, months[mitad:])


def cargar_tramo(conn, hs4: str, months: list[str]) -> int:
    recs = fetch_tramo(hs4, months)
    validos = set(months)
    filas: dict[tuple, tuple] = {}  # dedup por PK
    for rec in recs:
        hs = (rec.get("I_COMMODITY") or "").strip()
        cty = (rec.get("CTY_CODE") or "").strip()
        ym = (rec.get("time") or "").strip()
        if len(hs) != 6 or not hs.startswith(hs4) or not is_real_country(cty) or ym not in validos:
            continue
        filas[(hs, cty, ym)] = (
            hs, None, cty, rec.get("CTY_NAME"), ym + "-01",
            rec.get("GEN_VAL_MO") or None,
            rec.get("CAL_DUT_MO") or None,
        )
    n = upsert(conn, list(filas.values()))
    log.info("[%s %s] %d filas upsertadas", hs4, time_param(months), n)
    return n


def completar_descripciones(conn) -> None:
    """Best-effort: descripcion larga para HS6 que no tienen ninguna."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT hs_code, to_char(max(periodo), 'YYYY-MM') FROM atlas.fact_imports_usa "
            "WHERE left(hs_code, 2) = ANY(%s) GROUP BY hs_code "
            "HAVING count(hs_desc) = 0", (HS2_LIST,))
        pendientes = cur.fetchall()
    if not pendientes:
        return
    log.info("Descripciones pendientes: %d codigos HS6", len(pendientes))
    ok = 0
    for hs, ym in pendientes:
        try:
            payload = census_get({"get": "I_COMMODITY,I_COMMODITY_LDESC", "COMM_LVL": "HS6",
                                  "I_COMMODITY": hs, "CTY_CODE": "-", "time": ym})
            desc = parse_rows(payload)[0].get("I_COMMODITY_LDESC")
        except Exception as exc:  # noqa: BLE001 — no bloquea la carga
            log.warning("Descripcion %s no obtenida: %s", hs, exc)
            continue
        if desc:
            with conn.cursor() as cur:
                cur.execute("UPDATE atlas.fact_imports_usa SET hs_desc = %s "
                            "WHERE hs_code = %s AND hs_desc IS NULL", (desc, hs))
            conn.commit()
            ok += 1
        time.sleep(PAUSA_ENTRE_LLAMADAS)
    log.info("Descripciones completadas: %d/%d", ok, len(pendientes))


# ---------------------------------------------------------------- main
def main() -> int:
    faltantes = [v for v in ("CENSUS_API_KEY", "DATABASE_URL", "CENSUS_HS2") if not os.getenv(v)]
    if faltantes:
        log.error("Variables de entorno faltantes: %s", ", ".join(faltantes))
        return 2

    months = resolve_months()
    try:
        conn = psycopg2.connect(DATABASE_URL)
    except psycopg2.Error as exc:
        log.error("Sin conexion a la base: %s", exc)
        return 2

    try:
        hs4_list = sorted(hs4_desde_base(conn, HS2_LIST) |
                          {h for h in HS4_EXTRA if h[:2] in HS2_LIST})
        sin_partidas = [c for c in HS2_LIST if not any(h.startswith(c) for h in hs4_list)]
        if sin_partidas:
            log.error("Capitulos sin partidas HS4 conocidas: %s — definir CENSUS_HS4 "
                      "(ej. 6401,6402,...)", ", ".join(sin_partidas))
            return 2

        tareas: list[tuple[str, list[str]]] = []
        for hs4 in hs4_list:
            pedir = months
            if MODE == "backfill":  # reanudable: solo lo que falta
                cargados = meses_cargados(conn, hs4)
                pedir = [m for m in months if m not in cargados]
            tareas += [(hs4, ch) for ch in contiguous_chunks(pedir, MESES_POR_LLAMADA)]

        log.info("Modo %s: %d meses x %d partidas HS4 -> %d consultas",
                 MODE, len(months), len(hs4_list), len(tareas))

        errores = 0
        for hs4, ch in tareas:
            try:
                cargar_tramo(conn, hs4, ch)
            except Exception as exc:  # noqa: BLE001 — aislar por tramo
                conn.rollback()
                errores += 1
                log.error("[%s %s] fallo: %s", hs4, time_param(ch), exc)
                if "CENSUS_API_KEY" in str(exc):
                    return 2
            time.sleep(PAUSA_ENTRE_LLAMADAS)

        completar_descripciones(conn)

        total = len(tareas)
        tasa = errores / total if total else 0
        log.info("Fin: %d/%d consultas OK (tasa error %.0f%%)", total - errores, total, tasa * 100)
        return 1 if tasa > ERROR_RATE_THRESHOLD else 0
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
