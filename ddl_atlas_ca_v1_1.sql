-- ============================================================
-- Atlas CA — DDL v1.1 (tarea 1.1) — SOLO OBJETOS, SIN ROLES
-- Ejecutar completo en el SQL Editor de Supabase.
-- Los roles se crean en un query aparte (passwords literales).
-- ============================================================

CREATE SCHEMA IF NOT EXISTS atlas;

-- ------------------------------------------------------------
-- 1. dim_indicador — catálogo BCH
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS atlas.dim_indicador (
    indicador_id      INTEGER      PRIMARY KEY,
    nombre            TEXT         NOT NULL,
    descripcion       TEXT,
    periodicidad      TEXT,
    grupo             TEXT,
    correlativo_grupo INTEGER,
    fuente            TEXT NOT NULL DEFAULT 'BCH',
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_dim_indicador_grupo
    ON atlas.dim_indicador (grupo);

-- ------------------------------------------------------------
-- 2. fact_cifras — series BCH (upsert por indicador_id+fecha)
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS atlas.fact_cifras (
    indicador_id   INTEGER      NOT NULL REFERENCES atlas.dim_indicador (indicador_id),
    fecha          DATE         NOT NULL,
    valor          NUMERIC(20,6),
    cargado_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    actualizado_at TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (indicador_id, fecha)
);

CREATE INDEX IF NOT EXISTS ix_fact_cifras_fecha
    ON atlas.fact_cifras (fecha);

-- ------------------------------------------------------------
-- 3. fact_imports_usa — US Census (PK hs+cty+periodo)
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS atlas.fact_imports_usa (
    hs_code        TEXT        NOT NULL,
    hs_desc        TEXT,
    cty_code       TEXT        NOT NULL,
    cty_name       TEXT,
    periodo        DATE        NOT NULL,
    valor_usd      NUMERIC(20,2),
    arancel_usd    NUMERIC(20,2),
    cargado_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    actualizado_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (hs_code, cty_code, periodo)
);

CREATE INDEX IF NOT EXISTS ix_imports_usa_periodo
    ON atlas.fact_imports_usa (periodo);
CREATE INDEX IF NOT EXISTS ix_imports_usa_hs_prefix
    ON atlas.fact_imports_usa (left(hs_code, 2), periodo);
CREATE INDEX IF NOT EXISTS ix_imports_usa_cty
    ON atlas.fact_imports_usa (cty_code, periodo);

-- ------------------------------------------------------------
-- 4. Trigger de actualizado_at
-- ------------------------------------------------------------
CREATE OR REPLACE FUNCTION atlas.touch_actualizado_at()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.actualizado_at := now();
    RETURN NEW;
END $$;

DROP TRIGGER IF EXISTS trg_touch_fact_cifras ON atlas.fact_cifras;
CREATE TRIGGER trg_touch_fact_cifras
    BEFORE UPDATE ON atlas.fact_cifras
    FOR EACH ROW EXECUTE FUNCTION atlas.touch_actualizado_at();

DROP TRIGGER IF EXISTS trg_touch_imports_usa ON atlas.fact_imports_usa;
CREATE TRIGGER trg_touch_imports_usa
    BEFORE UPDATE ON atlas.fact_imports_usa
    FOR EACH ROW EXECUTE FUNCTION atlas.touch_actualizado_at();

-- Verificación:
-- SELECT table_name FROM information_schema.tables WHERE table_schema = 'atlas';
