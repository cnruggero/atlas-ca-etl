-- ============================================================
-- Atlas CA — dim_region v1
-- Mapeo pais -> region, para agregados CAFTA-DR / Asia en Mosaic
-- Fuente codigos: Census Bureau Schedule C (schedule/c/country.txt)
-- Ejecutar en el SQL Editor de Supabase, dentro del schema atlas.
-- ============================================================

CREATE TABLE IF NOT EXISTS atlas.dim_region (
    cty_code   TEXT PRIMARY KEY,   -- coincide con fact_imports_usa.cty_code
    cty_name   TEXT NOT NULL,      -- nombre oficial Schedule C (referencia)
    region     TEXT NOT NULL,      -- CAFTA-DR | ASIA | OTRO
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ------------------------------------------------------------
-- CAFTA-DR (6 paises, incluye USA como miembro pero se excluye
-- aqui porque no aparece como pais "importador" en este dataset)
-- ------------------------------------------------------------
INSERT INTO atlas.dim_region (cty_code, cty_name, region) VALUES
    ('2050', 'GUATEMALA',           'CAFTA-DR'),
    ('2110', 'EL SALVADOR',         'CAFTA-DR'),
    ('2150', 'HONDURAS',            'CAFTA-DR'),
    ('2190', 'NICARAGUA',           'CAFTA-DR'),
    ('2230', 'COSTA RICA',          'CAFTA-DR'),
    ('2470', 'DOMINICAN REPUBLIC',  'CAFTA-DR')
ON CONFLICT (cty_code) DO UPDATE SET region = EXCLUDED.region, cty_name = EXCLUDED.cty_name;

-- ------------------------------------------------------------
-- Asia — principales competidores en textil/confeccion (HS 61-63)
-- Ampliar esta lista si el analisis lo requiere (ej. Sri Lanka,
-- Pakistan ya incluidos por ser relevantes en prendas de vestir).
-- ------------------------------------------------------------
INSERT INTO atlas.dim_region (cty_code, cty_name, region) VALUES
    ('5330', 'INDIA',        'ASIA'),
    ('5350', 'PAKISTAN',     'ASIA'),
    ('5380', 'BANGLADESH',   'ASIA'),
    ('5420', 'SRI LANKA',    'ASIA'),
    ('5490', 'THAILAND',     'ASIA'),
    ('5520', 'VIETNAM',      'ASIA'),
    ('5550', 'CAMBODIA',     'ASIA'),
    ('5570', 'MALAYSIA',     'ASIA'),
    ('5600', 'INDONESIA',    'ASIA'),
    ('5700', 'CHINA',        'ASIA'),
    ('5800', 'SOUTH KOREA',  'ASIA'),
    ('5820', 'HONG KONG',    'ASIA'),
    ('5830', 'TAIWAN',       'ASIA'),
    ('5880', 'JAPAN',        'ASIA')
ON CONFLICT (cty_code) DO UPDATE SET region = EXCLUDED.region, cty_name = EXCLUDED.cty_name;

-- ------------------------------------------------------------
-- Permisos: mismo patron que las demas tablas del schema atlas
-- ------------------------------------------------------------
GRANT SELECT, INSERT, UPDATE, DELETE ON atlas.dim_region TO etl_writer;
GRANT SELECT ON atlas.dim_region TO mosaic_ro;

-- ------------------------------------------------------------
-- Verificacion
-- ------------------------------------------------------------
-- SELECT region, count(*) FROM atlas.dim_region GROUP BY region;
-- Esperado: CAFTA-DR = 6, ASIA = 14

-- Query de ejemplo — diferencial arancelario CAFTA-DR vs Asia,
-- capitulo 61, ultimo mes cargado:
-- SELECT r.region,
--        sum(f.valor_usd)   AS total_usd,
--        sum(f.arancel_usd) AS total_arancel_usd,
--        round(100.0 * sum(f.arancel_usd) / NULLIF(sum(f.valor_usd),0), 2) AS tasa_efectiva_pct
-- FROM atlas.fact_imports_usa f
-- JOIN atlas.dim_region r ON r.cty_code = f.cty_code
-- WHERE f.hs_code LIKE '61%' AND f.periodo = '2025-12-01'
-- GROUP BY r.region
-- ORDER BY total_usd DESC;
