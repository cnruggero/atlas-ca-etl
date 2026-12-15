-- ============================================================
-- Atlas CA — dim_hs_capitulo (catálogo de capítulos HS cargados)
-- La tabla ya existe en atlas (creada jul-2026). Este script solo
-- versiona su contenido; idempotente (no duplica si ya existe).
-- Agregar aquí cada capítulo nuevo que se sume a CENSUS_HS2.
-- ============================================================

INSERT INTO atlas.dim_hs_capitulo (hs_capitulo, nombre_en, nombre_es)
SELECT v.hs_capitulo, v.nombre_en, v.nombre_es
FROM (VALUES
    ('61', 'Articles of apparel and clothing accessories, knitted or crocheted',
           'Prendas de vestir y accesorios, de punto'),
    ('62', 'Articles of apparel and clothing accessories, not knitted or crocheted',
           'Prendas de vestir y accesorios, no de punto (tejido plano)'),
    ('63', 'Other made-up textile articles; sets; worn clothing and worn textile articles; rags',
           'Otros articulos textiles confeccionados; conjuntos; ropa usada; trapos'),
    ('64', 'Footwear, gaiters and the like; parts of such articles',
           'Calzado, polainas y articulos analogos; partes de estos articulos')
) AS v (hs_capitulo, nombre_en, nombre_es)
WHERE NOT EXISTS (
    SELECT 1 FROM atlas.dim_hs_capitulo d WHERE d.hs_capitulo = v.hs_capitulo
);

-- Verificación:
-- SELECT hs_capitulo, nombre_es FROM atlas.dim_hs_capitulo ORDER BY 1;
