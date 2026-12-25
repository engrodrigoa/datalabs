{{ config(
    materialized='table',
    schema='gold',
    tags=['rfb'],
    indexes=[
      {'columns': ['codg_natureza_juridica'], 'type': 'btree', 'unique': True}
    ]
) }}

WITH stg_dm AS (
    SELECT * FROM {{ ref('stg_rfb_dim_natureza_juridica') }}
)

SELECT 
    codg_natureza_juridica,
    desc_natureza_juridica,
    NOW() AS data_carga
FROM stg_dm
WHERE codg_natureza_juridica IS NOT NULL
