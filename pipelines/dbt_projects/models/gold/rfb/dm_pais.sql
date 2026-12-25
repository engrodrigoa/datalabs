{{ config(
    materialized='table',
    schema='gold',
    tags=['rfb'],
    indexes=[
      {'columns': ['codg_pais'], 'type': 'btree', 'unique': True}
    ]
) }}

WITH stg_dm AS (
    SELECT * FROM {{ ref('stg_rfb_dim_pais') }}
)

SELECT 
    codg_pais,
    desc_pais,
    NOW() AS data_carga 
FROM stg_dm
WHERE codg_pais IS NOT NULL
