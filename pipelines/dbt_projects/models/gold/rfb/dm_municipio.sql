{{ config(
    materialized='table',
    schema='gold',
    tags=['rfb'],
    indexes=[
      {'columns': ['codg_municipio'], 'type': 'btree', 'unique': True}
    ]
) }}

WITH stg_dm AS (
    SELECT * FROM {{ ref('stg_rfb_dim_municipio') }}
)

SELECT
    codg_municipio,
    desc_municipio,
    NOW() AS data_carga

FROM stg_dm
WHERE codg_municipio IS NOT NULL
