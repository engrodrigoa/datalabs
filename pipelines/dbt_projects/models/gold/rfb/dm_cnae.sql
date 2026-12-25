{{ config(
    materialized='table',
    schema='gold',
    tags=['rfb'],
    indexes=[
      {'columns': ['codg_cnae'], 'type': 'btree', 'unique': True}
    ]
) }}

WITH stg_dm AS (
    SELECT * FROM {{ ref('stg_rfb_dim_cnae') }}
)

SELECT
  codg_cnae,
  desc_cnae,
  NOW() AS data_carga
FROM stg_dm
