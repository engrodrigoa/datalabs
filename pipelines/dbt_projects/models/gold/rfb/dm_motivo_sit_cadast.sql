{{ config(
    materialized='table',
    schema='gold',
    tags=['rfb'],
    indexes=[
      {'columns': ['codg_motivo_sit_cadast'], 'type': 'btree', 'unique': True}
    ]
) }}

WITH stg_dm AS (
    SELECT * FROM {{ ref('stg_rfb_dim_motivo_situacao_cadastral') }}
)

SELECT
    codg_motivo_sit_cadast,
    desc_motivo_sit_cadast,
    NOW() AS data_carga
FROM stg_dm
WHERE codg_motivo_sit_cadast IS NOT NULL
