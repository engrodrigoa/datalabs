{{ config(
    materialized='table',
    schema='gold',
    tags=['rfb'],
    indexes=[
      {'columns': ['sk_simples'], 'type': 'btree', 'unique': True},
      {'columns': ['cnpj_basico'], 'type': 'btree'}
    ]
) }}

WITH stg_simples AS (
    SELECT * FROM {{ ref('stg_rfb_simples') }}
)

SELECT
    s.sk_simples,
    s.cnpj_basico,
    s.opcao_simples,
    s.data_opcao_simples,
    s.data_exclusao_simples,
    s.opcao_mei,
    s.data_opcao_mei,
    s.data_exclusao_mei,
    NOW() AS data_carga
FROM stg_simples s
WHERE s.cnpj_basico IS NOT NULL
