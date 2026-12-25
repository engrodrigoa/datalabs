{{ config(
    materialized='table',
    schema='gold',
    tags=['rfb'],
    indexes=[
      {'columns': ['sk_estabelecimento'], 'type': 'btree', 'unique': True},
      {'columns': ['sk_empresa'], 'type': 'btree'},
      {'columns': ['uf', 'codg_municipio'], 'type': 'btree'}
    ]
) }}

WITH stg_estabelecimentos AS (
    SELECT * FROM {{ ref('stg_rfb_estabelecimentos') }}
)

SELECT
    e.sk_estabelecimento,
    e.sk_empresa,

    e.tipo_logradouro,
    e.logradouro,
    e.numero,
    e.complemento,
    e.bairro,
    e.cep,
    e.uf,
    e.codg_municipio,
    e.ddd_1,
    e.telefone_1,
    e.correio_eletronico,
    NOW() AS data_carga

FROM stg_estabelecimentos e
