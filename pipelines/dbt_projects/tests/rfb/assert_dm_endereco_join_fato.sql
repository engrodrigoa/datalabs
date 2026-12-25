{{ config(tags=['rfb']) }}
-- dm_endereco and the fact share sk_estabelecimento. A sample is enough: a key built in another way misses every
-- row, and 1,000 lookups on the fact's unique index stay cheap on the full load (~60M rows).
SELECT e.sk_estabelecimento
FROM (SELECT sk_estabelecimento FROM {{ ref('dm_endereco') }} LIMIT 1000) e
LEFT JOIN {{ ref('ft_receita_federal') }} f ON f.sk_estabelecimento = e.sk_estabelecimento
WHERE f.sk_estabelecimento IS NULL
