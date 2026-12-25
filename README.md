# Range Shard Partitioner

Particionador de shards por intervalo de chaves (range sharding), com
divisao automatica (split) quando um shard cresce demais — o modelo usado
por Bigtable, HBase e CockroachDB, como alternativa ao sharding por hash
quando varreduras por intervalo (range scans) sao importantes.

## Funcionalidades

- `put(chave)`: insere uma chave no shard correto (por ordem
  lexicografica); divide automaticamente o shard em dois se ele ultrapassar
  `max_keys_per_shard`.
- `shard_for(chave)`: localiza o shard responsavel por uma chave.
- `range_scan(inicio, fim)`: retorna todas as chaves no intervalo,
  percorrendo apenas os shards que de fato intersectam o intervalo pedido.
- `boundaries()`: lista as chaves iniciais de cada shard (os pontos de
  corte do espaco de chaves).

## Problema resolvido / Arquitetura

Sharding por hash (ver o projeto `consistent-hash-ring`) distribui chaves
uniformemente, mas destroi a ordem: uma varredura "todas as chaves entre
X e Y" precisaria consultar todos os shards, ja que chaves proximas em
ordem podem estar em shards completamente diferentes. Sharding por range
resolve isso mantendo cada shard responsavel por um intervalo contiguo de
chaves ordenadas — uma varredura por intervalo toca apenas os poucos
shards que realmente contêm chaves nesse intervalo. O trade-off e que
chaves com padroes de acesso desbalanceados (ex: todas as nova chaves
sendo sequenciais, como IDs incrementais) podem concentrar toda a carga
de escrita no ultimo shard (hotspotting) — por isso o split automatico ao
atingir `max_keys_per_shard` e essencial para que o sistema continue
distribuindo carga conforme cresce.

- `src/range_sharding/partitioner.py` — `RangeShardPartitioner`: mantem
  uma lista ordenada de `Shard`s, cada um com `start_key`/`end_key` e suas
  chaves; `_split` divide um shard no ponto medio de suas chaves
  ordenadas.

## Instalacao

```powershell
pip install -r requirements.txt
```

## Uso

```python
from range_sharding.partitioner import RangeShardPartitioner

partitioner = RangeShardPartitioner(max_keys_per_shard=10000)
partitioner.put("usuario:00042")

chaves_no_intervalo = partitioner.range_scan("usuario:00000", "usuario:00100")
```

## Testes

```powershell
pytest -v
```

11 testes cobrindo insercao, split automatico, integridade de chaves
apos multiplos splits (cada chave pertence a exatamente um shard),
varredura por intervalo cruzando shards e contiguidade dos limites entre
shards.

## Limitacoes conhecidas

- Nao implementa merge de shards pequenos (ao contrario, apenas cresce o
  numero de shards); um sistema real tambem mesclaria shards que ficaram
  muito pequenos apos exclusoes em massa.
- Em memoria, de processo unico; nao modela a migracao fisica de dados
  entre maquinas que um split real exigiria em um cluster distribuido.

## Licenca

MIT
