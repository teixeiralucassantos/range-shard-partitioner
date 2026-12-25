import bisect
from dataclasses import dataclass, field
from typing import List


class ShardNotFoundError(Exception):
    pass


class KeyNotFoundError(Exception):
    pass


@dataclass
class Shard:
    start_key: str  # inclusivo
    end_key: str  # exclusivo, ou None para o ultimo shard (sem limite superior)
    keys: list = field(default_factory=list)

    def contains(self, key: str) -> bool:
        if key < self.start_key:
            return False
        if self.end_key is not None and key >= self.end_key:
            return False
        return True


class RangeShardPartitioner:
    """Particionador de shards por intervalo (range sharding) ordenado por
    chave, no estilo do que Bigtable, HBase e CockroachCB usam: diferente
    do hash consistente, aqui chaves proximas em ordem lexicografica ficam
    no mesmo shard, o que favorece varreduras por intervalo (range scans)
    eficientes, ao custo de poder concentrar carga em um unico shard se o
    padrao de chaves nao for bem distribuido (hotspotting).

    Comeca com um unico shard cobrindo todo o espaco de chaves. Quando um
    shard cresce alem de `max_keys_per_shard`, ele e dividido em dois no
    ponto medio de suas chaves ordenadas (`split`), permitindo que o
    sistema escale horizontalmente conforme o volume de dados cresce.
    """

    def __init__(self, max_keys_per_shard: int = 1000):
        self._max_keys_per_shard = max_keys_per_shard
        self._shards: List[Shard] = [Shard(start_key="", end_key=None)]

    def _shard_index_for(self, key: str) -> int:
        starts = [s.start_key for s in self._shards]
        idx = bisect.bisect_right(starts, key) - 1
        return idx

    def shard_for(self, key: str) -> Shard:
        idx = self._shard_index_for(key)
        if idx < 0:
            raise ShardNotFoundError(f"nenhum shard cobre a chave '{key}'")
        return self._shards[idx]

    def put(self, key: str) -> Shard:
        shard = self.shard_for(key)
        if key not in shard.keys:
            bisect.insort(shard.keys, key)
        if len(shard.keys) > self._max_keys_per_shard:
            self._split(shard)
            shard = self.shard_for(key)
        return shard

    def _split(self, shard: Shard) -> None:
        mid = len(shard.keys) // 2
        split_key = shard.keys[mid]

        left = Shard(start_key=shard.start_key, end_key=split_key, keys=shard.keys[:mid])
        right = Shard(start_key=split_key, end_key=shard.end_key, keys=shard.keys[mid:])

        idx = self._shards.index(shard)
        self._shards[idx:idx + 1] = [left, right]

    def shard_count(self) -> int:
        return len(self._shards)

    def range_scan(self, start_key: str, end_key: str) -> list:
        """Retorna todas as chaves no intervalo [start_key, end_key),
        percorrendo apenas os shards que intersectam o intervalo --
        a principal vantagem do sharding por range sobre hash."""
        results = []
        for shard in self._shards:
            shard_upper = shard.end_key if shard.end_key is not None else None
            if shard_upper is not None and shard_upper <= start_key:
                continue
            if shard.start_key >= end_key:
                continue
            for key in shard.keys:
                if start_key <= key < end_key:
                    results.append(key)
        return sorted(results)

    def boundaries(self) -> List[str]:
        return [s.start_key for s in self._shards]
