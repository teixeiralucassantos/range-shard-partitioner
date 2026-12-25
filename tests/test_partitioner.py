import pytest

from range_sharding.partitioner import RangeShardPartitioner, ShardNotFoundError


def test_single_shard_covers_all_keys_initially():
    partitioner = RangeShardPartitioner(max_keys_per_shard=100)
    assert partitioner.shard_count() == 1
    partitioner.put("qualquer-chave")
    assert partitioner.shard_count() == 1


def test_put_adds_key_to_correct_shard():
    partitioner = RangeShardPartitioner(max_keys_per_shard=100)
    shard = partitioner.put("usuario:1")
    assert "usuario:1" in shard.keys


def test_duplicate_put_does_not_add_key_twice():
    partitioner = RangeShardPartitioner(max_keys_per_shard=100)
    partitioner.put("a")
    shard = partitioner.put("a")
    assert shard.keys.count("a") == 1


def test_shard_splits_when_exceeding_max_keys():
    partitioner = RangeShardPartitioner(max_keys_per_shard=3)
    for i in range(10):
        partitioner.put(f"k{i:03d}")
    assert partitioner.shard_count() > 1


def test_all_keys_remain_findable_after_splits():
    partitioner = RangeShardPartitioner(max_keys_per_shard=3)
    keys = [f"k{i:03d}" for i in range(20)]
    for key in keys:
        partitioner.put(key)

    for key in keys:
        shard = partitioner.shard_for(key)
        assert key in shard.keys


def test_each_key_belongs_to_exactly_one_shard_after_splits():
    partitioner = RangeShardPartitioner(max_keys_per_shard=3)
    keys = [f"k{i:03d}" for i in range(20)]
    for key in keys:
        partitioner.put(key)

    for key in keys:
        owning_shards = [s for s in partitioner._shards if key in s.keys]
        assert len(owning_shards) == 1


def test_range_scan_returns_keys_in_interval_across_shards():
    partitioner = RangeShardPartitioner(max_keys_per_shard=3)
    for i in range(20):
        partitioner.put(f"k{i:03d}")

    result = partitioner.range_scan("k005", "k010")
    assert result == [f"k{i:03d}" for i in range(5, 10)]


def test_range_scan_on_single_shard_without_splits():
    partitioner = RangeShardPartitioner(max_keys_per_shard=100)
    for i in range(10):
        partitioner.put(f"k{i:03d}")
    result = partitioner.range_scan("k003", "k007")
    assert result == ["k003", "k004", "k005", "k006"]


def test_boundaries_start_with_empty_string():
    partitioner = RangeShardPartitioner(max_keys_per_shard=100)
    assert partitioner.boundaries() == [""]


def test_boundaries_grow_after_splits():
    partitioner = RangeShardPartitioner(max_keys_per_shard=2)
    for i in range(10):
        partitioner.put(f"k{i:03d}")
    boundaries = partitioner.boundaries()
    assert boundaries == sorted(boundaries)
    assert len(boundaries) == partitioner.shard_count()


def test_shards_cover_contiguous_non_overlapping_ranges():
    partitioner = RangeShardPartitioner(max_keys_per_shard=2)
    for i in range(15):
        partitioner.put(f"k{i:03d}")

    shards = sorted(partitioner._shards, key=lambda s: s.start_key)
    for i in range(len(shards) - 1):
        assert shards[i].end_key == shards[i + 1].start_key
    assert shards[-1].end_key is None
