from __future__ import annotations
from unittest.mock import AsyncMock, MagicMock, patch
import pytest
from src.apps.redis import RedisHealth, RedisManager, RedisStats, get_redis_manager
from src.apps.redis.helpers import qualify_key, sanitize_redis_url
from src.config import Settings
from src.helpers import ExternalServiceError, ValidationError


@pytest.fixture(autouse=True)
def _reset_singleton() -> None:
    RedisManager.reset_instance()
    yield
    RedisManager.reset_instance()


def test_redis_settings_loaded_from_control_panel() -> None:
    assert Settings.REDIS_URL.startswith("redis://")
    assert Settings.REDIS_MAX_CONNECTIONS >= 4
    assert Settings.REDIS_SOCKET_TIMEOUT >= 0.5
    assert Settings.REDIS_CONNECT_TIMEOUT >= 0.5
    assert Settings.REDIS_POOL_TIMEOUT >= 0.5
    assert not hasattr(Settings, "REDIS_ENABLED")


def test_url_sanitization_and_key_prefix_isolation() -> None:
    assert sanitize_redis_url("redis://user:supersecret@127.0.0.1:6379/0") == "127.0.0.1:6379/0"
    assert sanitize_redis_url("rediss://:pass@redis.internal:6380/2") == "redis.internal:6380/2"
    assert sanitize_redis_url("redis://127.0.0.1:6379/0") == "127.0.0.1:6379/0"

    assert qualify_key("job:dedup:abc", "") == "job:dedup:abc"
    assert qualify_key("job:dedup:abc", "vidula") == "vidula:job:dedup:abc"
    assert qualify_key("vidula:job:dedup:abc", "vidula") == "vidula:job:dedup:abc"


def test_singleton_and_stats_snapshot() -> None:
    m1 = get_redis_manager()
    m2 = RedisManager.get_instance()
    assert m1 is m2
    stats = m1.stats()
    assert isinstance(stats, RedisStats)
    assert stats.connected is False
    assert stats.max_connections == Settings.REDIS_MAX_CONNECTIONS


@pytest.mark.asyncio
async def test_redis_start_success_and_stop() -> None:
    mgr = RedisManager(url="redis://:secret@127.0.0.1:6379/0", key_prefix="proj")
    mock_client = AsyncMock()
    mock_client.ping = AsyncMock(return_value=True)
    mock_client.aclose = AsyncMock()
    mock_pool = AsyncMock()
    mock_pool.disconnect = AsyncMock()

    with patch.object(mgr._pool, "require_client", return_value=mock_client):
        await mgr.start()
        assert mgr.endpoint == "127.0.0.1:6379/0"
        mock_client.ping.assert_awaited_once()

        health = await mgr.health()
        assert isinstance(health, RedisHealth)
        assert health.healthy is True
        assert health.endpoint == "127.0.0.1:6379/0"
        assert health.latency_ms is not None and health.latency_ms >= 0.0

    mgr._pool._client = mock_client
    mgr._pool._pool = mock_pool
    await mgr.stop()
    mock_client.aclose.assert_awaited_once()
    mock_pool.disconnect.assert_awaited_once()
    assert mgr.connected is False


@pytest.mark.asyncio
async def test_redis_start_fails_fast_with_zero_fallback() -> None:
    mgr = RedisManager(url="redis://127.0.0.1:6399/0")
    mock_client = AsyncMock()
    mock_client.ping = AsyncMock(side_effect=ConnectionError("Connection refused"))

    with patch.object(mgr._pool, "require_client", return_value=mock_client):
        with patch("asyncio.sleep", new_callable=AsyncMock):
            with pytest.raises(ExternalServiceError) as exc_info:
                await mgr.start()
    assert "Redis connection failed" in str(exc_info.value)
    assert mgr.connected is False


@pytest.mark.asyncio
async def test_redis_kv_json_scan_and_queue_with_prefix() -> None:
    mgr = RedisManager(key_prefix="vidula")
    mock_client = AsyncMock()
    mock_client.get = AsyncMock(return_value='{"k": 1}')
    mock_client.set = AsyncMock(return_value=True)
    mock_client.delete = AsyncMock(return_value=2)
    mock_client.scan = AsyncMock(side_effect=[(0, ["vidula:tmp:1", "vidula:tmp:2"])])
    mock_client.incr = AsyncMock(return_value=5)
    mock_client.expire = AsyncMock(return_value=True)
    mock_client.exists = AsyncMock(return_value=1)
    mock_client.lpush = AsyncMock(return_value=1)
    mock_client.rpop = AsyncMock(return_value="job_42")
    mock_client.llen = AsyncMock(return_value=3)

    with patch.object(mgr._pool, "require_client", return_value=mock_client):
        assert await mgr.set_json("state:1", {"k": 1}, ex=60) is True
        mock_client.set.assert_awaited_with("vidula:state:1", '{"k": 1}', ex=60, nx=False)

        assert await mgr.get_json("state:1") == {"k": 1}
        mock_client.get.assert_awaited_with("vidula:state:1")

        assert await mgr.delete_pattern("tmp:*") == 2
        mock_client.scan.assert_awaited_with(cursor=0, match="vidula:tmp:*", count=200)

        assert await mgr.incr("counter") == 5
        assert await mgr.expire("counter", 30) is True
        assert await mgr.exists_key("counter") is True
        assert await mgr.lpush("jobs:queue:guest", "job_42") == 1
        assert await mgr.rpop("jobs:queue:guest") == "job_42"
        assert await mgr.llen("jobs:queue:guest") == 3


@pytest.mark.asyncio
async def test_redis_compiled_lua_dedup_and_eval_int_list() -> None:
    mgr = RedisManager(key_prefix="gov")
    compiled_script = AsyncMock(side_effect=[[1, "worker-1"], [0, "worker-1"], 1, [3, 10]])
    mock_client = MagicMock()
    mock_client.register_script = MagicMock(return_value=compiled_script)

    with patch.object(mgr._pool, "require_client", return_value=mock_client):
        acquired, owner = await mgr.acquire_dedup("job:dedup:h1", "worker-1", ex=120)
        assert acquired is True
        assert owner == "worker-1"

        acquired2, owner2 = await mgr.acquire_dedup("job:dedup:h1", "worker-2", ex=120)
        assert acquired2 is False
        assert owner2 == "worker-1"

        assert await mgr.release_dedup("job:dedup:h1", "worker-1") is True

        res = await mgr.eval_int_list("return {3, 10}", ("rate:a",), ("60",))
        assert res == [3, 10]
        assert mgr.stats().cached_scripts == 3


@pytest.mark.asyncio
async def test_redis_eval_int_list_rejects_bad_payload() -> None:
    mgr = RedisManager()
    compiled_script = AsyncMock(return_value=["not-an-int"])
    mock_client = MagicMock()
    mock_client.register_script = MagicMock(return_value=compiled_script)

    with patch.object(mgr._pool, "require_client", return_value=mock_client):
        with pytest.raises(ValidationError):
            await mgr.eval_int_list("return {'bad'}", ("k",), ())


@pytest.mark.asyncio
async def test_redis_pubsub_publish_and_subscribe_cleanup() -> None:
    mgr = RedisManager(key_prefix="app")
    mock_pubsub = AsyncMock()
    mock_pubsub.subscribe = AsyncMock()
    mock_pubsub.unsubscribe = AsyncMock()
    mock_pubsub.aclose = AsyncMock()
    mock_pubsub.get_message = AsyncMock(
        side_effect=[{"type": "message", "data": "hello-world"}]
    )

    mock_client = MagicMock()
    mock_client.publish = AsyncMock(return_value=2)
    mock_client.pubsub = MagicMock(return_value=mock_pubsub)

    with patch.object(mgr._pool, "require_client", return_value=mock_client):
        count = await mgr.publish("sse:jobs", "hello-world")
        assert count == 2
        mock_client.publish.assert_awaited_with("app:sse:jobs", "hello-world")

        received: list[str] = []
        gen = mgr.subscribe("sse:jobs")
        received.append(await anext(gen))
        await gen.aclose()

        assert received == ["hello-world"]
        mock_pubsub.subscribe.assert_awaited_with("app:sse:jobs")
        mock_pubsub.unsubscribe.assert_awaited_with("app:sse:jobs")
        mock_pubsub.aclose.assert_awaited_once()


@pytest.mark.asyncio
async def test_redis_concurrency_quota_acquire_and_release() -> None:
    mgr = RedisManager(key_prefix="gov")
    compiled_script = AsyncMock(side_effect=[[1, 0], [0, 1], 1])
    mock_client = MagicMock()
    mock_client.register_script = MagicMock(return_value=compiled_script)

    with patch.object(mgr._pool, "require_client", return_value=mock_client):
        allowed, idx = await mgr.acquire_concurrency_quota(
            ("job:quota:ip:1.2.3.4", "job:quota:user:u1"),
            (5, 15),
            ttl=600,
        )
        assert allowed is True
        assert idx == 0

        allowed2, idx2 = await mgr.acquire_concurrency_quota(
            ("job:quota:ip:1.2.3.4", "job:quota:user:u1"),
            (5, 15),
            ttl=600,
        )
        assert allowed2 is False
        assert idx2 == 1

        await mgr.release_concurrency_quota(("job:quota:ip:1.2.3.4", "job:quota:user:u1"))


@pytest.mark.asyncio
async def test_redis_sharded_spublish_and_ssubscribe_cleanup() -> None:
    mgr = RedisManager(key_prefix="app")
    mock_pubsub = AsyncMock()
    mock_pubsub.ssubscribe = AsyncMock()
    mock_pubsub.sunsubscribe = AsyncMock()
    mock_pubsub.aclose = AsyncMock()
    mock_pubsub.get_message = AsyncMock(
        side_effect=[{"type": "smessage", "data": "shard-event"}]
    )

    mock_client = MagicMock()
    mock_client.spublish = AsyncMock(return_value=1)
    mock_client.pubsub = MagicMock(return_value=mock_pubsub)

    with patch.object(mgr._pool, "require_client", return_value=mock_client):
        count = await mgr.spublish("sse:jobs:scope:j1", "shard-event")
        assert count == 1
        mock_client.spublish.assert_awaited_with("app:sse:jobs:scope:j1", "shard-event")

        received: list[str] = []
        gen = mgr.ssubscribe("sse:jobs:scope:j1")
        received.append(await anext(gen))
        await gen.aclose()

        assert received == ["shard-event"]
        mock_pubsub.ssubscribe.assert_awaited_with("app:sse:jobs:scope:j1")
        mock_pubsub.sunsubscribe.assert_awaited_with("app:sse:jobs:scope:j1")
        mock_pubsub.aclose.assert_awaited_once()


@pytest.mark.asyncio
async def test_redis_stream_xadd_xgroup_xreadgroup_xack_and_xlen() -> None:
    mgr = RedisManager(key_prefix="app")
    mock_client = AsyncMock()
    mock_client.xadd = AsyncMock(return_value="100-0")
    mock_client.xgroup_create = AsyncMock(side_effect=[None, RuntimeError("BUSYGROUP Consumer Group name already exists")])
    mock_client.xreadgroup = AsyncMock(
        return_value=[("app:jobs:stream:io:premium", [("100-0", {"job_id": "j1"})])]
    )
    mock_client.xack = AsyncMock(return_value=1)
    mock_client.xlen = AsyncMock(return_value=1)

    with patch.object(mgr._pool, "require_client", return_value=mock_client):
        msg_id = await mgr.xadd("jobs:stream:io:premium", {"job_id": "j1"})
        assert msg_id == "100-0"
        mock_client.xadd.assert_awaited_with(
            "app:jobs:stream:io:premium",
            {"job_id": "j1"},
            maxlen=10000,
            approximate=True,
        )

        assert await mgr.xgroup_create("jobs:stream:io:premium", "workers") is True
        assert await mgr.xgroup_create("jobs:stream:io:premium", "workers") is False

        entries = await mgr.xreadgroup("workers", "c1", {"jobs:stream:io:premium": ">"}, count=1, block_ms=None)
        assert entries == [("jobs:stream:io:premium", [("100-0", {"job_id": "j1"})])]

        assert await mgr.xack("jobs:stream:io:premium", "workers", "100-0") == 1
        assert await mgr.xlen("jobs:stream:io:premium") == 1
