"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_redis.py
@Description: Redis分布式锁实现 - 添加扫描和清理功能
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/15
"""

import time
import uuid
from typing import TYPE_CHECKING, Optional, List, Dict, Any

from neotask.utils import redis_compat

if TYPE_CHECKING:
    import redis.asyncio as redis
    from redis.asyncio import ConnectionPool

try:
    import redis.asyncio as redis
    from redis.asyncio import ConnectionPool

    HAS_REDIS = True
except ImportError:  # pragma: no cover
    redis = None  # type: ignore[assignment]
    ConnectionPool = None  # type: ignore[assignment]
    HAS_REDIS = False

from neotask.common.constants import REDIS_KEY_PREFIX
from neotask.lock.base import ExtendResult, LockCapabilities, TaskLock

#: 默认锁键前缀：统一根前缀 + lock:，即实际键形如 ``neotask:lock:task:<id>``
DEFAULT_KEY_PREFIX = f"{REDIS_KEY_PREFIX}lock:"

#: 全局单调 fence 计数器键；刻意不在 ``lock:`` 前缀下，避免被僵尸锁扫描清理
FENCE_COUNTER_KEY = f"{REDIS_KEY_PREFIX}lock-fence"


class RedisLock(TaskLock):
    """Redis分布式锁 - 支持扫描和清理"""

    # Lua 脚本
    #: 获取锁：fence 递增与 SET NX 合并为一次往返；SET 失败返回 0。
    #: KEYS[1]=锁键，KEYS[2]=全局 fence 计数器；ARGV[1]=owner，ARGV[2]=ttl
    LUA_ACQUIRE = """
    local key = KEYS[1]
    local fence_key = KEYS[2]
    local owner = ARGV[1]
    local ttl = tonumber(ARGV[2])

    local fence = redis.call('INCR', fence_key)
    local token = owner .. ':' .. fence
    if redis.call('SET', key, token, 'NX', 'EX', ttl) then
        return fence
    end
    return 0
    """

    LUA_RELEASE = """
    local key = KEYS[1]
    local token = ARGV[1]
    
    local current = redis.call('GET', key)
    if current == token then
        return redis.call('DEL', key)
    else
        return 0
    end
    """

    LUA_EXTEND = """
    local key = KEYS[1]
    local token = ARGV[1]
    local ttl = tonumber(ARGV[2])

    local current = redis.call('GET', key)
    if not current then
        return -1
    end
    if current == token then
        return redis.call('EXPIRE', key, ttl)
    end
    return 0
    """

    LUA_GET_INFO = """
    local key = KEYS[1]
    local owner = redis.call('GET', key)
    local ttl = redis.call('TTL', key)
    
    return {owner, ttl}
    """

    def __init__(
            self,
            redis_url: str,
            key_prefix: Optional[str] = None,
            max_connections: int = 50,
    ):
        """初始化Redis锁

        Args:
            redis_url: Redis连接URL
            key_prefix: 键前缀，默认 ``neotask:lock:``（传入 None 时使用默认值）
            max_connections: 连接池上限，需 >= worker 并发数
        """
        self._redis_url = redis_url
        self._max_connections = max_connections
        self._key_prefix = key_prefix or DEFAULT_KEY_PREFIX
        # loop 安全客户端：命令统一在专用事件循环执行，避免跨 loop 冲突
        self._client: Optional[Any] = None
        # 一个锁实例可以同时持有多个锁；值为 ``{owner}:{fence}`` 的锁 token
        self._owners: Dict[str, str] = {}  # key -> token 映射


    async def _get_client(self) -> Any:
        """获取Redis客户端（loop 安全，命令在专用事件循环执行）"""
        if not HAS_REDIS:
            raise RuntimeError("redis not installed. Run: pip install neotask[redis]")
        if self._client is None:
            self._client = redis_compat.create_client(
                self._redis_url,
                max_connections=self._max_connections,
                decode_responses=True
            )
        return self._client

    def _get_key(self, key: str) -> str:
        """获取完整的键名"""
        return f"{self._key_prefix}{key}"

    @property
    def capabilities(self) -> LockCapabilities:
        """Redis 锁可续期、跨进程生效，并提供单调 fencing token。"""
        return LockCapabilities(
            renewable=True, fencing=True, cross_process=True
        )

    def get_fence(self, key: str) -> Optional[int]:
        """解析本地记录的 token 中的 fence；未持有时返回 None。"""
        token = self._owners.get(key)
        if not token or ":" not in token:
            return None
        return int(token.rsplit(":", 1)[1])

    async def acquire(self, key: str, ttl: Optional[int] = 30) -> bool:
        """获取锁

        Args:
            key: 锁的键名
            ttl: 锁的生存时间（秒）；Redis 锁必须显式过期

        Returns:
            是否成功获取锁
        """
        if ttl is None:
            raise ValueError("redis lock requires a finite ttl")
        client = await self._get_client()
        owner = str(uuid.uuid4())
        full_key = self._get_key(key)
        # fence 递增与 SET NX 合并成一次 Lua 往返。每次获取都取新的单调
        # fence：锁键过期重建后，后拿到的 token 一定大于先前持有者，
        # 供任务终态 CAS 拒绝过期写入；SET 失败返回 0，本次 fence 作废。
        script = client.register_script(self.LUA_ACQUIRE)
        fence = await script(
            keys=[full_key, FENCE_COUNTER_KEY],
            args=[owner, ttl],
        )

        if fence:
            # 存储 token 用于后续操作
            self._owners[key] = f"{owner}:{fence}"
            return True
        return False

    async def release(self, key: str) -> bool:
        """释放锁

        Args:
            key: 锁的键名

        Returns:
            是否成功释放锁
        """
        client = await self._get_client()
        full_key = self._get_key(key)

        # 获取该锁对应的 owner
        owner = self._owners.get(key)
        if not owner:
            return False

        script = client.register_script(self.LUA_RELEASE)
        result = await script(
            keys=[full_key],
            args=[owner]
        )

        if result == 1:
            # 清理本地记录
            self._owners.pop(key, None)
            return True

        return False

    async def extend(self, key: str, ttl: int = 30) -> bool:
        """延长锁的生存时间

        只有本实例仍是该锁的持有者时才续期。多把锁各自使用自己的 owner token，
        因此同时持有多个锁时不会互相干扰。
        """
        return await self.extend_status(key, ttl) is ExtendResult.RENEWED

    async def extend_status(self, key: str, ttl: int = 30) -> ExtendResult:
        """带原因的续期：1 成功、0 持有者变化、-1 键已缺失。"""
        client = await self._get_client()
        full_key = self._get_key(key)

        # 取出该锁对应的 owner（不存在的 key 说明本实例并未持有）
        owner = self._owners.get(key)
        if not owner:
            return ExtendResult.MISMATCH

        # 比较并续期，避免与已接管该锁的其他实例竞争（GET+EXPIRE 非原子）
        script = client.register_script(self.LUA_EXTEND)
        result = await script(keys=[full_key], args=[owner, ttl])
        if result == 1:
            return ExtendResult.RENEWED
        if result == -1:
            return ExtendResult.MISSING
        return ExtendResult.MISMATCH

    async def regrab(self, key: str, ttl: int) -> bool:
        """键已过期且无人持有时，用原 owner 以 SET NX 安全重取。"""
        client = await self._get_client()
        owner = self._owners.get(key)
        if not owner:
            return False
        result = await client.set(
            self._get_key(key), owner, nx=True, ex=ttl
        )
        return bool(result)

    async def get_remaining_ttl(self, key: str) -> Optional[int]:
        """锁键的剩余 TTL（秒）；键不存在返回 None。"""
        client = await self._get_client()
        ttl = await client.ttl(self._get_key(key))
        if ttl is None or ttl < 0:
            return None
        return int(ttl)

    async def is_locked(self, key: str) -> bool:
        """检查锁是否被持有"""
        client = await self._get_client()
        full_key = self._get_key(key)
        value = await client.get(full_key)
        return value is not None

    async def get_owner(self, key: str) -> Optional[str]:
        """获取锁的持有者"""
        client = await self._get_client()
        full_key = self._get_key(key)
        return await client.get(full_key)

    # ========== 扫描和清理方法 ==========

    async def scan_locks(self, pattern: str = "*", count: int = 100) -> List[str]:
        """扫描所有锁键

        Args:
            pattern: 键名匹配模式
            count: 每次扫描数量

        Returns:
            锁键列表（完整键名）
        """
        client = await self._get_client()
        keys = []
        cursor = 0

        # 构建完整的扫描模式
        full_pattern = f"{self._key_prefix}{pattern}"

        while True:
            cursor, batch = await client.scan(
                cursor=cursor,
                match=full_pattern,
                count=count
            )
            keys.extend(batch)
            if cursor == 0:
                break

        return keys

    async def get_lock_info(self, key: str, ttl_threshold: Optional[int] = None) -> Optional[Dict[str, Any]]:
        """获取锁的详细信息

        Args:
            key: 锁键名（不含前缀）
            ttl_threshold: TTL 阈值（可选），用于判断锁是否陈旧

        Returns:
            锁信息字典
        """
        client = await self._get_client()
        full_key = self._get_key(key)

        # 获取锁信息和 TTL
        script = client.register_script(self.LUA_GET_INFO)
        result = await script(keys=[full_key])

        if not result or not result[0]:
            return None

        owner = result[0]
        ttl = result[1] if len(result) > 1 else -1

        # 获取键的空闲时间
        idle_time = await client.object("idletime", full_key)
        if idle_time is None:
            idle_time = -1

        now = time.time()

        return {
            "key": key,
            "full_key": full_key,
            "owner": owner,
            "is_locked": True,
            "created_at": now - (30 - ttl) if ttl > 0 else now,
            "expire_at": now + ttl if ttl > 0 else None,
            "ttl_remaining": ttl if ttl > 0 else 0,
            "idle_time": idle_time,
            "is_stale": ttl <= 0 or (ttl_threshold is not None and 0 < ttl <= ttl_threshold)
        }

    async def cleanup_stale_locks(self, ttl_threshold: Optional[int] = None) -> int:
        """清理僵尸锁

        Args:
            ttl_threshold: TTL 阈值（秒），TTL 小于此值的锁被视为僵尸

        Returns:
            清理的锁数量
        """
        client = await self._get_client()
        keys = await self.scan_locks(count=1000)

        cleaned = 0
        for full_key in keys:
            # 获取 TTL
            ttl = await client.ttl(full_key)

            # 检查是否应该清理
            should_clean = False

            if ttl_threshold is not None:
                # TTL 小于阈值，视为僵尸锁
                if 0 < ttl <= ttl_threshold:
                    should_clean = True
            else:
                # TTL <= 0 表示已过期（-1 表示永不过期，-2 表示不存在）
                if ttl <= 0:
                    should_clean = True

            # 额外检查：空闲时间过长的锁
            if not should_clean and ttl_threshold is not None:
                idle_time = await client.object("idletime", full_key)
                if idle_time is not None and idle_time > ttl_threshold:
                    should_clean = True

            if should_clean:
                await client.delete(full_key)
                cleaned += 1

        return cleaned

    async def cleanup_by_owner(self, owner: str) -> int:
        """清理指定持有者的所有锁

        Args:
            owner: 持有者标识

        Returns:
            清理的锁数量
        """
        client = await self._get_client()
        keys = await self.scan_locks(count=1000)

        cleaned = 0
        for full_key in keys:
            current = await client.get(full_key)
            # 锁值形如 ``{owner}:{fence}``；同时接受完整 token 或裸 owner
            if current and (
                    current == owner
                    or current.split(":", 1)[0] == owner
            ):
                await client.delete(full_key)
                cleaned += 1

        return cleaned

    async def cleanup_all_locks(self) -> int:
        """清理所有锁（用于测试）

        Returns:
            清理的锁数量
        """
        client = await self._get_client()
        keys = await self.scan_locks(count=1000)

        if keys:
            await client.delete(*keys)

        return len(keys)

    async def close(self) -> None:
        """关闭Redis连接"""
        if self._client:
            await self._client.close()
            self._client = None

    def __repr__(self) -> str:
        return f"RedisLock(url={self._redis_url})"
