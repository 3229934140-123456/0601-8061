"""
L1 本地内存缓存 - 基于 LRU 淘汰策略
"""
from collections import OrderedDict
from datetime import datetime, timedelta
from typing import Any, Optional, Tuple
import threading
import time

from .types import CacheItem, CacheValue, Stats


class L1Cache:
    """
    本地内存缓存，基于 LRU 淘汰策略
    线程安全，支持 TTL 过期和容量限制
    """

    def __init__(self, max_size: int, default_ttl: timedelta):
        self.max_size = max_size
        self.default_ttl = default_ttl
        self._cache: "OrderedDict[str, CacheItem]" = OrderedDict()
        self._lock = threading.RLock()
        self._stats = Stats()

    def get(self, key: str) -> Tuple[Optional[CacheValue], bool]:
        """
        获取缓存
        Returns: (缓存值, 是否命中)
        """
        with self._lock:
            if key not in self._cache:
                self._stats.l1_misses += 1
                return None, False

            item = self._cache[key]

            if datetime.now() > item.expire_at:
                del self._cache[key]
                self._stats.l1_misses += 1
                return None, False

            self._cache.move_to_end(key)
            self._stats.l1_hits += 1

            return CacheValue(
                value=item.value,
                expire_at=item.expire_at,
                create_at=item.expire_at - self.default_ttl,
                version=item.version,
                from_layer="l1"
            ), True

    def set(self, key: str, value: Any, ttl: Optional[timedelta] = None) -> None:
        """设置缓存"""
        if ttl is None:
            ttl = self.default_ttl

        with self._lock:
            if key in self._cache:
                self._cache.move_to_end(key)
                item = self._cache[key]
                item.value = value
                item.expire_at = datetime.now() + ttl
                item.version += 1
            else:
                self._cache[key] = CacheItem(
                    value=value,
                    expire_at=datetime.now() + ttl,
                    version=1
                )

            while len(self._cache) > self.max_size:
                self._cache.popitem(last=False)

    def delete(self, key: str) -> bool:
        """
        删除缓存
        Returns: 是否删除成功
        """
        with self._lock:
            if key in self._cache:
                del self._cache[key]
                return True
            return False

    def clear(self) -> None:
        """清空缓存"""
        with self._lock:
            self._cache.clear()

    def get_stats(self) -> Stats:
        """获取统计信息"""
        with self._lock:
            return Stats(
                l1_hits=self._stats.l1_hits,
                l1_misses=self._stats.l1_misses
            )

    def __len__(self) -> int:
        with self._lock:
            return len(self._cache)

    def cleanup_expired(self) -> int:
        """清理过期缓存，返回清理的数量"""
        count = 0
        now = datetime.now()
        with self._lock:
            expired_keys = [
                k for k, v in self._cache.items()
                if now > v.expire_at
            ]
            for k in expired_keys:
                del self._cache[k]
                count += 1
        return count
