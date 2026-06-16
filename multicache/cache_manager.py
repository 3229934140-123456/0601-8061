"""
多级缓存管理器 - 协调 L1/L2/回源，提供完整的缓存方案
"""
from typing import Optional, Callable, List
from datetime import datetime, timedelta
import threading
import time

from .types import Config, CacheValue, Stats, NilValue, is_nil_value
from .l1_cache import L1Cache
from .l2_cache import L2Cache
from .pubsub import MemoryPubSub, InvalidationManager
from .hotspot import HotspotDetector
from .singleflight import SingleFlight
from .protector import PenetrationProtector, AvalancheProtector


class CacheManager:
    """
    多级缓存管理器

    核心功能：
    1. 多级读写：L1 -> L2 -> 回源
    2. 失效广播：节点间通过 Pub/Sub 同步 L1 失效
    3. 热点识别：自动将热点 key 升级到 L1
    4. 击穿防护：单飞模式防止热点 key 失效瞬间击穿
    5. 穿透防护：缓存空值防止不存在 key 的穿透
    6. 雪崩防护：TTL 随机抖动防止同时过期
    7. 双写一致性：先删缓存 + 写数据库 + 广播失效

    设计重点：
    - L1 是每个节点的本地内存缓存，速度最快但容量小
    - L2 是分布式共享缓存（如 Redis），所有节点共享
    - 数据更新时，通过发布订阅通知所有节点失效 L1
    - 失效通知有延迟窗口，期间可能读到旧值，属于最终一致性
    """

    def __init__(
        self,
        config: Config,
        l1: L1Cache,
        l2: L2Cache,
        pubsub: MemoryPubSub
    ):
        self.config = config
        self.l1 = l1
        self.l2 = l2
        self.pubsub = pubsub

        self.hotspot = HotspotDetector(
            config.hotspot_threshold,
            config.hotspot_window
        )

        self.singleflight = SingleFlight()

        self.penetration = PenetrationProtector(
            config.penetration_guard,
            config.penetration_nil_ttl
        )

        self.avalanche = AvalancheProtector(
            True,
            config.avalanche_jitter
        )

        self.invalidation_mgr = InvalidationManager(
            config.node_id,
            pubsub,
            config.invalidation_channel,
            l1
        )

        self._load_func: Optional[Callable[[str], any]] = None
        self._stats = Stats()
        self._lock = threading.RLock()
        self._started = False

    def set_load_func(self, fn: Callable[[str], any]) -> None:
        """设置回源函数"""
        self._load_func = fn

    def start(self) -> None:
        """启动缓存管理器"""
        with self._lock:
            if self._started:
                return
            self.invalidation_mgr.start()
            self._started = True
            print(f"[CacheManager] Node {self.config.node_id} started")

    def stop(self) -> None:
        """停止缓存管理器"""
        with self._lock:
            if not self._started:
                return
            self.invalidation_mgr.stop()
            self._started = False

    def get(self, key: str) -> CacheValue:
        """
        获取缓存
        读路径：L1 -> L2 -> 回源

        流程说明：
        1. 先查 L1 本地缓存，命中直接返回
        2. L1 未命中，查 L2 分布式缓存
        3. L2 命中，返回数据，如果是热点则升级到 L1
        4. L2 未命中，回源到数据库
        5. 回源结果写入 L2，热点则同时写入 L1
        """
        self.hotspot.record_access(key)

        val, ok = self.l1.get(key)
        if ok:
            self._stats.l1_hits += 1

            if self.invalidation_mgr.is_invalidating(key):
                print(f"[WARN] Node={self.config.node_id} key={key} read from L1 "
                      f"during invalidation window (stale data)")

            return val

        self._stats.l1_misses += 1

        val, ok = self.l2.get(key)
        if ok:
            self._stats.l2_hits += 1

            if self.hotspot.is_hotspot(key):
                ttl = self.avalanche.add_jitter(self.config.hotspot_upgrade_ttl)
                if is_nil_value(val.value):
                    self.l1.set(key, val.value, self.config.penetration_nil_ttl)
                else:
                    self.l1.set(key, val.value, ttl)
                print(f"[Hotspot] key={key} upgraded to L1 cache")

            return val

        self._stats.l2_misses += 1

        return self._load_from_source(key)

    def _load_from_source(self, key: str) -> CacheValue:
        """从数据源加载（带击穿防护）"""
        if not self.config.breakdown_single:
            return self._do_load_source(key)

        def load_fn():
            return self._do_load_source(key)

        result, shared, error = self.singleflight.do(key, load_fn)

        if error:
            self._stats.breakdowns += 1
            raise error

        if shared:
            print(f"[SingleFlight] key={key} shared result")

        return result

    def _do_load_source(self, key: str) -> CacheValue:
        """实际回源加载"""
        if self._load_func is None:
            self._stats.penetrations += 1
            raise RuntimeError("No load function set")

        val = self._load_func(key)
        self._stats.source_hits += 1

        if val is None and self.config.penetration_guard:
            nil_val = NilValue()
            ttl = self.avalanche.add_jitter(self.config.penetration_nil_ttl)
            self.l2.set(key, nil_val, ttl)
            print(f"[PenetrationGuard] key={key} cached as nil")

            return CacheValue(
                value=None,
                expire_at=datetime.now() + ttl,
                create_at=datetime.now(),
                version=1,
                from_layer="source"
            )

        l2_ttl = self.avalanche.add_jitter(self.config.l2_default_ttl)
        self.l2.set(key, val, l2_ttl)

        if self.hotspot.is_hotspot(key):
            l1_ttl = self.avalanche.add_jitter(self.config.hotspot_upgrade_ttl)
            self.l1.set(key, val, l1_ttl)

        return CacheValue(
            value=val,
            expire_at=datetime.now() + l2_ttl,
            create_at=datetime.now(),
            version=1,
            from_layer="source"
        )

    def set(self, key: str, value: any, ttl: Optional[timedelta] = None) -> None:
        """
        设置缓存

        这是直接设置缓存的接口，通常用于预热等场景
        正常业务写入应该使用 update_and_invalidate
        """
        if ttl is None:
            ttl = self.config.l2_default_ttl

        if self.config.delete_before_write:
            self._set_with_delete_before(key, value, ttl)
        else:
            self._set_with_delete_after(key, value, ttl)

    def _set_with_delete_before(self, key: str, value: any, ttl: timedelta) -> None:
        """
        先删缓存再写的策略

        流程：
        1. 删除本地 L1
        2. 删除 L2
        3. 广播失效消息
        4. 写入 L2
        5. 写入本地 L1

        为什么先删而不是后删：
        - 如果先写再删：删缓存失败会导致数据不一致，且持续存在
        - 如果先删再写：并发读可能导致旧数据入缓存，但概率低、持续短
        - 先删 + 延迟双删 是业界常用的折中方案
        """
        print(f"[WriteStrategy] Delete-before-write, key={key}, node={self.config.node_id}")

        self.l1.delete(key)
        self.l2.delete(key)
        self.invalidation_mgr.broadcast_invalidation(key, "update")

        new_ttl = self.avalanche.add_jitter(ttl)
        self.l2.set(key, value, new_ttl)
        self.l1.set(key, value, self.avalanche.add_jitter(self.config.hotspot_upgrade_ttl))

    def _set_with_delete_after(self, key: str, value: any, ttl: timedelta) -> None:
        """
        后删缓存策略（Cache-Aside 标准写法）

        流程：
        1. 写入 L2
        2. 删除本地 L1
        3. 广播失效消息
        4. 写入本地 L1
        """
        print(f"[WriteStrategy] Delete-after-write, key={key}, node={self.config.node_id}")

        new_ttl = self.avalanche.add_jitter(ttl)
        self.l2.set(key, value, new_ttl)

        self.l1.delete(key)
        self.invalidation_mgr.broadcast_invalidation(key, "update")

        self.l1.set(key, value, self.avalanche.add_jitter(self.config.hotspot_upgrade_ttl))

    def delete(self, key: str) -> None:
        """删除缓存"""
        print(f"[Delete] key={key}, node={self.config.node_id}")

        self.l1.delete(key)
        self.l2.delete(key)
        self.invalidation_mgr.broadcast_invalidation(key, "delete")

    def update_and_invalidate(self, key: str, update_fn: Callable[[], None]) -> None:
        """
        更新数据并触发失效广播

        这是标准的 Cache-Aside 模式写操作

        步骤：
        1. （可选）先删除缓存
        2. 执行更新数据库的操作
        3. 删除本地 L1
        4. 删除 L2
        5. 广播失效消息给其他节点

        双写一致性策略说明：
        - 缓存和数据库无法做到强一致性（CAP 定理）
        - 我们采用最终一致性方案
        - 先删缓存 + 写数据库 是常见策略
        - 极端情况会有短暂不一致，业务通常可以接受
        """
        print(f"[UpdateAndInvalidate] key={key}, node={self.config.node_id} starting update")

        if self.config.delete_before_write:
            self.l1.delete(key)
            self.l2.delete(key)

        update_fn()

        self.l1.delete(key)

        if not self.config.delete_before_write:
            self.l2.delete(key)

        self.invalidation_mgr.broadcast_invalidation(key, "update")

        print(f"[UpdateAndInvalidate] key={key}, node={self.config.node_id} update completed")

    def get_stats(self) -> Stats:
        """获取统计信息"""
        with self._lock:
            return Stats(
                l1_hits=self._stats.l1_hits,
                l1_misses=self._stats.l1_misses,
                l2_hits=self._stats.l2_hits,
                l2_misses=self._stats.l2_misses,
                source_hits=self._stats.source_hits,
                penetrations=self._stats.penetrations,
                breakdowns=self._stats.breakdowns
            )

    def get_hot_keys(self) -> List[str]:
        """获取热点 key"""
        return self.hotspot.get_hot_keys()

    def is_hotspot(self, key: str) -> bool:
        """判断是否为热点"""
        return self.hotspot.is_hotspot(key)

    def get_l1_size(self) -> int:
        """获取 L1 缓存数量"""
        return len(self.l1)

    def get_l2_size(self) -> int:
        """获取 L2 缓存数量"""
        return len(self.l2)

    def get_node_id(self) -> str:
        """获取节点 ID"""
        return self.config.node_id

    def get_inflight_invalidations(self) -> int:
        """获取正在失效中的数量"""
        return self.invalidation_mgr.get_inflight_count()

    def warmup(self, keys: List[str]) -> None:
        """预热缓存"""
        print(f"[Warmup] Warming up {len(keys)} keys")
        for key in keys:
            try:
                self.get(key)
            except Exception as e:
                print(f"[WARN] warmup key={key} failed: {e}")
