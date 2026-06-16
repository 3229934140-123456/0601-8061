"""
多级缓存系统

支持：
- L1 本地内存缓存 + L2 分布式缓存的多级架构
- 基于发布订阅的缓存失效广播
- 热点 key 自动识别与 L1 升级
- 单飞模式防止缓存击穿
- 空值缓存防止缓存穿透
- TTL 随机抖动防止缓存雪崩
- 先删缓存 + 写数据库的双写一致性策略
"""

from .types import (
    CacheValue,
    CacheItem,
    InvalidationMessage,
    Stats,
    Config,
    NilValue,
    is_nil_value,
)
from .l1_cache import L1Cache
from .l2_cache import L2Cache
from .pubsub import MemoryPubSub, InvalidationManager
from .hotspot import HotspotDetector
from .singleflight import SingleFlight
from .protector import PenetrationProtector, AvalancheProtector, BloomFilter
from .cache_manager import CacheManager

__all__ = [
    "CacheValue",
    "CacheItem",
    "InvalidationMessage",
    "Stats",
    "Config",
    "NilValue",
    "is_nil_value",
    "L1Cache",
    "L2Cache",
    "MemoryPubSub",
    "InvalidationManager",
    "HotspotDetector",
    "SingleFlight",
    "PenetrationProtector",
    "AvalancheProtector",
    "BloomFilter",
    "CacheManager",
]
