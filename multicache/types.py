"""
多级缓存系统 - 核心类型定义
"""
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Optional, Callable
import time
import uuid


@dataclass
class CacheValue:
    """缓存值，包含数据和元信息"""
    value: Any
    expire_at: datetime
    create_at: datetime
    version: int = 1
    hit_count: int = 0
    from_layer: str = ""  # "l1" / "l2" / "source"


@dataclass
class CacheItem:
    """内部存储的缓存项"""
    value: Any
    expire_at: datetime
    version: int = 1


@dataclass
class InvalidationMessage:
    """失效广播消息"""
    key: str
    version: int
    node_id: str
    timestamp: datetime
    reason: str = "update"  # "update" / "delete" / "manual"


@dataclass
class Stats:
    """缓存统计"""
    l1_hits: int = 0
    l1_misses: int = 0
    l2_hits: int = 0
    l2_misses: int = 0
    source_hits: int = 0
    penetrations: int = 0  # 穿透次数
    breakdowns: int = 0    # 击穿次数


@dataclass
class Config:
    """多级缓存配置"""
    node_id: str = ""
    l1_max_size: int = 10000
    l1_default_ttl: timedelta = field(default_factory=lambda: timedelta(minutes=5))
    l2_default_ttl: timedelta = field(default_factory=lambda: timedelta(minutes=30))
    hotspot_threshold: int = 100  # 成为热点的访问次数阈值
    hotspot_window: timedelta = field(default_factory=lambda: timedelta(seconds=10))
    hotspot_upgrade_ttl: timedelta = field(default_factory=lambda: timedelta(seconds=30))
    breakdown_single: bool = True  # 是否启用单飞防击穿
    penetration_guard: bool = True  # 是否启用穿透防护
    penetration_nil_ttl: timedelta = field(default_factory=lambda: timedelta(seconds=60))
    avalanche_jitter: timedelta = field(default_factory=lambda: timedelta(seconds=5))
    invalidation_channel: str = "cache:invalidation"
    consistency_mode: str = "cache-aside"  # "cache-aside" / "write-through" / "write-behind"
    delete_before_write: bool = True  # 写前删缓存策略

    def __post_init__(self):
        if not self.node_id:
            self.node_id = f"node-{uuid.uuid4().hex[:8]}"


class NilValue:
    """空值标记，用于防穿透"""
    _instance = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __repr__(self):
        return "<NilValue>"


def is_nil_value(v: Any) -> bool:
    """判断是否为空值"""
    return isinstance(v, NilValue)
