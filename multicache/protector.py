"""
缓存防护器 - 防穿透、防雪崩、布隆过滤器
"""
from datetime import timedelta
from typing import Callable
import random
import math

from .types import NilValue, is_nil_value


class PenetrationProtector:
    """
    穿透防护器
    策略：缓存空值，防止不存在的 key 穿透到数据库

    问题场景：
    - 大量请求查询不存在的数据
    - 每次都绕过缓存直接打到数据库
    - 可能是恶意攻击或业务异常

    解决方案：
    - 对不存在的数据也缓存一个空值（NilValue）
    - 空值设置较短的 TTL
    - 下次查询直接从缓存返回空
    """

    def __init__(self, enable: bool, nil_ttl: timedelta):
        self.enable = enable
        self.nil_ttl = nil_ttl

    def wrap_load(self, load_fn: Callable) -> Callable:
        """包装回源函数，自动缓存空值"""
        if not self.enable:
            return load_fn

        def wrapped(key: str):
            result = load_fn(key)
            if result is None:
                return NilValue()
            return result

        return wrapped

    def get_nil_ttl(self) -> timedelta:
        """获取空值 TTL"""
        return self.nil_ttl

    def is_enabled(self) -> bool:
        """是否启用"""
        return self.enable


class AvalancheProtector:
    """
    雪崩防护器
    策略：给 TTL 增加随机抖动，避免大量 key 同时过期

    问题场景：
    - 大量 key 在同一时间点过期
    - 瞬间所有请求都回源到数据库
    - 数据库压力骤增，可能雪崩

    解决方案：
    - 给每个 key 的 TTL 添加随机 ±抖动值
    - 将同时过期打散到一个时间段内
    - 平滑回源流量，避免流量尖刺
    """

    def __init__(self, enable: bool, jitter: timedelta):
        self.enable = enable
        self.jitter = jitter

    def add_jitter(self, ttl: timedelta) -> timedelta:
        """给 TTL 添加随机抖动"""
        if not self.enable or self.jitter.total_seconds() <= 0:
            return ttl

        jitter_seconds = self.jitter.total_seconds()
        ttl_seconds = ttl.total_seconds()

        if jitter_seconds > ttl_seconds:
            jitter_seconds = ttl_seconds / 2

        random_jitter = random.uniform(0, jitter_seconds)

        if random.random() < 0.5:
            return ttl + timedelta(seconds=random_jitter)
        else:
            return ttl - timedelta(seconds=random_jitter)


class BloomFilter:
    """
    布隆过滤器
    用于大规模穿透防护，预判 key 是否可能存在

    适用场景：
    - 大量不存在的 key 查询
    - 数据量很大，无法全部缓存
    - 允许小概率误判

    原理：
    - 使用多个哈希函数将 key 映射到位数组
    - 添加时将对应位置设为 1
    - 查询时如果所有位都是 1，则可能存在
    - 如果有任何一位是 0，则一定不存在

    特点：
    - 有一定的误判率（可能把不存在的判断为存在）
    - 不会漏判（存在的一定判断为存在）
    - 空间效率极高
    """

    def __init__(self, size: int, hash_count: int):
        self.size = size
        self.hash_count = hash_count
        self._bitset = [False] * size

    def add(self, key: str) -> None:
        """添加元素"""
        for i in range(self.hash_count):
            h = self._hash(key, i)
            self._bitset[h % self.size] = True

    def might_contain(self, key: str) -> bool:
        """
        判断元素可能存在
        返回 True 表示可能存在，返回 False 表示一定不存在
        """
        for i in range(self.hash_count):
            h = self._hash(key, i)
            if not self._bitset[h % self.size]:
                return False
        return True

    def _hash(self, key: str, seed: int) -> int:
        """简单的哈希函数"""
        h = seed * 2654435761
        for c in key:
            h = h * ord(c) + 1315423911
            h ^= h >> 16
            h = h & 0xFFFFFFFF
        return abs(h)

    def clear(self) -> None:
        """清空布隆过滤器"""
        self._bitset = [False] * self.size

    @staticmethod
    def optimal_params(expected_elements: int, false_positive_rate: float) -> tuple:
        """
        计算最优的布隆过滤器参数
        Args:
            expected_elements: 预期元素数量
            false_positive_rate: 期望的误判率

        Returns:
            (size, hash_count)
        """
        size = int(-expected_elements * math.log(false_positive_rate) / (math.log(2) ** 2))
        hash_count = int(size / expected_elements * math.log(2))
        return max(size, 100), max(hash_count, 1)
