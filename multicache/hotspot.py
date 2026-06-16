"""
热点探测器 - 基于滑动窗口统计访问频率
"""
from collections import defaultdict
from datetime import datetime, timedelta
from typing import List, Dict
import threading


class HotspotDetector:
    """
    热点探测器
    基于滑动窗口统计访问次数，识别热点 key
    """

    def __init__(self, threshold: int, window: timedelta):
        self.threshold = threshold
        self.window = window
        self._records: Dict[str, "dict"] = defaultdict(lambda: {
            "count": 0,
            "window_start": datetime.now()
        })
        self._lock = threading.RLock()

    def record_access(self, key: str) -> None:
        """记录一次访问"""
        with self._lock:
            record = self._records[key]
            now = datetime.now()

            if now - record["window_start"] > self.window:
                record["count"] = 1
                record["window_start"] = now
            else:
                record["count"] += 1

    def is_hotspot(self, key: str) -> bool:
        """判断是否为热点"""
        with self._lock:
            if key not in self._records:
                return False

            record = self._records[key]
            if datetime.now() - record["window_start"] > self.window:
                return False

            return record["count"] >= self.threshold

    def get_hot_keys(self) -> List[str]:
        """获取所有热点 key"""
        with self._lock:
            now = datetime.now()
            hot_keys = []
            for key, record in self._records.items():
                if now - record["window_start"] <= self.window and record["count"] >= self.threshold:
                    hot_keys.append(key)
            return hot_keys

    def get_access_count(self, key: str) -> int:
        """获取某个 key 的访问次数"""
        with self._lock:
            if key not in self._records:
                return 0
            record = self._records[key]
            if datetime.now() - record["window_start"] > self.window:
                return 0
            return record["count"]

    def reset(self) -> None:
        """重置统计"""
        with self._lock:
            self._records.clear()
