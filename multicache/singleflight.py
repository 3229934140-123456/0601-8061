"""
单飞模式 - 防止缓存击穿
"""
from typing import Any, Tuple
import threading


class _SingleFlightCall:
    """正在进行的调用"""

    def __init__(self):
        self.event = threading.Event()
        self.value = None
        self.error = None
        self.shared = 0


class SingleFlight:
    """
    单飞管理器
    防止缓存击穿：多个并发请求同一个 key 时，只有一个请求回源
    其他请求等待结果
    """

    def __init__(self):
        self._calls: dict = {}
        self._lock = threading.Lock()

    def do(self, key: str, fn) -> Tuple[Any, bool, Any]:
        """
        执行单飞调用

        Args:
            key: 缓存键
            fn: 回源函数

        Returns:
            (结果值, 是否共享结果, 错误)
        """
        with self._lock:
            if key in self._calls:
                call = self._calls[key]
                call.shared += 1
            else:
                call = _SingleFlightCall()
                self._calls[key] = call

        if call.shared > 0:
            call.event.wait()
            return call.value, True, call.error

        try:
            call.value, call.error = fn(), None
        except Exception as e:
            call.error = e
        finally:
            call.event.set()

        with self._lock:
            del self._calls[key]

        return call.value, False, call.error

    def forget(self, key: str) -> None:
        """手动忘记某个 key 的调用记录"""
        with self._lock:
            self._calls.pop(key, None)

    def inflight_count(self) -> int:
        """获取正在进行的调用数量"""
        with self._lock:
            return len(self._calls)
