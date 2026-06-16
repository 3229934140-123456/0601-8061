"""
发布订阅失效广播机制
"""
from typing import Dict, List, Callable, Optional
from datetime import datetime
import threading
import json

from .types import InvalidationMessage
from .l1_cache import L1Cache


class MemoryPubSub:
    """
    内存版发布订阅，用于单机演示和测试
    生产环境可替换为 Redis Pub/Sub、Kafka、RocketMQ 等
    """

    def __init__(self):
        self._channels: Dict[str, List] = {}
        self._lock = threading.RLock()
        self._closed = False

    def publish(self, channel: str, msg: InvalidationMessage) -> None:
        """发布消息"""
        with self._lock:
            if self._closed:
                raise RuntimeError("PubSub is closed")

            subscribers = self._channels.get(channel, [])
            print(f"[PubSub] Publish to channel={channel}: key={msg.key}, from={msg.node_id}, reason={msg.reason}")

            for ch in subscribers:
                try:
                    ch.put(msg)
                except Exception:
                    pass

    def subscribe(self, channel: str):
        """
        订阅频道，返回一个消息队列
        """
        with self._lock:
            if self._closed:
                raise RuntimeError("PubSub is closed")

            import queue
            q = queue.Queue(maxsize=1000)

            if channel not in self._channels:
                self._channels[channel] = []

            self._channels[channel].append(q)
            return q

    def close(self) -> None:
        """关闭"""
        with self._lock:
            self._closed = True
            for subs in self._channels.values():
                for q in subs:
                    pass
            self._channels.clear()


class InvalidationManager:
    """
    失效管理器
    负责：
    1. 接收本地失效操作，广播到其他节点
    2. 接收其他节点的失效消息，失效本地 L1
    3. 处理失效延迟窗口内的一致性问题
    """

    def __init__(
        self,
        node_id: str,
        pubsub: MemoryPubSub,
        channel: str,
        l1: L1Cache
    ):
        self.node_id = node_id
        self.pubsub = pubsub
        self.channel = channel
        self.l1 = l1
        self._on_invalidate: Optional[Callable[[str], None]] = None
        self._lock = threading.RLock()
        self._inflight: Dict[str, datetime] = {}  # 正在失效中的 key
        self._stop_event = threading.Event()
        self._listener_thread: Optional[threading.Thread] = None

    def set_on_invalidate_callback(self, callback: Callable[[str], None]) -> None:
        """设置失效回调"""
        self._on_invalidate = callback

    def start(self) -> None:
        """启动失效监听"""
        self._listener_thread = threading.Thread(
            target=self._listen_loop,
            daemon=True,
            name=f"invalidation-listener-{self.node_id}"
        )
        self._listener_thread.start()

    def stop(self) -> None:
        """停止监听"""
        self._stop_event.set()

    def _listen_loop(self) -> None:
        """监听失效消息的循环"""
        try:
            msg_queue = self.pubsub.subscribe(self.channel)
        except Exception as e:
            print(f"[Invalidation] Failed to subscribe: {e}")
            return

        while not self._stop_event.is_set():
            try:
                import queue
                msg = msg_queue.get(timeout=0.1)
            except queue.Empty:
                continue

            if msg is None:
                break

            if msg.node_id == self.node_id:
                continue

            self._handle_invalidation(msg)

    def _handle_invalidation(self, msg: InvalidationMessage) -> None:
        """处理失效消息"""
        print(f"[Invalidation] Node={self.node_id} received invalidation: "
              f"key={msg.key}, from={msg.node_id}, reason={msg.reason}")

        with self._lock:
            self._inflight.pop(msg.key, None)

        self.l1.delete(msg.key)

        if self._on_invalidate:
            try:
                self._on_invalidate(msg.key)
            except Exception as e:
                print(f"[Invalidation] Callback error: {e}")

    def broadcast_invalidation(self, key: str, reason: str = "update") -> None:
        """广播失效消息"""
        msg = InvalidationMessage(
            key=key,
            version=0,
            node_id=self.node_id,
            timestamp=datetime.now(),
            reason=reason
        )

        with self._lock:
            self._inflight[key] = datetime.now()

        self.pubsub.publish(self.channel, msg)

    def is_invalidating(self, key: str) -> bool:
        """
        检查 key 是否正在失效中
        用于判断是否处于失效延迟窗口内
        """
        with self._lock:
            if key not in self._inflight:
                return False

            t = self._inflight[key]
            if (datetime.now() - t).total_seconds() > 5:
                del self._inflight[key]
                return False

            return True

    def get_inflight_count(self) -> int:
        """获取正在失效中的 key 数量"""
        with self._lock:
            now = datetime.now()
            count = 0
            expired_keys = []
            for k, t in self._inflight.items():
                if (now - t).total_seconds() > 5:
                    expired_keys.append(k)
                else:
                    count += 1
            for k in expired_keys:
                del self._inflight[k]
            return count
