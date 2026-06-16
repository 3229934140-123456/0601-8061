"""
多级缓存系统演示

演示内容：
1. 基础多级读写
2. L1/L2 缓存命中
3. 热点 key 自动升级到 L1
4. 缓存失效广播（节点间 L1 同步）
5. 单飞防击穿
6. 空值防穿透
7. TTL 抖动防雪崩
"""
import sys
import os
import time
import threading
from datetime import timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from multicache import (
    Config,
    L1Cache,
    L2Cache,
    MemoryPubSub,
    CacheManager,
    AvalancheProtector,
)


class MockDB:
    """模拟数据库"""

    def __init__(self):
        self.data = {}
        self.lock = threading.Lock()
        self.load_count = {}

    def get(self, key):
        with self.lock:
            self.load_count[key] = self.load_count.get(key, 0) + 1
        time.sleep(0.05)  # 模拟数据库查询耗时
        return self.data.get(key)

    def set(self, key, value):
        time.sleep(0.02)  # 模拟数据库写入耗时
        with self.lock:
            self.data[key] = value

    def get_load_count(self, key):
        with self.lock:
            return self.load_count.get(key, 0)


def test_basic_read_write():
    """1. 基础多级读写测试"""
    print("=" * 60)
    print("【1. 基础多级读写测试】")
    print("=" * 60)

    db = MockDB()
    db.data["user:1"] = "Alice"
    db.data["user:2"] = "Bob"

    pubsub = MemoryPubSub()

    config = Config(
        node_id="node-test",
        hotspot_threshold=5,
        hotspot_window=timedelta(seconds=5),
    )

    l1 = L1Cache(max_size=100, default_ttl=timedelta(minutes=5))
    l2 = L2Cache(default_ttl=timedelta(minutes=30))

    cache = CacheManager(config, l1, l2, pubsub)
    cache.set_load_func(db.get)
    cache.start()

    print(f"\nL1 size: {cache.get_l1_size()}, L2 size: {cache.get_l2_size()}")

    print("\n第一次读取 user:1（应该回源）:")
    val = cache.get("user:1")
    print(f"  value={val.value}, from={val.from_layer}")
    print(f"  L1 size: {cache.get_l1_size()}, L2 size: {cache.get_l2_size()}")

    print("\n第二次读取 user:1（应该从 L2 命中）:")
    val = cache.get("user:1")
    print(f"  value={val.value}, from={val.from_layer}")

    print("\n连续读取 6 次后（应该成为热点，升级到 L1）:")
    for i in range(5):
        cache.get("user:1")
    val = cache.get("user:1")
    print(f"  value={val.value}, from={val.from_layer}")
    print(f"  is hotspot: {cache.is_hotspot('user:1')}")
    print(f"  hot keys: {cache.get_hot_keys()}")

    stats = cache.get_stats()
    print(f"\n统计:")
    print(f"  L1 hits: {stats.l1_hits}, L1 misses: {stats.l1_misses}")
    print(f"  L2 hits: {stats.l2_hits}, L2 misses: {stats.l2_misses}")
    print(f"  Source hits: {stats.source_hits}")

    cache.stop()
    print()


def test_invalidation_broadcast():
    """2. 失效广播测试 - 多节点场景"""
    print("=" * 60)
    print("【2. 缓存失效广播测试】")
    print("=" * 60)

    db = MockDB()
    db.data["product:100"] = {"name": "iPhone", "price": 9999}

    pubsub = MemoryPubSub()

    # 创建两个节点
    l2 = L2Cache(default_ttl=timedelta(minutes=30))

    config1 = Config(node_id="node-001", hotspot_threshold=3, hotspot_window=timedelta(seconds=5))
    l1_1 = L1Cache(max_size=100, default_ttl=timedelta(minutes=5))
    node1 = CacheManager(config1, l1_1, l2, pubsub)
    node1.set_load_func(db.get)
    node1.start()

    config2 = Config(node_id="node-002", hotspot_threshold=3, hotspot_window=timedelta(seconds=5))
    l1_2 = L1Cache(max_size=100, default_ttl=timedelta(minutes=5))
    node2 = CacheManager(config2, l1_2, l2, pubsub)
    node2.set_load_func(db.get)
    node2.start()

    time.sleep(0.1)  # 等待订阅就绪

    print("\n--- Step 1: 两个节点都读取 product:100，各自 L1 都有缓存 ---")
    for i in range(4):
        node1.get("product:100")
        node2.get("product:100")

    print(f"node-001 L1 size: {node1.get_l1_size()}")
    print(f"node-002 L1 size: {node2.get_l2_size()}")

    val1 = node1.get("product:100")
    val2 = node2.get("product:100")
    print(f"node-001 read from: {val1.from_layer}, value: {val1.value}")
    print(f"node-002 read from: {val2.from_layer}, value: {val2.value}")

    print("\n--- Step 2: node-001 更新数据并广播失效 ---")

    def update_product():
        db.set("product:100", {"name": "iPhone 16", "price": 10999})
        print(f"  [DB Updated] product:100 updated to iPhone 16")

    node1.update_and_invalidate("product:100", update_product)

    time.sleep(0.2)  # 等待广播传播

    print("\n--- Step 3: node-002 再次读取（应该已经失效，从 L2 读取） ---")
    print(f"node-002 L1 size after invalidation: {node2.get_l1_size()}")

    val2 = node2.get("product:100")
    print(f"node-002 read after invalidation:")
    print(f"  from: {val2.from_layer}")
    print(f"  value: {val2.value}")

    print("\n--- Step 4: 再读一次，确认 L2 命中 ---")
    val2 = node2.get("product:100")
    print(f"node-002 second read: from={val2.from_layer}")

    print("\n说明：")
    print("  - node-001 更新后，通过 Pub/Sub 广播了失效消息")
    print("  - node-002 收到消息后删除了本地 L1 缓存")
    print("  - 下一次读取时从 L2 获取新数据（L2 已被更新）")
    print("  - 这就是多节点 L1 缓存一致性的实现方式")

    node1.stop()
    node2.stop()
    print()


def test_singleflight_breakdown():
    """3. 单飞防击穿测试"""
    print("=" * 60)
    print("【3. 单飞(SingleFlight)防击穿测试】")
    print("=" * 60)

    db = MockDB()
    db.data["hot:key"] = "hot_data_value"

    pubsub = MemoryPubSub()

    config = Config(
        node_id="node-breakdown",
        breakdown_single=True,
        hotspot_threshold=99999,  # 禁用热点升级
    )

    l1 = L1Cache(max_size=100, default_ttl=timedelta(minutes=5))
    l2 = L2Cache(default_ttl=timedelta(minutes=30))

    cache = CacheManager(config, l1, l2, pubsub)
    cache.set_load_func(db.get)
    cache.start()

    print("\n场景：热点 key 缓存失效，10 个并发请求同时到达")
    print("预期：只有 1 个请求真正回源，其他 9 个共享结果")

    # 确保 L1 和 L2 都没有
    cache.delete("hot:key")
    time.sleep(0.05)

    results = []
    threads = []
    concurrency = 10

    def read_worker(idx):
        try:
            val = cache.get("hot:key")
            results.append((idx, val.value, val.from_layer))
        except Exception as e:
            results.append((idx, None, f"error: {e}"))

    print(f"\n启动 {concurrency} 个并发请求...")
    for i in range(concurrency):
        t = threading.Thread(target=read_worker, args=(i,))
        threads.append(t)

    for t in threads:
        t.start()

    for t in threads:
        t.join()

    db_count = db.get_load_count("hot:key")
    print(f"\n结果：")
    print(f"  实际回源次数: {db_count}")
    print(f"  并发请求数: {concurrency}")
    print(f"  击穿防护有效: {db_count <= 2}")

    print(f"\n各请求结果:")
    for idx, val, src in sorted(results):
        print(f"  线程 {idx:2d}: value={val}, from={src}")

    print("\n说明：")
    print("  - SingleFlight 让同一个 key 的并发回源只有一个真正执行")
    print("  - 其他请求等待第一个请求的结果，共享同一份数据")
    print("  - 这样可以将 N 次回源降低到 1 次，有效防止缓存击穿")

    cache.stop()
    print()


def test_penetration_protection():
    """4. 穿透防护测试"""
    print("=" * 60)
    print("【4. 缓存穿透防护测试（空值缓存）】")
    print("=" * 60)

    db = MockDB()

    pubsub = MemoryPubSub()

    config = Config(
        node_id="node-penetration",
        penetration_guard=True,
        penetration_nil_ttl=timedelta(seconds=30),
    )

    l1 = L1Cache(max_size=100, default_ttl=timedelta(minutes=5))
    l2 = L2Cache(default_ttl=timedelta(minutes=30))

    cache = CacheManager(config, l1, l2, pubsub)
    cache.set_load_func(db.get)
    cache.start()

    key = "nonexistent:key:12345"
    print(f"\n查询不存在的 key: {key}")
    print(f"数据库中是否存在: {key in db.data}")

    print("\n第一次查询（应该穿透到数据库）:")
    val = cache.get(key)
    print(f"  value={val.value}, from={val.from_layer}")
    print(f"  DB load count: {db.get_load_count(key)}")

    print("\n第二次查询（应该命中空值缓存）:")
    val = cache.get(key)
    print(f"  value={val.value}, from={val.from_layer}")
    print(f"  DB load count: {db.get_load_count(key)}")

    print("\n第三次查询（仍然命中空值缓存）:")
    val = cache.get(key)
    print(f"  value={val.value}, from={val.from_layer}")
    print(f"  DB load count: {db.get_load_count(key)}")

    stats = cache.get_stats()
    print(f"\n统计:")
    print(f"  L2 hits: {stats.l2_hits}")
    print(f"  Source hits: {stats.source_hits}")
    print(f"  穿透防护有效: {db.get_load_count(key) == 1}")

    print("\n说明：")
    print("  - 对于不存在的数据，我们缓存一个空值（NilValue）")
    print("  - 后续查询直接从缓存返回空，不会打到数据库")
    print("  - 空值有较短的 TTL，避免长期占用缓存")
    print("  - 这是防止缓存穿透的常用手段")

    cache.stop()
    print()


def test_avalanche_protection():
    """5. 雪崩防护测试"""
    print("=" * 60)
    print("【5. 缓存雪崩防护测试（TTL 随机抖动）】")
    print("=" * 60)

    base_ttl = timedelta(minutes=30)
    jitter = timedelta(minutes=5)

    protector = AvalancheProtector(True, jitter)

    print(f"\n基础 TTL: {base_ttl}")
    print(f"抖动范围: ±{jitter}")
    print("\n随机 TTL 示例:")

    for i in range(10):
        ttl = protector.add_jitter(base_ttl)
        diff = (ttl - base_ttl).total_seconds()
        print(f"  第 {i+1:2d} 个: {ttl} (偏移 {diff:+.1f} 秒)")

    print("\n说明：")
    print("  - 如果大量 key 的 TTL 相同，会同时过期")
    print("  - 瞬间所有请求都回源到数据库，可能导致雪崩")
    print("  - 给每个 key 的 TTL 添加随机抖动")
    print("  - 将同时过期打散到一个时间段内")
    print("  - 平滑回源流量，避免流量尖刺")
    print()


def test_design_explanation():
    """6. 设计说明"""
    print("=" * 60)
    print("【6. 系统设计详细说明】")
    print("=" * 60)

    print()
    print("【6.1 多级缓存读写流程】")
    print("-" * 40)
    print("读路径:")
    print("  L1 本地缓存 → L2 分布式缓存 → 回源数据库")
    print()
    print("  - L1：每个节点的本地内存缓存，速度最快（纳秒级）")
    print("  - L2：共享的分布式缓存（如 Redis），速度次之（毫秒级）")
    print("  - 源：数据库，速度最慢（毫秒到秒级）")
    print()
    print("写路径 (Cache-Aside 模式):")
    print("  更新数据库 → 删除缓存 → 广播失效消息")
    print()

    print("【6.2 L1 失效广播机制】")
    print("-" * 40)
    print("问题：每个节点都有本地 L1 缓存，一个节点更新数据后，")
    print("      其他节点的 L1 可能还是旧数据，如何保持一致？")
    print()
    print("方案：基于发布/订阅模式广播失效消息")
    print()
    print("  1. 节点 A 更新数据后，删除自己的 L1 和 L2")
    print("  2. 节点 A 通过 Pub/Sub 广播一条 key 失效消息")
    print("  3. 其他节点收到消息后，删除自己本地的 L1 缓存")
    print("  4. 下次读取时从 L2 获取最新数据")
    print()
    print("实现要点：")
    print("  - 使用 Redis Pub/Sub 或消息队列作为广播通道")
    print("  - 消息包含：key、版本号、节点ID、失效原因")
    print("  - 节点收到消息后立即删除本地 L1")
    print("  - L2 作为共享层，保证数据的最终一致性")
    print()

    print("【6.3 失效延迟窗口的一致性评估】")
    print("-" * 40)
    print("问题：广播消息有网络延迟，在延迟窗口内，")
    print("      其他节点可能从 L1 读到旧数据，这个不一致如何评估？")
    print()
    print("评估结论：")
    print()
    print("  1. 延迟窗口通常很小")
    print("     - 局域网：通常 < 1ms")
    print("     - 同机房：通常 < 5ms")
    print("     - 跨机房：通常 < 100ms")
    print("     - 绝大多数业务场景下可以忽略")
    print()
    print("  2. 不一致只发生在 L1")
    print("     - L2 是共享的，始终一致")
    print("     - 如果业务需要更强一致性，可以直接走 L2")
    print("     - 或者读之前检查失效标记")
    print()
    print("  3. 业务可接受性")
    print("     - 大多数互联网业务可以接受短暂的不一致")
    print("     - 例如：商品详情、用户信息、文章内容等")
    print("     - 强一致性场景（如库存）不建议用本地缓存")
    print()
    print("  4. 缓解方案")
    print("     - 版本号校验：读 L1 后和 L2 版本号对比")
    print("     - 延迟双删：更新后过一会再删一次 L1")
    print("     - 本地写回标记：写过的 key 短时间内强制走 L2")
    print("     - 短 TTL：L1 设置较短的 TTL，自动收敛")
    print()

    print("【6.4 热点 Key 识别与本地缓存】")
    print("-" * 40)
    print("问题：如何识别热点数据，将其缓存到 L1 减少 L2 访问？")
    print()
    print("方案：滑动窗口统计访问频率")
    print()
    print("  1. 为每个 key 维护一个访问计数器和时间窗口")
    print("  2. 每次访问时，检查是否在窗口内，累加计数")
    print("  3. 超过阈值则判定为热点 key")
    print("  4. 热点 key 自动升级到 L1 缓存")
    print()
    print("设计要点：")
    print("  - 时间窗口：例如 10 秒内访问超过 100 次")
    print("  - L1 TTL 较短：例如 30 秒，避免长期占用")
    print("  - LRU 淘汰：L1 容量满了按 LRU 淘汰")
    print("  - 效果：大幅减少 L2 访问压力，提升读取速度")
    print()

    print("【6.5 缓存击穿防护（SingleFlight 单飞）】")
    print("-" * 40)
    print("问题：热点 key 缓存失效的瞬间，大量并发请求同时到达，")
    print("      全部穿透到数据库，造成压力激增。")
    print()
    print("方案：单飞模式（SingleFlight）")
    print()
    print("  1. 同一个 key 的多个并发请求，只有第一个真正回源")
    print("  2. 其他请求阻塞等待第一个请求的结果")
    print("  3. 第一个请求完成后，所有等待的请求共享结果")
    print()
    print("效果：")
    print("  - 回源次数从 N 次降到 1 次")
    print("  - 有效防止热点 key 失效时的缓存击穿")
    print()

    print("【6.6 缓存穿透防护】")
    print("-" * 40)
    print("问题：查询不存在的数据，每次都穿透到数据库。")
    print("      可能是恶意攻击，也可能是业务异常。")
    print()
    print("方案一：缓存空值")
    print("  - 不存在的数据也缓存一个空值（NilValue）")
    print("  - 空值设置较短的 TTL（如 60 秒）")
    print("  - 优点：简单易实现")
    print("  - 缺点：占用缓存空间，空值有更新延迟")
    print()
    print("方案二：布隆过滤器")
    print("  - 将所有存在的 key 预载入布隆过滤器")
    print("  - 查询时先过布隆过滤器，不存在直接返回")
    print("  - 优点：空间效率极高，适合大数据量")
    print("  - 缺点：有一定误判率，新增数据需要更新过滤器")
    print()
    print("我们的实现默认使用方案一（缓存空值）")
    print()

    print("【6.7 缓存雪崩防护】")
    print("-" * 40)
    print("问题：大量 key 在同一时间点过期，瞬间所有请求都回源，")
    print("      数据库压力骤增，可能引发雪崩。")
    print()
    print("方案：TTL 随机抖动")
    print("  - 给每个 key 的 TTL 添加一个随机抖动值")
    print("  - 例如基础 TTL 30 分钟，抖动 ±5 分钟")
    print("  - 将同时过期打散到一个时间段内")
    print("  - 平滑回源流量，避免流量尖刺")
    print()
    print("其他辅助方案：")
    print("  - 多级缓存：L1/L2 过期时间错开")
    print("  - 缓存预热：系统启动时提前加载热点数据")
    print("  - 限流降级：回源并发数限制，保护数据库")
    print()

    print("【6.8 双写一致性策略】")
    print("-" * 40)
    print("问题：缓存和数据库如何保持数据一致？")
    print("      先更新数据库还是先删缓存？")
    print()
    print("我们的策略：先删缓存 → 写数据库 → 广播失效")
    print("          （Delete-before-Write + Cache-Aside）")
    print()
    print("为什么选择先删缓存？")
    print()
    print("方案 A：先写数据库，再删缓存（Delete-after-Write）")
    print("  ✅ 优点：")
    print("    - 逻辑符合直觉")
    print("    - 并发场景下不一致概率较低")
    print()
    print("  ❌ 缺点：")
    print("    - 如果删缓存失败，缓存就是旧数据")
    print("    - 不一致会一直持续到缓存过期")
    print("    - 需要重试机制，复杂度高")
    print()
    print("方案 B：先删缓存，再写数据库（Delete-before-Write）")
    print("  ✅ 优点：")
    print("    - 即使写库失败，也不会有脏数据留在缓存")
    print("    - 下次读取自然会回源获取最新数据")
    print("    - 失败时的状态更安全")
    print()
    print("  ❌ 缺点：")
    print("    - 并发场景下可能有短暂不一致")
    print("    - 线程1删了缓存，还没写库")
    print("    - 线程2并发读，把旧数据读入缓存")
    print("    - 但这种情况概率很低，且持续时间短")
    print()
    print("为什么我们选择方案 B（先删缓存）：")
    print()
    print("  1. 失败安全性：写库失败时，缓存不会有脏数据")
    print("  2. 最终一致性：即使有并发问题，也会很快收敛")
    print("  3. 配合延迟双删：写完库 sleep 一下再删一次，进一步降低不一致概率")
    print("  4. 业界实践：很多大型互联网公司都采用此策略")
    print()
    print("进阶方案（生产环境建议）：")
    print()
    print("  1. 延迟双删：")
    print("     - 删缓存 → 写数据库 → sleep → 再删缓存")
    print("     - 解决并发读写导致的旧数据入缓存问题")
    print()
    print("  2. 消息队列重试：")
    print("     - 删除操作发消息到 MQ")
    print("     - 消费者重试删除，保证最终成功")
    print()
    print("  3. 订阅数据库 Binlog：")
    print("     - 用 Canal / Debezium 监听 MySQL binlog")
    print("     - 数据变更时异步淘汰缓存")
    print("     - 最可靠的方案，但复杂度最高")
    print()
    print("  4. 读写分离 + 主从延迟问题：")
    print("     - 如果读走从库，写后主从有延迟")
    print("     - 建议缓存过期时间覆盖主从延迟")
    print("     - 或者写后短时间内强制读主库")
    print()


def main():
    print()
    print("╔" + "=" * 58 + "╗")
    print("║          多级缓存系统完整实现演示                      ║")
    print("║  Multi-Level Cache System with Invalidation Broadcast ║")
    print("╚" + "=" * 58 + "╝")
    print()

    test_basic_read_write()
    time.sleep(0.3)

    test_invalidation_broadcast()
    time.sleep(0.3)

    test_singleflight_breakdown()
    time.sleep(0.3)

    test_penetration_protection()
    time.sleep(0.3)

    test_avalanche_protection()
    time.sleep(0.3)

    test_design_explanation()

    print("=" * 60)
    print("演示结束！")
    print("=" * 60)


if __name__ == "__main__":
    main()
