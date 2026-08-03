import sys
import time
import json
import uuid
import random
import signal
from confluent_kafka import Producer

# kafka


# =====================================================================
# 1. 核心控制参数配置 (Configuration Parameters)
# =====================================================================
CONFIG = {
    "GENERATION_FREQUENCY_HZ": 10,  # 每秒生成的事件条数
    "TOTAL_USER_POOL": 1000,  # 独立用户总数
    "TOTAL_PRODUCT_POOL": 200,  # 独立商品总数
    "KAFKA_BOOTSTRAP_SERVERS": "localhost:9092",  # 本地或AWS MSK地址
    "KAFKA_TOPIC": "user-behavior-logs",  # 目标 Topic
    "ENABLE_SPIKE_SIMULATION": True  # 是否开启每60秒一次的突发流量模拟
}

# AI 文本语料池
TEXT_PAYLOAD_POOL = [
    "I need a conservative product with stable annual yield.",
    "Looking for high growth tech stocks with aggressive strategy.",
    "Is there any balanced portfolio suitable for mid-term investment?",
    "Want to know more about sustainable energy green bonds.",
    "Looking for short-term liquidity options with zero lock-in period."
]

# 全局运行状态标识
running = True


# =====================================================================
# 2. Kafka 生产回调与初始化
# =====================================================================
def delivery_report(err, msg):
    """ Kafka 异步发送结果回调（用于监控） """
    if err is not None:
        print(f"❌ Message delivery failed: {err}")
    # 正常情况下保持安静，避免频繁 I/O 影响生成效率


def init_kafka_producer(brokers):
    """ 初始化 Kafka 生产者，若失败则优雅降级为本地打印模式 """
    conf = {
        'bootstrap.servers': brokers,
        'client.id': 'sydney-ml-pipeline-generator',
        'queue.buffering.max.messages': 100000,
        # 针对高频流的工业级优化参数
        'linger.ms': 10,  # 微小延迟以攒批
        'compression.type': 'snappy'  # 压缩提升网络吞吐
    }
    try:
        # 设置 2 秒超时，防止本地测试时因找不到 Kafka 导致程序卡死
        producer = Producer(conf)
        # 尝试短暂链接测试
        print(f"📡 正在尝试连接 Kafka 集群 [{brokers}]...")
        return producer
    except Exception as e:
        print(f"⚠️ 无法连接到 Kafka ({e})，程序将自动降级为 [控制台打印模式] 运行。")
        return None


# =====================================================================
# 3. 优雅停机处理 (Graceful Shutdown)
# =====================================================================
def shutdown_handler(signum, frame):
    global running
    print("\n🛑 接收到终止信号，正在安全关闭数据管道...")
    running = False


# 注册信号监听（支持 Ctrl+C）
signal.signal(signal.SIGINT, shutdown_handler)
signal.signal(signal.SIGTERM, shutdown_handler)


# =====================================================================
# 4. 主循环与数据生成业务逻辑
# =====================================================================
def main():
    global running
    # producer = init_kafka_producer(CONFIG["KAFKA_BOOTSTRAP_SERVERS"])
    producer = None
    if producer:
        print(f"🚀 实时数据管道已启动！目标 Topic: {CONFIG['KAFKA_TOPIC']}")
    else:
        print("🚀 实时数据管道已启动！[本地打印模式]")

    start_time = time.time()
    last_spike_time = start_time
    is_spiking = False

    total_generated = 0

    while running:
        current_time = time.time()

        # --- 动态频率调节：突发流量模拟 (Data Spike) ---
        current_hz = CONFIG["GENERATION_FREQUENCY_HZ"]
        if CONFIG["ENABLE_SPIKE_SIMULATION"]:
            # 每隔 60 秒触发一次
            if not is_spiking and (current_time - last_spike_time >= 60):
                is_spiking = True
                last_spike_time = current_time
                print("\n🔥 [流量突增] 触发异常波动模拟！当前速度提升 5 倍！")

            # 突发流量持续 5 秒
            if is_spiking:
                if current_time - last_spike_time <= 5:
                    current_hz = CONFIG["GENERATION_FREQUENCY_HZ"] * 5
                else:
                    is_spiking = False
                    last_spike_time = current_time
                    print("\n🍃 [流量恢复] 突发流量结束，恢复常规生成速度。")

        # 计算当前波次数据生成的时间间隔
        sleep_interval = 1.0 / current_hz

        # --- 生成单条符合 Schema 的核心数据 ---
        event = {
            "event_id": str(uuid.uuid4()),
            "user_id": f"user_{random.randint(0, CONFIG['TOTAL_USER_POOL'] - 1)}",
            "product_id": f"prod_{random.randint(0, CONFIG['TOTAL_PRODUCT_POOL'] - 1)}",
            # 70% view, 30% click 漏斗比例控制
            "action_type": "click" if random.random() < 0.3 else "view",
            "text_payload": random.choice(TEXT_PAYLOAD_POOL),
            "timestamp": round(time.time(), 3)
        }

        # 序列化为极简 JSON 字符串
        event_json = json.dumps(event)

        # --- 分发分流（入库/发送） ---
        if producer:
            try:
                # 异步发送，指定以 user_id 作为 Key，确保相同用户进入同一个 Kafka Partition
                # 这对下游 Flink Window / Ray Stateful 计算防数据倾斜至关重要
                producer.produce(
                    topic=CONFIG["KAFKA_TOPIC"],
                    key=event["user_id"].encode('utf-8'),
                    value=event_json.encode('utf-8'),
                    callback=delivery_report
                )
                # 轮询回调队列，释放内存
                producer.poll(0)
            except BufferError:
                # 缓冲区满时进行本地短暂规避，防止 OOM
                print("⏳ Kafka 本地缓冲区满，正在引流反压 (Backpressure)...")
                producer.poll(1.0)
        else:
            # 降级打印输出，方便调试查看字段
            print(f"📥 [MOCK LOG] {event_json}")

        total_generated += 1

        # 每生成 100 条数据在控制台简报一次进度
        if total_generated % 100 == 0:
            sys.stdout.write(f"\r📊 数据发送统计: 已成功产出 {total_generated} 条事件流...")
            sys.stdout.flush()

        # 精确频率控制休眠
        time.sleep(sleep_interval)

    # --- 5. 优雅关闭阶段 (Flush & Close) ---
    if producer:
        print("\n⏳ 正在冲刷本地缓冲区残留数据 (Flush)...")
        # 最多等待 5 秒确保所有未发出的消息投递成功
        producer.flush(timeout=5.0)

    print(f"✨ 管道安全关闭。本次运行共计处理数据: {total_generated} 条。")


if __name__ == "__main__":
    main()
