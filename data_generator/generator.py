import sys
import time
import uuid
import random
import signal
from stream_engine.connector import DataPipelineConnector

# =====================================================================
# 1. 核心控制参数配置 (Configuration Parameters)
# =====================================================================
CONFIG = {
    "GENERATION_FREQUENCY_HZ": 10,  # 每秒生成的事件条数
    "TOTAL_USER_POOL": 1000,  # 独立用户总数
    "TOTAL_PRODUCT_POOL": 200,  # 独立商品总数

    # --- 工业级多模配置项 ---
    "MODE": "local_kafka",  # 'local_print' / 'local_kafka' / 'prod_kafka'
    "LOCAL_KAFKA_SERVERS": "localhost:9092",

    # 🚀 参数化目标 Topic 配置
    "TARGET_TOPIC": "ai-behavior-logs",  # 你想要生产去往的物理通道名称

    "ENABLE_SPIKE_SIMULATION": False  # 是否开启突发流量模拟
}

TEXT_PAYLOAD_POOL = [
    "I need a conservative product with stable annual yield.",
    "Looking for high growth tech stocks with aggressive strategy.",
    "Is there any balanced portfolio suitable for mid-term investment?",
    "Want to know more about sustainable energy green bonds.",
    "Looking for short-term liquidity options with zero lock-in period."
]

running = True


def shutdown_handler(signum, frame):
    global running
    print("\n🛑 接收到终止信号，正在安全关闭数据生成器组件...")
    running = False


signal.signal(signal.SIGINT, shutdown_handler)
signal.signal(signal.SIGTERM, shutdown_handler)


# =====================================================================
# 2. 核心运行函数 (参数化 Topic 嫁接适配)
# =====================================================================
def run_generator(hz: int = 10, mode: str = "local_print", topic: str = None, custom_config: dict = None):
    """
    供外部模块调用或内部直接运行的入口函数
    :param topic: 显式指定生产的目的地 Topic
    """
    global running

    # 实例化连接器
    pipeline = DataPipelineConnector(mode=mode, custom_config=custom_config)
    print(f"🚀 [Producer] 启动！当前模式: [{mode.upper()}] | 目标通道: [{topic or pipeline.default_topic}]")

    start_time = time.time()
    last_spike_time = start_time
    is_spiking = False
    total_generated = 0

    while running:
        current_time = time.time()

        # --- 动态频率调节：突发流量模拟 ---
        current_hz = hz
        if CONFIG["ENABLE_SPIKE_SIMULATION"]:
            if not is_spiking and (current_time - last_spike_time >= 60):
                is_spiking = True
                last_spike_time = current_time
                print("\n🔥 [流量突增] 触发异常波动模拟！当前生成速度提升 5 倍！")

            if is_spiking:
                if current_time - last_spike_time <= 5:
                    current_hz = hz * 5
                else:
                    is_spiking = False
                    last_spike_time = current_time
                    print("\n🍃 [流量恢复] 突发流量结束，恢复常规生成速度。")

        sleep_interval = 1.0 / current_hz

        # 生成符合 Schema 的行为数据
        event = {
            "event_id": str(uuid.uuid4()),
            "user_id": f"user_{random.randint(0, CONFIG['TOTAL_USER_POOL'] - 1)}",
            "product_id": f"prod_{random.randint(0, CONFIG['TOTAL_PRODUCT_POOL'] - 1)}",
            "action_type": "click" if random.random() < 0.3 else "view",
            "text_payload": random.choice(TEXT_PAYLOAD_POOL),
            "timestamp": round(time.time(), 3)
        }

        # 🚀 核心改动点：调用 send_event 时，将 topic 变量作为参数传入！
        # 这样无论连接器内部怎么变，上游都可以通过调整该参数把数据打入不同的 Topic 队列
        pipeline.send_event(key=event["user_id"], event_dict=event, topic=topic)

        total_generated += 1
        if total_generated % 50 == 0:
            sys.stdout.write(
                f"\r📊 [Producer] 已向通道 [{topic or pipeline.default_topic}] 成功投递 {total_generated} 条行为事件...")
            sys.stdout.flush()

        time.sleep(sleep_interval)

    # 优雅停机，强行清空本地内存发送缓冲区
    pipeline.flush()
    print(f"✨ 生成器管道安全退出。本次累计输送数据: {total_generated} 条。")


# =====================================================================
# 3. 内部直接运行入口
# =====================================================================
if __name__ == "__main__":
    # 构建适配器基础配置
    connector_config = {
        "bootstrap_servers": CONFIG["LOCAL_KAFKA_SERVERS"]
    }

    # 启动生成主循环
    run_generator(
        hz=CONFIG["GENERATION_FREQUENCY_HZ"],
        mode=CONFIG["MODE"],
        topic=CONFIG["TARGET_TOPIC"],  # 🚀 动态传入目标 Topic 变量
        custom_config=connector_config
    )