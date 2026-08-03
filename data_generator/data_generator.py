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
    "KAFKA_BOOTSTRAP_SERVERS": "",  # 留空激活自适应本地模拟模式；上云时填写 "localhost:9092"
    "ENABLE_SPIKE_SIMULATION": True  # 是否开启突发流量模拟
}

TEXT_PAYLOAD_POOL = [
    "I need a conservative product with stable annual yield.",
    "Looking for high growth tech stocks with aggressive strategy.",
    "Is there any balanced portfolio suitable for mid-term investment?",
    "Want to know more about sustainable energy green bonds.",
    "Looking for short-term liquidity options with zero lock-in period."
]

# 全局运行状态标识
running = True


def shutdown_handler(signum, frame):
    global running
    print("\n🛑 接收到终止信号，正在安全关闭数据生成器组件...")
    running = False


# 注册信号监听（支持 Ctrl+C 优雅停机）
signal.signal(signal.SIGINT, shutdown_handler)
signal.signal(signal.SIGTERM, shutdown_handler)


# =====================================================================
# 2. 抽离出的核心运行函数 (核心业务逻辑封装)
# =====================================================================
def run_generator(hz: int = 10, bootstrap_servers: str = ""):
    """
    供外部模块调用或内部直接运行的入口函数
    """
    global running

    # 实例化解耦后的通用物理连接器
    pipeline = DataPipelineConnector(bootstrap_servers=bootstrap_servers)
    print(f"🚀 数据生成器组件已成功挂载数据总线，开始生成事件流...")

    start_time = time.time()
    last_spike_time = start_time
    is_spiking = False
    total_generated = 0

    while running:
        current_time = time.time()

        # --- 动态频率调节：突发流量模拟 (Data Spike) ---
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

        # --- 生成单条符合 Schema 的核心数据 ---
        event = {
            "event_id": str(uuid.uuid4()),
            "user_id": f"user_{random.randint(0, CONFIG['TOTAL_USER_POOL'] - 1)}",
            "product_id": f"prod_{random.randint(0, CONFIG['TOTAL_PRODUCT_POOL'] - 1)}",
            "action_type": "click" if random.random() < 0.3 else "view",
            "text_payload": random.choice(TEXT_PAYLOAD_POOL),
            "timestamp": round(time.time(), 3)
        }

        # 核心改动：调用高复用组件接口发送，由底层 Connector 自动决策发送至 Kafka 或 本地模拟队列
        pipeline.send_event(key=event["user_id"], event_dict=event)

        total_generated += 1
        if total_generated % 50 == 0:
            sys.stdout.write(f"\r📊 [Producer] 已成功向总线输送 {total_generated} 条行为事件...")
            sys.stdout.flush()

        time.sleep(sleep_interval)

    # 优雅关闭阶段
    pipeline.flush()
    print(f"✨ 生成器管道安全退出。本次累计向总线输送数据: {total_generated} 条。")


# =====================================================================
# 3. 内部直接运行入口 (当你直接执行此脚本时触发)
# =====================================================================
if __name__ == "__main__":
    # 直接在主入口中调用定义好的核心函数
    run_generator(
        hz=CONFIG["GENERATION_FREQUENCY_HZ"],
        bootstrap_servers=CONFIG["KAFKA_BOOTSTRAP_SERVERS"]
    )