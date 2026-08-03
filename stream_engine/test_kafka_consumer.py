import sys
import time
import json
import random
from stream_engine.connector import DataPipelineConnector

# 核心控制参数
CONFIG = {
    "MODE": "local_kafka",  # 锁定测试本地 Mac 物理 Kafka 模式
    "BOOTSTRAP_SERVERS": "localhost:9092",  # 本地物理队列地址
    "TARGET_TOPIC": "ai-behavior-logs",  # 精准对齐 generator 生产的目标通道
    "BATCH_SIZE": 10,  # 每次长轮询拉取的最大微批条数
    "TIMEOUT_SECS": 0.2  # 攒批轮询等待超时时间
}

if __name__ == "__main__":
    print(f"🎯 [Consumer Test] 启动本地物理 Kafka 链路联调测试...")

    # 1. 动态构建测试配置：生成随机 group_id 确保每次调试都能即时追平 generator 的数据
    test_config = {
        "bootstrap_servers": CONFIG["BOOTSTRAP_SERVERS"],
        "group_id": f"sydney-test-group-{random.randint(100, 999)}",
        "auto_offset_reset": "earliest"  # 自动回溯积压的历史数据
    }

    # 2. 实例化封装好的工业级连接器
    pipeline = DataPipelineConnector(mode=CONFIG["MODE"], custom_config=test_config)
    print(f"📡 成功挂载物理通道: [{CONFIG['TARGET_TOPIC']}]，正在长轮询捕获数据...")
    print("-" * 80)

    total_consumed = 0

    try:
        while True:
            # 3. 🚀 关键调用：直接通过统一方法捞取指定 Topic 的微批数据
            raw_batch = pipeline.fetch_batch(
                topic=CONFIG["TARGET_TOPIC"],
                max_batch_size=CONFIG["BATCH_SIZE"],
                timeout_seconds=CONFIG["TIMEOUT_SECS"]
            )

            if raw_batch:
                for raw_msg in raw_batch:
                    total_consumed += 1
                    event = json.loads(raw_msg)

                    # 格式化打印从 generator 收到的 Schema 字段
                    print(
                        f"🔔 [Batch Catch] No.{total_consumed} | 用户: {event['user_id']} | 动作: {event['action_type']} | 文本: {event['text_payload'][:30]}...")

                # 4. 🔒 特征或消费链路处理完当前微批后，显式手动 Ack 提交位点
                pipeline.commit_offsets()
                sys.stdout.write("   ↳ 🔄 [Commit] 该批次 Offset 位点异步提交成功。\n")
                sys.stdout.flush()

            # 5. 微休眠控制背压，防止单核 CPU 空转跑满
            time.sleep(0.01)

    except KeyboardInterrupt:
        print("\n🛑 接收到退出信号，测试消费者已安全退出。")