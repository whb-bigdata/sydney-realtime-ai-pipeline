import time
import json
import ray
import polars as pl
from typing import Dict, List, Any
from stream_engine.connector import DataPipelineConnector


# =====================================================================
# 1. 模拟下游存储写出层 (Downstream Persistence Adapters)
# =====================================================================
class DownstreamStorageSink:
    """
    下游存储汇聚点 (Sink Adapter)
    负责将 Ray 计算完成的特征秒级刷入 Redis Key-Value 与 Vector DB 索引中
    """

    @staticmethod
    def write_to_redis(user_id: str, feature_payload: Dict[str, Any]):
        """ 模拟刷入 Redis (Sub-5ms Key-Value 查找) """
        redis_key = f"user:feature:{user_id}"
        # 实际生产中使用 redis-py: redis_cli.set(redis_key, json.dumps(feature_payload), ex=86400)
        print(
            f"  💾 [Redis Sink] Key: {redis_key} | 1m_Click: {feature_payload['metrics']['1min_window']['click_count']} | 5m_Click: {feature_payload['metrics']['5min_window']['click_count']}")

    @staticmethod
    def write_to_vector_db(user_id: str, text_sequence: List[str], intensity: str):
        """ 模拟生成向量并刷入 Vector DB (For LLM RAG Context) """
        merged_text = " ".join(text_sequence)
        # 实际生产中调用 Embedding 模型并写入 Qdrant / Pinecone
        print(f"  🧠 [Vector Sink] ID: {user_id} | Intensity: {intensity} | Merged Text Prefix: '{merged_text[:45]}...'")


# =====================================================================
# 2. Ray Actor: 全局有状态 User Feature Store
# =====================================================================
@ray.remote
class UserFeatureStoreActor:
    """
    基于 Ray Actor 维护的全局内存有状态特征存储 (Stateful Feature Store)
    结合 Polars 列式计算框架，实现低延迟微批特征聚合
    """

    def __init__(self):
        # 内存中维系的用户状态字典 { user_id: [event_1, event_2, ...] }
        self.user_events_state: Dict[str, List[Dict[str, Any]]] = {}
        # 滚动清理阈值：最多保留最近 10 分钟内的数据，防止内存无限膨胀
        self.max_retention_seconds = 600

    def process_micro_batch(self, raw_json_list: List[str]) -> List[str]:
        """
        处理单次长轮询拉取的 Kafka 微批数据
        :param raw_json_list: 干净的 JSON 字符串列表
        :return: 本批次成功更新特征的 user_id 列表
        """
        if not raw_json_list:
            return []

        # 1. 利用 Polars Zero-Copy 极速加载并解析微批数据
        parsed_events = [json.loads(msg) for msg in raw_json_list]
        df_batch = pl.DataFrame(parsed_events)

        current_now = time.time()
        updated_users = []

        # 2. 按用户分组更新 Actor 内存状态表
        for row in df_batch.iter_rows(named=True):
            user_id = row["user_id"]
            if user_id not in self.user_events_state:
                self.user_events_state[user_id] = []

            self.user_events_state[user_id].append({
                "action_type": row["action_type"],
                "text_payload": row["text_payload"],
                "timestamp": row["timestamp"]
            })
            if user_id not in updated_users:
                updated_users.append(user_id)

        # 3. 对本批次受影响的用户，使用 Polars 执行滑动窗口特征计算并下发存储
        for u_id in updated_users:
            user_history = self.user_events_state[u_id]

            # 淘汰过期状态 (State Cleanup)
            valid_history = [e for e in user_history if (current_now - e["timestamp"]) <= self.max_retention_seconds]
            self.user_events_state[u_id] = valid_history

            if not valid_history:
                continue

            # 转为 Polars DataFrame 进行高性能窗口聚合计算
            df_user = pl.DataFrame(valid_history)

            # 算子 1: 1分钟 / 5分钟 滑动窗口频次聚合
            t_1m_ago = current_now - 60
            t_5m_ago = current_now - 300

            clicks_1m = df_user.filter((pl.col("timestamp") >= t_1m_ago) & (pl.col("action_type") == "click")).height
            views_1m = df_user.filter((pl.col("timestamp") >= t_1m_ago) & (pl.col("action_type") == "view")).height

            clicks_5m = df_user.filter((pl.col("timestamp") >= t_5m_ago) & (pl.col("action_type") == "click")).height
            views_5m = df_user.filter((pl.col("timestamp") >= t_5m_ago) & (pl.col("action_type") == "view")).height

            # 算子 2: 提取最近 5 次行为文本序列
            recent_texts = df_user.tail(5)["text_payload"].to_list()

            # 动态判断意图强度
            intensity = "HIGH_INTENT" if (clicks_1m + views_1m) > 5 else "NORMAL"

            # 4. 构建标准化输出结果集 (Feature Payload)
            feature_result = {
                "user_id": u_id,
                "metrics": {
                    "1min_window": {
                        "click_count": clicks_1m,
                        "view_count": views_1m,
                        "click_to_view_ratio": round(clicks_1m / max(views_1m, 1), 2)
                    },
                    "5min_window": {
                        "click_count": clicks_5m,
                        "view_count": views_5m,
                        "click_to_view_ratio": round(clicks_5m / max(views_5m, 1), 2)
                    }
                },
                "intent_signal": intensity,
                "recent_text_history": recent_texts,
                "last_event_timestamp": current_now
            }

            # 5. 秒级刷入下游存储
            DownstreamStorageSink.write_to_redis(u_id, feature_result)
            DownstreamStorageSink.write_to_vector_db(u_id, recent_texts, intensity)

        return updated_users


# =====================================================================
# 3. 实时流计算引擎主控制循环 (Engine Driver Loop)
# =====================================================================
def start_feature_engine(mode: str = "local_kafka", topic: str = "ai-behavior-logs"):
    """
    流计算引擎长轮询调度器 (Driver Loop)
    通过连接器抓取批次 -> 提交给 Ray Actor 算子 -> 成功后显式手动 Ack
    """
    print(f"🚀 [Stream Feature Engine] 正在启动计算引擎... 模式: [{mode.upper()}] | 消费通道: [{topic}]")

    # 初始化 Ray 环境 (若未启动自动启动单机 local cluster)
    if not ray.is_initialized():
        ray.init(ignore_reinit_error=True)

    # 实例化 Actor
    feature_actor = UserFeatureStoreActor.remote()

    # 初始化自适应参数化连接器
    engine_config = {
        "bootstrap_servers": "localhost:9092",
        "group_id": "sydney-stream-feature-engine-group",
        "auto_offset_reset": "latest"
    }
    pipeline = DataPipelineConnector(mode=mode, custom_config=engine_config)

    print("📡 [Engine Ready] 正在轮询捕获 Kafka 微批数据，开始执行 Polars 有状态特征加工...")
    print("=" * 80)

    total_processed_batches = 0

    try:
        while True:
            # Step 1: 从 Kafka 物理通道拉取微批 (Micro-batch: 空间上限 20 条，时间上限 0.2 秒)
            raw_batch = pipeline.fetch_batch(topic=topic, max_batch_size=20, timeout_seconds=0.2)

            if raw_batch:
                total_processed_batches += 1
                print(
                    f"\n⚡ [Batch #{total_processed_batches}] 捕获 {len(raw_batch)} 条事件，提交至 Ray + Polars 算子计算...")

                # Step 2: 交付 Ray Actor 进行有状态滑动窗口计算并刷入 Sink
                # 使用 ray.get 阻塞等待当前微批计算完成，确保计算落库无误
                updated_user_ids = ray.get(feature_actor.process_micro_batch.remote(raw_batch))

                # Step 3: 🔒 严谨位点控制：计算与持久化成功后，触发显式手动 Ack 提交 Offset
                pipeline.commit_offsets()
                print(
                    f"  🔄 [Manual Commit Success] 成功处理 {len(updated_user_ids)} 位用户特征，Kafka Offset 位点已安全提交。")

            time.sleep(0.01)

    except KeyboardInterrupt:
        print("\n🛑 实时特征计算引擎已优雅下线。")
        ray.shutdown()


# =====================================================================
# 4. 独立运行入口
# =====================================================================
if __name__ == "__main__":
    # 默认启动本地 Mac 物理 Kafka 模式下的引擎计算
    start_feature_engine(mode="local_kafka", topic="ai-behavior-logs")