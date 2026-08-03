import os
import json
import queue
import time

from confluent_kafka import Producer, Consumer, KafkaError


class DataPipelineConnector:
    """
    通用参数化数据管道连接器 (Universal Parameterized Data Pipeline Connector)

    支持功能:
    - Topic 参数化切换 (支持生产/消费动态指定不同的数据通道)
    - 调试/生产位点自适应 (通过 custom_config["auto_offset_reset"] 动态控制)
    - 仿真模式多通道隔离 (local_print 模式下通过 dict 隔离不同 topic 的内存总线)
    """

    def __init__(self, mode: str = "local_print", custom_config: dict = None):
        self.mode = mode.lower()
        self.config = custom_config or {}

        # 默认 Topic 配置（兜底用）
        self.default_topic = self.config.get("default_topic", "ai-behavior-logs")
        self.dlq_topic = self.config.get("dlq_topic", "ai-behavior-logs-dlq")

        # 仿真模式多通道映射总线 { topic_name: queue.Queue }
        if not hasattr(DataPipelineConnector, '_mock_buses'):
            DataPipelineConnector._mock_buses = {}

        if self.mode == "local_print":
            print(f"💡 [Connector] 激活本地纯打印仿真模式。默认通道: {self.default_topic}")
            self.producer = None
            self.consumer = None

        elif self.mode in ["local_kafka", "prod_kafka"]:
            is_prod = (self.mode == "prod_kafka")
            default_servers = "localhost:9092" if not is_prod else None
            bootstrap_servers = self.config.get("bootstrap_servers") or os.getenv(
                "KAFKA_PROD_SERVERS") or default_servers

            if not bootstrap_servers:
                raise ValueError(f"❌ [{self.mode.upper()}] 模式下未检测到合法的 Kafka 集群服务器端点！")

            print(f"📡 [Connector] [{self.mode.upper()}] 正在初始化物理链路 -> {bootstrap_servers}")
            self._setup_kafka_infrastructure(bootstrap_servers, is_prod)
        else:
            raise ValueError(f"❌ 不合法的运行模式参数: {mode}")

    def _setup_kafka_infrastructure(self, servers: str, is_prod: bool):
        # 允许外部覆盖位点重置策略，日常调试常用 'earliest'，生产常用 'latest'
        offset_reset = self.config.get("auto_offset_reset", "latest" if is_prod else "earliest")
        group_id = self.config.get("group_id", "sydney-ai-feature-engine-group")

        p_conf = {
            'bootstrap.servers': servers,
            'client.id': 'sydney-ai-pipeline-producer',
            'compression.type': 'snappy',
            'linger.ms': 20,
            'batch.num.messages': 500,
            'queue.buffering.max.messages': 100000
        }

        c_conf = {
            'bootstrap.servers': servers,
            'group.id': group_id,
            'auto.offset.reset': offset_reset,  # 🚀 动态位点重置策略
            'enable.auto.commit': False,
            'fetch.min.bytes': 1024,
            'fetch.wait.max.ms': 100
        }

        try:
            self.producer = Producer(p_conf)
            self.consumer = Consumer(c_conf)
            # 延迟订阅：不在初始化时订阅，改为在 fetch_batch 时根据传入的 topic 动态挂载
            self._current_subscribed_topics = set()
        except Exception as e:
            print(f"💥 Kafka 驱动初始化崩溃！错误详情: {e}。自动降级为本地打印模式。")
            self.mode = "local_print"

    def _get_mock_bus(self, topic: str) -> queue.Queue:
        """ 仿真模式辅助函数：动态获取或创建对应 Topic 的内存队列 """
        if topic not in DataPipelineConnector._mock_buses:
            DataPipelineConnector._mock_buses[topic] = queue.Queue(maxsize=10000)
        return DataPipelineConnector._mock_buses[topic]

    def send_event(self, key: str, event_dict: dict, topic: str = None):
        """
        参数化生产发送网关
        :param topic: 可选参数。如果指定，数据将被打入该特定 topic；如果不指定，使用默认的 default_topic。
        """
        target_topic = topic or self.default_topic
        try:
            event_json = json.dumps(event_dict).encode('utf-8')
        except Exception as e:
            print(f"⚠️ [Serialization Error] 数据序列化失败: {e}，跳过发送。")
            return

        if self.mode == "local_print":
            print(f"🖨️ [PRINT-BUS] [Topic: {target_topic}] Key: {key} | Payload: {json.dumps(event_dict)}")
            try:
                self._get_mock_bus(target_topic).put_nowait(event_json)
            except queue.Full:
                print(f"⚠️ [Backpressure] 本地仿真队列 [{target_topic}] 已满，触发数据丢弃！")

        elif self.mode in ["local_kafka", "prod_kafka"]:
            try:
                # 🚀 动态路由到目标物理 Topic
                self.producer.produce(target_topic, key=key.encode('utf-8'), value=event_json)
                self.producer.poll(0)
            except Exception as e:
                print(f"❌ [Producer Net Error] 物理网络投递异常 (Topic: {target_topic}): {e}")

    def fetch_batch(self, topic: str = None, max_batch_size: int = 50, timeout_seconds: float = 0.2) -> list:
        """
        参数化微批次长轮询消费接口
        :param topic: 可选参数。指定本次长轮询消费哪一个数据通道。
        """
        target_topic = topic or self.default_topic
        batch = []
        start_time = time.time()

        if self.mode == "local_print":
            bus = self._get_mock_bus(target_topic)
            while len(batch) < max_batch_size and (time.time() - start_time < timeout_seconds):
                try:
                    msg = bus.get_nowait()
                    batch.append(msg.decode('utf-8'))
                except queue.Empty:
                    time.sleep(0.01)
            return batch

        # --- Kafka 物理环境动态订阅与消费 ---
        if target_topic not in self._current_subscribed_topics:
            print(f"🔄 [Connector] 消费端动态订阅/切换物理通道 -> 主题: {target_topic}")
            self.consumer.subscribe([target_topic])
            self._current_subscribed_topics = {target_topic}

        while len(batch) < max_batch_size and (time.time() - start_time < timeout_seconds):
            msg = self.consumer.poll(timeout=0.02)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"❌ [Consumer Net Error] Kafka 读取异常: {msg.error()}")
                continue

            raw_value = msg.value().decode('utf-8')
            try:
                json.loads(raw_value)  # Schema 安全校验
                batch.append(raw_value)
            except Exception:
                print(f"⚠️ [DLQ Triggered] 捕获非标数据，自动路由至死信队列隔离。")
                self._send_to_dlq(msg.key(), msg.value())

        return batch

    def commit_offsets(self):
        """ 🔒 显式手动异步提交位点 """
        if self.mode in ["local_kafka", "prod_kafka"] and self.consumer:
            self.consumer.commit(asynchronous=True)

    def _send_to_dlq(self, key, value):
        if self.producer:
            try:
                self.producer.produce(self.dlq_topic, key=key, value=value)
                self.producer.poll(0)
            except Exception as e:
                print(f"❌ 死信队列持久化失败: {e}")

    def flush(self):
        if self.producer:
            print("⏳ 正在清空本地内存发送缓冲区...")
            self.producer.flush(timeout=5.0)