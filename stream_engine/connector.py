import json
import queue
import time

from confluent_kafka import Producer, Consumer, KafkaError


class DataPipelineConnector:
    """
    云原生/本地自适应管道连接器
    解耦物理队列，支持真实 Kafka 与本地内存 Queue 的平滑切换
    """

    def __init__(self, bootstrap_servers: str = "", topic: str = "ai-behavior-logs"):
        self.topic = topic
        self.bootstrap_servers = bootstrap_servers
        self.use_mock = not bool(bootstrap_servers)

        # 共享的本地模拟队列（静态类变量，确保单例下多线程/进程可互通）
        if not hasattr(DataPipelineConnector, '_mock_bus'):
            DataPipelineConnector._mock_bus = queue.Queue()

        if self.use_mock:
            print("💡 [Connector] 未检测到集群地址，激活本地内存仿真总线。")
            self.producer = None
            self.consumer = None
        else:
            print(f"📡 [Connector] 正在初始化真实 Kafka 驱动，目标: {bootstrap_servers}")
            self._init_real_kafka()

    def _init_real_kafka(self):
        # 抽离生产端组件配置
        p_conf = {
            'bootstrap.servers': self.bootstrap_servers,
            'linger.ms': 10,
            'compression.type': 'snappy'
        }
        # 抽离消费端组件配置
        c_conf = {
            'bootstrap.servers': self.bootstrap_servers,
            'group.id': 'sydney-stream-engine-group',
            'auto.offset.reset': 'latest',
            'enable.auto.commit': False  # 显式手动提交，大厂标准的至多一次/至少一次设计
        }
        try:
            self.producer = Producer(p_conf)
            self.consumer = Consumer(c_conf)
            self.consumer.subscribe([self.topic])
        except Exception as e:
            print(f"⚠️ Kafka 初始化失败 ({e})，自动强行降级为本地仿真模式。")
            self.use_mock = True

    def send_event(self, key: str, event_dict: dict):
        """ 统一的生产发送端组件 """
        event_json = json.dumps(event_dict).encode('utf-8')
        if self.use_mock:
            DataPipelineConnector._mock_bus.put(event_json)
            print(f"📥 [MOCK LOG -> Bus] {json.dumps(event_dict)}")
        else:
            self.producer.produce(self.topic, key=key.encode('utf-8'), value=event_json)
            self.producer.poll(0)

    def fetch_batch(self, max_batch_size: int = 20, timeout_seconds: float = 0.2) -> list:
        """ 统一的流视窗消费端组件 (Micro-batching) """
        batch = []
        start_time = time.time()

        if self.use_mock:
            # 本地仿真消费逻辑
            while len(batch) < max_batch_size and (time.time() - start_time < timeout_seconds):
                try:
                    msg = DataPipelineConnector._mock_bus.get_nowait()
                    batch.append(msg.decode('utf-8'))
                except queue.Empty:
                    time.sleep(0.01)
            return batch
        else:
            # 真实 Kafka 消费组件逻辑
            while len(batch) < max_batch_size and (time.time() - start_time < timeout_seconds):
                msg = self.consumer.poll(timeout=0.05)
                if msg is None: continue
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        print(f"❌ Consumer Error: {msg.error()}")
                    continue
                batch.append(msg.value().decode('utf-8'))
            return batch

    def flush(self):
        if self.producer:
            self.producer.flush(timeout=5.0)