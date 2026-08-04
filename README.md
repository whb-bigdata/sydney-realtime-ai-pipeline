# Cloud-Native Real-Time AI Feature Engine for LLM Inference

A production-ready, low-latency data pipeline demonstrating how to scale real-time AI feature engineering using **Python (Ray + Polars)** on cloud environments (AWS ap-southeast-2 / Azure Australia East), migrating core stateful distributed logics from traditional **Java/Flink** architectures.

## Architecture Overview
- **Phase 1 (Data Gen):** High-frequency asynchronous event streaming with dynamic data spike simulation.
- **Phase 2 (Stream Engine):** Stateful stream processing via Ray Actors and sub-millisecond vectorized feature aggregation using Polars.
- **Phase 3 (Storage):** Apache Arrow zero-copy memory layouts integrated with Hybrid Vector DBs.
- **Phase 4 (AI Microservice):** RAG (Retrieval-Augmented Generation) orchestrated via AWS Bedrock (Claude 3.5).

## Tech Stack (Aligned with Sydney Market Standards)
- **Languages:** Python 3.10+ (Expert async/multiprocessing mappings)
- **Compute:** Ray Core, Polars, PyArrow
- **Cloud Components:** AWS MSK (Kafka), Amazon EKS, Amazon Bedrock
- 