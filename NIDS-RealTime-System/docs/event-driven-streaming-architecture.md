# Event-Driven Streaming-First NIDS Architecture

## 1) System Architecture

```text
                +--------------------+
                |  Data Source       |
                |  (simulator/logs)  |
                +---------+----------+
                          |
                          v
+--------------------+   Kafka (partitioned topics)   +-------------------------+
| ingestion producer +-------------------------------->+ Flink streaming job     |
| key = src-dst-port |                                  | parse + feature + win   |
+--------------------+                                  +------------+------------+
                                                                    |
                                                                    v
                                                         +----------+-----------+
                                                         | FastAPI inference    |
                                                         | CNN + LSTM model     |
                                                         +----------+-----------+
                                                                    |
                                                                    v
                                                         +----------+-----------+
                                                         | Decision Engine      |
                                                         | attack vs normal     |
                                                         +----+-----+-----+-----+
                                                              |     |     |
                +-------------------------+                   |     |     +-----------------------+
                | MongoDB (attack store)  |<------------------+     |                             |
                +-------------------------+                         |                             v
                                                                    |                  +------------------------+
                                                                    +----------------->+ Elasticsearch logs     |
                                                                    |                  +------------------------+
                                                                    v
                                                         +----------+-----------+
                                                         | Data Lake (Parquet)  |
                                                         +----------+-----------+
                                                                    |
                                                                    v
                                                         +----------+-----------+
                                                         | Feature Store        |
                                                         | Redis (online)       |
                                                         | Parquet (offline)    |
                                                         +----------+-----------+
                                                                    |
                                                                    v
                                                         +----------+-----------+
                                                         | Spark Retrain Job    |
                                                         | + feature engineering|
                                                         +----------+-----------+
                                                                    |
                                                                    v
                                                         +----------+-----------+
                                                         | MLflow Tracking +    |
                                                         | Model Registry       |
                                                         +----------+-----------+
                                                                    |
                                                                    v
                                                         +----------+-----------+
                                                         | Auto Promote +       |
                                                         | Reload Inference API |
                                                         +----------------------+
```

## 2) Required Modules

```text
NIDS-RealTime-System/
├── configs/
│   ├── settings.py
│   └── system_config.yaml
├── ingestion/
│   ├── data_simulator.py
│   ├── kafka_producer.py
│   └── sample_events.jsonl
├── streaming/
│   └── flink_job.py
├── ml/
│   ├── model/
│   │   ├── features.py
│   │   └── cnn_lstm.py
│   ├── inference/
│   │   └── client.py
│   └── training/
│       └── train_cnn_lstm.py
├── serving/
│   └── api.py
├── storage/
│   ├── mongo_connector.py
│   ├── elasticsearch_connector.py
│   ├── data_lake.py
│   ├── feature_store.py
│   └── decision_engine.py
├── pipeline/
│   └── retrain_pipeline.py
├── orchestration/
│   └── continuous_learning.py
└── docker/
    └── kafka-docker-compose.yml
```

## 3) Runbook (Local)

### Step 1 - Start infra

```bash
cd docker
docker compose -f kafka-docker-compose.yml up -d
```

### Step 2 - Start API server

```bash
python -m serving.api --config configs/system_config.yaml
```

### Step 3 - Start Flink stream processing

```bash
python -m streaming.flink_job --config configs/system_config.yaml
```

### Step 4 - Start ingestion producer

```bash
python -m ingestion.kafka_producer --config configs/system_config.yaml --rate 20 --count 5000 --malicious-ratio 0.25
```

### Step 5 - Start continuous learning loop

```bash
python -m orchestration.continuous_learning --config configs/system_config.yaml
```

## 4) Feedback Loop

1. Decision Engine stores attack events in MongoDB + Data Lake.
2. Orchestrator checks attack volume threshold.
3. Spark pipeline assembles retraining dataset from MongoDB + Data Lake.
4. Training script trains CNN-LSTM and logs metrics/artifacts to MLflow.
5. If candidate F1 is better than active model, the model is promoted.
6. Inference API receives /reload-model and starts serving the new model.

## 5) Production Scale Hints

- Increase Kafka partitions and align Flink task slots to partition count.
- Use exactly-once mode for Kafka sink and transactional writes.
- Move feature store offline data to object storage (S3/MinIO + Iceberg/Hudi/Delta).
- Run Spark retrain in scheduled batch with resource quotas.
- Add model validation gate (data drift + canary inference) before promotion.
- Deploy all components to Kubernetes with HPA and rolling upgrades.
