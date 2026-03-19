# NIDS Real-Time System - Comprehensive Architecture Review

## ✅ Những Phần Đã Implement Tốt

| Component | Status | Chi tiết |
|-----------|--------|---------|
| **Kafka** | ✅ OK | Producer, Consumer, partitionkey, compression, topics |
| **Flink Job** | ✅ OK | Parse, feature engineering, sliding window, inference call |
| **FastAPI** | ✅ OK | Model serving, latency tracking, metrics, validation |
| **MongoDB** | ✅ OK | Store attacks + predictions |
| **Elasticsearch** | ✅ OK | Event logging + search |
| **Data Lake** | ✅ OK | Parquet partitioning by date |
| **Feature Store** | ✅ OK | Redis (online) + Parquet (offline) |
| **Spark Pipeline** | ✅ OK | Load from MongoDB + Data Lake, feature engineering, train |
| **MLflow** | ✅ OK | Tracking, model promotion logic |
| **Docker** | ✅ OK | Full stack compose file |

---

## ❌ 9 LỖI CHÍNH CẦN FIX

### **LỖI #1: Missing Decision Engine Execution** 🔴 CRITICAL

**Vấn đề:**
- Flink job outputs predictions to "prediction" topic
- **Nhưng KHÔNG có component nào đọc topic này + chạy DecisionEngine**
- DecisionEngine code tồn tại nhưng không được dùng ở đâu!

**Current Flow:**
```
Kafka → Flink → Inference API → "prediction" topic → ❌ NOTHING
```

**Should Be:**
```
Kafka → Flink → Inference API → "prediction" topic 
  → DecisionEngine (MongoDB, ES, Data Lake, Feature Store) → Done
```

**Fix Required:**
Tạo một **prediction consumer service** để:
1. Đọc từ "prediction" topic
2. Gọi DecisionEngine.process()
3. Lưu vào MongoDB, ES, Data Lake, Feature Store

Ví dụ:
```python
# File: orchestration/prediction_consumer.py (CẦN TẠO)
class PredictionConsumer:
    def __init__(self, config_path):
        self.decision_engine = DecisionEngine(...)
        self.kafka_consumer = KafkaConsumer("prediction")
    
    def run(self):
        for msg in self.kafka_consumer:
            prediction = json.loads(msg.value)
            self.decision_engine.process(
                event=prediction["features"],
                prediction=prediction["prediction"]
            )
```

---

### **LỖI #2: Kafka Topic Naming Inconsistency** 🟡 HIGH

**Vấn đề:**
Có 3 bộ tên topic khác nhau:

```yaml
# Schema #1 (trong producer)
- raw: nids.network.raw
- features: nids.network.features  
- predictions: nids.network.predictions

# Schema #2 (trong Flink job + system_config.yaml)
- raw: network-data
- predictions: prediction
- error: prediction-error

# Schema #3 (trong docker-compose.yml - topic creation)
- network-traffic-raw
- network-traffic-predictions
- network-alerts
- (plus legacy nids.* topics)
```

**Impact:**
- Producer sends to "nids.network.raw" nhưng Flink đọc từ "network-data" → **ĐÃ KHÔNG CÓ DỮ LIỆU**
- Inconsistency giữa các modules

**Fix:**
Standardize ALL lên 1 naming scheme:

```yaml
# UNIFIED SCHEMA (system_config.yaml)
kafka:
  # Raw events from ingestion
  raw_topic: "network-traffic-raw"          # src: producer
  
  # Engineered features (optional, từ Flink)
  features_topic: "network-traffic-features"
  
  # Predictions output (từ Flink)
  predictions_topic: "network-traffic-predictions"
  
  # Error handling
  error_topic: "network-traffic-errors"
  
  # Alerts (from decision engine)
  alerts_topic: "network-traffic-alerts"
  
  # Retraining trigger
  retrain_topic: "network-model-retrain"
```

Update trong:
- [ingestion/kafka_producer.py](ingestion/kafka_producer.py)
- [streaming/flink_job.py](streaming/flink_job.py)
- [docker/kafka-docker-compose.yml](docker/kafka-docker-compose.yml)

---

### **LỖI #3: Inconsistent Feature Engineering Schema** 🟡 HIGH

**Vấn đề:**
- **Flink computes 3 features**: packet_size, frequency, time_window
- **API expects**: Either 3-feature OR 15-feature FEATURE_COLUMNS
- **Feature Store / Decision Engine**: không validate feature schema

**Scenario problem:**
```
Flink sends: {"packet_size": 100, "frequency": 10, "time_window": 30}
  → API transform to scaler expects 15-dim
  → If scaler trained on 15-dim OR 3-dim? → MISMATCH!
```

**Fix:**
1. Add feature schema enforcement:
```python
# configs/feature_schema.py (CẦN TẠO)
class FeatureSchema:
    ENGINEERED_FEATURES = ["packet_size", "frequency", "time_window"]
    FULL_FEATURES = FEATURE_COLUMNS  # 15-dim
    
    @staticmethod
    def validate(features: dict, schema: str):
        if schema == "engineered":
            expected = FeatureSchema.ENGINEERED_FEATURES
        else:
            expected = FeatureSchema.FULL_FEATURES
        
        missing = set(expected) - set(features.keys())
        if missing:
            raise ValueError(f"Missing features: {missing}")
```

2. Add to system_config:
```yaml
model:
  feature_schema: "engineered"  # OR "full"
  expected_num_features: 3      # OR 15
```

3. Validate in FeatureStore + DecisionEngine:
```python
# In decision_engine.py
def process(self, event, prediction):
    schema = cfg.get("model.feature_schema")
    FeatureSchema.validate(event, schema)  # Add this check
```

---

### **LỖI #4: Partition Key Mismatch** 🟡 MEDIUM

**Vấn đề:**
```python
# ingestion/kafka_producer.py (Line 21)
def build_partition_key(event):
    return f"{event.get('src_ip')}:{event.get('dest_ip')}:{event.get('dest_port')}"
    # 3-tuple key

# streaming/flink_job.py (Line 212)
.key_by(lambda e: f"{e.get('src_ip')}:{e.get('dest_ip')}")
# 2-tuple key ❌ MISMATCH
```

**Impact:**
- Partition key không consistent
- Same flow có thể đi tới 2 partitions khác nhau
- Lost co-location của related events

**Fix:**
Cấp nhật Flink để dùng 3-tuple:
```python
.key_by(lambda e: f"{e.get('src_ip')}:{e.get('dest_ip')}:{e.get('dest_port')}")
```

---

### **LỖI #5: Decision Engine Never Gets Called** 🔴 CRITICAL

**Current Problem:**
```
DecisionEngine class exists ✓
config có thresholds ✓
But: decison_engine.py là standalone module - không có entry point!
```

**Fix:**
Create a **Prediction Consumer** service as mentioned in Error #1:
```python
# File: orchestration/prediction_consumer.py (NEW)
if __name__ == "__main__":
    from kafka import KafkaConsumer
    consumer = KafkaConsumer("network-traffic-predictions")
    engine = DecisionEngine(...)
    
    for msg in consumer:
        prediction = json.loads(msg.value)
        engine.process(prediction["features"], prediction["prediction"])
```

Add to docker-compose:
```yaml
prediction-consumer:
  build: ...
  command: python -m orchestration.prediction_consumer --config ...
  depends_on: [kafka, mongodb, redis, elasticsearch]
```

---

### **LỖI #6: No Error Handling in Continuous Learning** 🟡 MEDIUM

**Current Code:**
```python
# orchestration/continuous_learning.py (Line 72)
result: Dict[str, object] = run_retrain(config_path=config_path)
_trigger_model_reload(config_path=config_path)  # No try-except!
```

**Problem:**
- If retrain fails → ValueError
- If API reload fails → RequestException
- Service crashes silently

**Fix:**
```python
def loop(config_path: str | None = None) -> None:
    ...
    while True:
        try:
            now = datetime.now(timezone.utc)
            attacks = mongo.count_attacks_since(last_check.isoformat())
            
            if attacks >= min_samples:
                try:
                    logger.warning("Retrain triggered with %d attack samples", attacks)
                    result = run_retrain(config_path=config_path)
                    
                    try:
                        _trigger_model_reload(config_path=config_path)
                        logger.info("Model reloaded successfully")
                    except Exception as reload_exc:
                        logger.error("Failed to reload model: %s", reload_exc)
                        # Alert but don't crash
                    
                    producer.send(retrain_topic, {...})
                    last_check = now
                    
                except Exception as train_exc:
                    logger.exception("Retrain failed: %s", train_exc)
                    # Continue loop, try again next interval
            else:
                logger.debug("Not enough samples, waiting...")
        
        except Exception as loop_exc:
            logger.exception("Unexpected error in continuous learning loop")
        
        time.sleep(interval_minutes * 60)
```

---

### **LỖI #7: No Idempotency for Duplicate Events** 🟡 MEDIUM

**Current Problem:**
- Flink: AT_LEAST_ONCE delivery (good for safety, bad for duplicates)
- DecisionEngine: không check nếu event đã được process trước đó
- Result: Cùng 1 attack có thể được lưu 2-3 lần vào MongoDB

**Fix - Add idempotency key:**
```python
# In decision_engine.py
def process(self, event: Dict, prediction: Dict):
    # Generate deterministic ID
    idempotency_key = hashlib.md5(
        json.dumps({
            "flow_id": event.get("flow_id"),
            "event_time": event.get("event_time"),
            "attack_score": prediction.get("attack_score")
        }).encode()
    ).hexdigest()
    
    decision["idempotency_key"] = idempotency_key
    
    # MongoDB: Upsert với unique key
    self.mongo.write_prediction(decision, upsert_key="idempotency_key")
```

---

### **LỖI #8: No Performance Monitoring Between Stages** 🟡 MEDIUM

**Current State:**
- API có latency tracking ✓
- Flink có logging ✓
- **But:** Không có end-to-end latency từ event → decision

**Example problem:**
```
Event arrives at Kafka:     t=0
Goes through Flink:         t=100ms
API inference:              t=150ms
Prediction published:       t=151ms
DecisionEngine processes... t=? (unknown!)
Data written to MongoDB:    t=? (unknown!)
```

**Fix:**
Add timing in DecisionEngine:
```python
def process(self, event, prediction):
    start = time.time()
    
    # ... processing ...
    
    end = time.time()
    decision["processing_time_ms"] = (end - start) * 1000
    
    logger.info(
        "Decision processed | flow_id=%s | latency=%.2fms",
        event.get("flow_id"),
        decision["processing_time_ms"]
    )
```

Also add to /metrics endpoint in API.

---

### **LỖI #9: Feature Schema NOT Specified in Config** 🟡 MEDIUM

**Current system_config.yaml:**
```yaml
model:
  active_model_path: ./ml/model_store/active_model.keras
  active_scaler_path: ./ml/model_store/active_scaler.joblib
  # MISSING:
  # feature_schema: "engineered" or "full"
  # num_features: 3 or 15
```

**Problem:**
- API khi load model không biết scaler expects bao nhiêu features
- Flink không biết Scaler đó train lên dùng schema nào

**Fix:**
Update system_config.yaml:
```yaml
model:
  active_model_path: ./ml/model_store/active_model.keras
  active_scaler_path: ./ml/model_store/active_scaler.joblib
  
  # Feature schema definition
  feature_schema: "engineered"  # OR "full" (legacy)
  feature_schema_version: "1.0"
  expected_num_features: 3      # 3 for engineered, 15 for full
  
  # Features list for validation
  feature_columns: ["packet_size", "frequency", "time_window"]
```

---

## 📊 Summary Table

| # | Issue | Severity | Component | Action |
|---|-------|----------|-----------|--------|
| 1 | Missing Decision Engine Consumer | 🔴 CRITICAL | Orchestration | Create prediction_consumer.py |
| 2 | Topic Names Inconsistent | 🟡 HIGH | Kafka Config | Standardize to 1 naming scheme |
| 3 | Feature Schema Mismatch | 🟡 HIGH | Model/Feature | Add FeatureSchema validator |
| 4 | Partition Key Mismatch | 🟡 MEDIUM | Flink | Use 3-tuple key |
| 5 | DecisionEngine Not Used | 🔴 CRITICAL | Orchestration | Create consumer service |
| 6 | No Error Handling in CL | 🟡 MEDIUM | Orchestration | Add try-except blocks |
| 7 | No Idempotency Key | 🟡 MEDIUM | Storage | Add upsert logic |
| 8 | No E2E Latency Monitoring | 🟡 MEDIUM | Monitoring | Add timings to all stages |
| 9 | Missing Feature Config | 🟡 MEDIUM | Config | Update system_config.yaml |

---

## 🚀 Priority Fix Order

### **Phase 1 - CRITICAL (Do First)**
1. **Error #1 + #5**: Create prediction_consumer.py service
   - Tạo orchestration/prediction_consumer.py
   - Add to docker-compose.yml
   - This makes the decision engine actually run!

### **Phase 2 - HIGH (Do Second)**
2. **Error #2**: Standardize Kafka topic names
   - Update config
   - Update producer, Flink, docker-compose
   
3. **Error #3**: Add feature schema validation
   - Create configs/feature_schema.py
   - Update API + DecisionEngine

### **Phase 3 - MEDIUM (Then)**
4. **Error #4**: Fix partition key in Flink
5. **Error #6**: Add exception handling to continuous_learning
6. **Error #7**: Add idempotency key
7. **Error #8**: Add latency monitoring
8. **Error #9**: Update system_config.yaml

---

## 📋 Implementation Checklist

### Decision Engine Consumer (Priority #1)

```python
# orchestration/prediction_consumer.py (NEW FILE)
from __future__ import annotations

import argparse
import json
import logging
from kafka import KafkaConsumer

from configs.settings import load_config
from storage.decision_engine import DecisionEngine
from storage.mongo_connector import MongoConnector
from storage.elasticsearch_connector import ElasticsearchConnector 
from storage.data_lake import DataLakeWriter
from storage.feature_store import FeatureStore

logger = logging.getLogger("orchestration.prediction_consumer")

class PredictionConsumer:
    def __init__(self, config_path: str | None = None):
        cfg = load_config(config_path)
        kafka_cfg = cfg.section("kafka")
        
        # Initialize storage components
        mongo = MongoConnector(...)
        elastic = ElasticsearchConnector(...)
        lake = DataLakeWriter(...)
        feature_store = FeatureStore(...)
        
        # Decision engine
        self.engine = DecisionEngine(
            attack_threshold=float(cfg.section("model").get("attack_threshold", 0.5)),
            high_severity_threshold=float(cfg.section("model").get("high_severity_threshold", 0.8)),
            mongo=mongo,
            elastic=elastic,
            lake=lake,
            feature_store=feature_store
        )
        
        # Kafka consumer
        self.consumer = KafkaConsumer(
            kafka_cfg.get("predictions_topic", "network-traffic-predictions"),
            bootstrap_servers=kafka_cfg.get("bootstrap_servers"),
            group_id="nids-decision-engine-group",
            value_deserializer=lambda m: json.loads(m.decode())
        )
    
    def run(self):
        logger.info("Starting prediction consumer")
        for msg in self.consumer:
            try:
                prediction = msg.value
                # Extract event and prediction parts
                event = {k: v for k, v in prediction.items() 
                        if k not in ["prediction", "latency_ms"]}
                
                self.engine.process(event, prediction["prediction"])
                logger.info("Decision processed for flow_id=%s", prediction.get("flow_id"))
            except Exception as exc:
                logger.exception("Error processing prediction")

def main():
    parser = argparse.ArgumentParser("Prediction Consumer for Decision Engine")
    parser.add_argument("--config", default=None)
    args = parser.parse_args()
    
    consumer = PredictionConsumer(config_path=args.config)
    consumer.run()

if __name__ == "__main__":
    main()
```

