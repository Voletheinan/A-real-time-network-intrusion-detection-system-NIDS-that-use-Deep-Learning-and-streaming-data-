# Kế Hoạch Fix Hệ Thống NIDS - Action Plan

## 📊 Tổng Quan

Đã phát hiện **9 lỗi** trong kiến trúc hệ thống giữa các thành phần chính. Tạo ra **2 file mới** để fix lỗi #1, #3, #5.

| Lỗi | Mức Độ | Status |
|-----|--------|--------|
| #1: Missing Decision Engine Consumer | 🔴 CRITICAL | ✅ **FIX HOÀN THÀNH** |
| #2: Kafka Topic Naming Inconsistency | 🟡 HIGH | 📝 CẦN LÀM |
| #3: Feature Schema Mismatch | 🟡 HIGH | ✅ **FIX HOÀN THÀNH** |
| #4: Partition Key Mismatch | 🟡 MEDIUM | 📝 CẦN LÀM |
| #5: DecisionEngine Not Used | 🔴 CRITICAL | ✅ **FIX HOÀN THÀNH** |
| #6: No Error Handling in CL | 🟡 MEDIUM | 📝 CẦN LÀM |
| #7: No Idempotency Key | 🟡 MEDIUM | 📝 CẦN LÀM |
| #8: No E2E Latency Monitoring | 🟡 MEDIUM | 📝 CẦN LÀM |
| #9: Missing Feature Config | 🟡 MEDIUM | 📝 CẦN LÀM |

---

## ✅ Đã Hoàn Thành (3 Files)

### 1. [SYSTEM_REVIEW.md](SYSTEM_REVIEW.md)
**Mục đích:** Comprehensive review tất cả 9 lỗi  
**Nội dung:**
- Chi tiết mỗi lỗi + impact
- Fix suggestion cho từng lỗi
- Code examples
- Priority matrix

### 2. [orchestration/prediction_consumer.py](orchestration/prediction_consumer.py) ✨ NEW
**Mục đích:** **FIX ERROR #1, #5** - Consume predictions + run DecisionEngine  
**Tính năng:**
- Đọc từ "predictions_topic" (Kafka)
- Gọi DecisionEngine.process() → MongoDB, ES, Data Lake, Feature Store
- Error handling + logging
- Progress metrics (processed/decisions/errors)
- Alert callback cho detected attacks

**Usage:**
```bash
python -m orchestration.prediction_consumer --config configs/system_config.yaml
```

### 3. [configs/feature_schema.py](configs/feature_schema.py) ✨ NEW
**Mục đích:** **FIX ERROR #3** - Feature schema validation  
**Tính năng:**
- Define 2 schemas: engineered (3-dim) + full (15-dim)
- Validate feature dictionaries
- Numeric validation (NaN/Inf checking)
- Auto-detect schema type
- Schema conversion with padding/truncation
- Schema info tracking + versioning

**Usage:**
```python
# Validate engineered features
from configs.feature_schema import FeatureSchema

features = {"packet_size": 100, "frequency": 10, "time_window": 30}
FeatureSchema.validate(features, "engineered", strict=True)

# Detect schema
schema = FeatureSchema.detect_schema(features)
print(schema.value)  # "engineered"

# Get schema info
info = FeatureSchema.get_schema_info("engineered")
print(info["num_features"])  # 3
```

---

## 📝 TODO - Lỗi Còn Lại (6 Items)

### **Priority 1 - Do Now (30 mins)**

#### ERROR #2: Standardize Kafka Topic Names
**File:** `configs/system_config.yaml`

**Current State:**
```yaml
kafka:
  raw_topic: network-data          # Consumer này???
  predictions_topic: prediction
  error_topic: prediction-error
```

**Problem:** Producer dùng "nids.network.raw", Flink đọc "network-data" → **MẤT DỮ LIỆU**

**Fix:**
```yaml
kafka:
  # Source: NIDS producer
  raw_topic: "network-traffic-raw"
  
  # From Flink processing
  features_topic: "network-traffic-features"
  predictions_topic: "network-traffic-predictions"
  
  # Error handling
  error_topic: "network-traffic-errors"
  
  # Alerts from decision engine
  alerts_topic: "network-traffic-alerts"
  
  # Continuous learning trigger
  retrain_topic: "network-model-retrain"
```

**Update in:**
1. [ingestion/kafka_producer.py](ingestion/kafka_producer.py) - Line 44
2. [streaming/flink_job.py](streaming/flink_job.py) - Line 195-198
3. [docker/kafka-docker-compose.yml](docker/kafka-docker-compose.yml) - kafka-init commands
4. [orchestration/continuous_learning.py](orchestration/continuous_learning.py) - Line 62
5. [orchestration/prediction_consumer.py](orchestration/prediction_consumer.py) - Already uses config ✓

---

#### ERROR #4: Fix Partition Key in Flink
**File:** `streaming/flink_job.py` (Line 212)

**Current:**
```python
.key_by(lambda e: f"{e.get('src_ip')}:{e.get('dest_ip')}")  # ❌ 2-tuple
```

**Should Be:**
```python
.key_by(lambda e: f"{e.get('src_ip')}:{e.get('dest_ip')}:{e.get('dest_port')}")  # ✓ 3-tuple
```

**Reason:** Consistency with producer key (ingestion/kafka_producer.py line 21)

---

### **Priority 2 - Do After (30 mins)**

#### ERROR #6: Add Error Handling to Continuous Learning
**File:** `orchestration/continuous_learning.py` (Line 68-75)

**Current:**
```python
result: Dict[str, object] = run_retrain(config_path=config_path)
_trigger_model_reload(config_path=config_path)  # ❌ No try-except
```

**Fix - Add try-except:**
```python
try:
    logger.warning("Retrain triggered with %d attack samples", attacks)
    result = run_retrain(config_path=config_path)
    
    try:
        _trigger_model_reload(config_path=config_path)
        logger.info("Model reloaded successfully")
    except Exception as reload_exc:
        logger.error("Failed to reload: %s", reload_exc)
        # Continue, don't crash
    
    producer.send(retrain_topic, {"event_type": "model_retrained", ...})
    last_check = now
    
except Exception as train_exc:
    logger.exception("Retrain failed (will retry next interval): %s", train_exc)
    # Continue loop
```

---

#### ERROR #9: Update system_config.yaml with Feature Schema Config
**File:** `configs/system_config.yaml`

**Add to model section:**
```yaml
model:
  active_model_path: ./ml/model_store/active_model.keras
  active_scaler_path: ./ml/model_store/active_scaler.joblib
  
  # Feature schema configuration
  feature_schema: "engineered"              # OR "full" for legacy
  feature_schema_version: "1.0"
  expected_num_features: 3                  # 3 for engineered, 15 for full
  
  # For validation
  feature_columns: ["packet_size", "frequency", "time_window"]
  
  # Thresholds
  attack_threshold: 0.5                     # Score >= 0.5 = attack
  high_severity_threshold: 0.8              # Score >= 0.8 = high severity
```

---

### **Priority 3 - Do Last (20 mins)**

#### ERROR #7: Add Idempotency Key to Decision Engine
**File:** `storage/decision_engine.py` (Line 28-65)

**Add at start of process():**
```python
import hashlib

def process(self, event: Dict[str, Any], prediction: Dict[str, Any]) -> Dict[str, Any]:
    # Generate idempotency key
    idempotency_key = hashlib.md5(
        json.dumps({
            "flow_id": event.get("flow_id"),
            "event_time": event.get("event_time"),
            "attack_score": float(prediction.get("attack_score", 0.0))
        }).encode()
    ).hexdigest()
    
    decision = {...}
    decision["idempotency_key"] = idempotency_key
    
    # Store with upsert
    self.mongo.write_prediction(decision)  # Should use upsert internally
    # ... rest of logic ...
```

**Also update MongoDB upsert:**
```python
# In storage/mongo_connector.py
def write_prediction(self, doc, upsert_key="idempotency_key"):
    self.predictions_collection.update_one(
        {upsert_key: doc[upsert_key]},
        {"$set": doc},
        upsert=True
    )
```

---

#### ERROR #8: Add E2E Latency Tracking
**File:** `storage/decision_engine.py`

**Add timing:**
```python
import time

def process(self, event, prediction):
    start_time = time.time()
    
    # ... existing logic ...
    
    end_time = time.time()
    decision["decision_processing_time_ms"] = (end_time - start_time) * 1000
    
    # Also calculate E2E latency
    if "event_time" in event:
        event_ts = datetime.fromisoformat(event["event_time"])
        e2e_latency = (time.time() - event_ts.timestamp()) * 1000
        decision["e2e_latency_ms"] = e2e_latency
    
    logger.info(
        "Decision | flow_id=%s | processing=%.2fms | e2e=%.2fms",
        event.get("flow_id"),
        decision["decision_processing_time_ms"],
        decision.get("e2e_latency_ms", 0)
    )
```

---

## 🚀 Implementation Checklist

### Phase 1 - CRITICAL (NEW FILES) ✅ COMPLETE
- [x] Create orchestration/prediction_consumer.py
- [x] Create configs/feature_schema.py
- [x] Validate Python syntax

### Phase 2 - HIGH (TODO - 30 mins)
- [ ] Update system_config.yaml - Kafka topics + model config
- [ ] Update ingestion/kafka_producer.py - Topic name
- [ ] Update streaming/flink_job.py - Topic names + partition key
- [ ] Update docker-docker-compose.yml - Topic creation commands
- [ ] Update orchestration/continuous_learning.py - Topic name

### Phase 3 - MEDIUM (TODO - 30 mins)
- [ ] Add error handling to continuous_learning.py
- [ ] Add idempotency key to decision_engine.py
- [ ] Update mongo_connector.py - Upsert logic

### Phase 4 - OPTIONAL (TODO - 20 mins)
- [ ] Add E2E latency tracking to decision_engine.py
- [ ] Add latency metrics to API /metrics endpoint

---

## 📋 Testing After Fixes

### Test 1: End-to-End Flow
```bash
# Terminal 1: Start stack
docker-compose -f docker/kafka-docker-compose.yml up -d

# Terminal 2: Start Flink job
python -m streaming.flink_job --config configs/system_config.yaml

# Terminal 3: Start prediction consumer (NEW)
python -m orchestration.prediction_consumer --config configs/system_config.yaml

# Terminal 4: Send test events
python -m ingestion.kafka_producer --rate 10 --count 100

# Terminal 5: Monitor
watch -n 1 'curl -s http://localhost:8000/metrics | python -m json.tool'
```

### Test 2: Verify Data Flow
```bash
# Check predictions published to topic
kafka-console-consumer --bootstrap-server localhost:9092 --topic network-traffic-predictions --from-beginning

# Check MongoDB for decisions
mongosh "mongodb://admin:password@localhost:27018/nids" --eval "db.predictions.findOne()"
db.attacks.findOne()

# Check Elasticsearch
curl -s http://localhost:9200/nids-events/_search | python -m json.tool

# Check Data Lake
ls -lh data_lake/{raw,attacks,features}/dt=*/
```

### Test 3: Verify Feature Schema
```python
from configs.feature_schema import FeatureSchema

# Test engineered features
eng = {"packet_size": 100, "frequency": 10, "time_window": 30}
FeatureSchema.validate(eng, "engineered")  # Should pass

# Test detection
schema = FeatureSchema.detect_schema(eng)
assert schema.value == "engineered"

# Test schema info
info = FeatureSchema.get_schema_info("engineered")
assert info["num_features"] == 3
```

---

## 📚 Documentation Updates Needed

1. Update README.md - "Flow Diagram" section
2. Update ARCHITECTURE.md - Add prediction consumer
3. Create FEATURE_SCHEMA.md - Document schema validation
4. Update CONFIGURATION.md - Document new config options

---

## 🎯 Success Criteria

After all fixes:
- ✅ Predictions flow from Flink → DecisionEngine → MongoDB/ES/DataLake/FeatureStore
- ✅ DecisionEngine actually runs and makes decisions
- ✅ Feature schema validated at every stage
- ✅ Kafka topics consistently named (no data loss)
- ✅ Partition key consistent (co-location of flows)
- ✅ Error handling robust (no crashes)
- ✅ Idempotency prevents duplicates in MongoDB
- ✅ Latency metrics tracked end-to-end
- ✅ All 9 errors fixed

---

## 📞 Support

- See [SYSTEM_REVIEW.md](SYSTEM_REVIEW.md) for detailed explanations
- See code comments in new files for usage examples
- Test scripts in [tests/](tests/) directory

---

**Status: 3/9 Errors Fixed (33%) ✅**  
**Next Step: Run Priority 1 TODO items (30 mins)**
