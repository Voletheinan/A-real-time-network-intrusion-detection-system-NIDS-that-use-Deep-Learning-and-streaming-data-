# NIDS Real-Time System Workspace

Workspace nay chua he thong phat hien xam nhap mang thoi gian thuc dua tren Kafka, Flink, FastAPI, TensorFlow/Keras, MongoDB, Redis, Elasticsearch, MLflow va dashboard Node.js. Ung dung runtime chinh nam trong `NIDS-RealTime-System/`.

README nay mo ta theo code va Docker Compose hien tai, bao gom ca moi truong lab va kich ban tan cong dung de demo.

## 1. Tong quan

Muc tieu cua du an:

- Thu thap traffic mang theo thoi gian thuc.
- Bien doi raw traffic thanh feature vector.
- Goi model CNN-LSTM de du doan benign/attack.
- Ap dung nguong rui ro de tao alert/incident.
- Hien thi tren dashboard va luu vao MongoDB.
- Ho tro continuous learning/retrain khi co du mau da gan nhan.

Luong runtime mac dinh:

```text
traffic-producer hoac lab sensor
        -> Kafka topic network-traffic-raw
        -> Flink feature pipeline
        -> Kafka topic network-traffic-features
        -> async inference worker
        -> FastAPI inference API /predict
        -> Kafka topic network-traffic-predictions
        -> prediction consumer + DecisionEngine
        -> MongoDB + dashboard
```

## 2. Cau truc thu muc quan trong

| Thu muc/file | Vai tro | Trang thai su dung |
| --- | --- | --- |
| `NIDS-RealTime-System/ingestion/` | Producer Kafka, synthetic simulator, replay historical dataset | Dang dung boi `traffic-producer` |
| `NIDS-RealTime-System/streaming/` | PyFlink job doc raw topic va tao feature | Dang dung boi `flink-pipeline` |
| `NIDS-RealTime-System/serving/` | FastAPI model server, endpoint `/predict`, `/reload-model`, `/metrics` | Dang dung boi `inference-api` |
| `NIDS-RealTime-System/orchestration/` | Inference worker, prediction consumer, continuous learning loop | Dang dung |
| `NIDS-RealTime-System/storage/` | Mongo, Elasticsearch, Data Lake, Feature Store connector, DecisionEngine | Dang dung mot phan |
| `NIDS-RealTime-System/ml/` | Model CNN-LSTM, feature list, inference artifact, training code | Dang dung |
| `NIDS-RealTime-System/pipeline/` | Retrain pipeline va parquet artifact tam | Dang dung khi retrain |
| `NIDS-RealTime-System/lab/` | Protected web, gateway, sensor, attacker, attack console | Dang dung trong lab/demo |
| `NIDS-RealTime-System/feature_store/` | Offline feature parquet neu bat feature store | Co code nhung mac dinh dang tat |
| `NIDS-RealTime-System/logs/` | Log local placeholder | Gan nhu khong dung trong compose hien tai |
| `NIDS-RealTime-System/docker/` | Compose file va script van hanh | Dang dung |
| `NIDS-RealTime-System/Dockerfile.app` | Build image Python app chung | Dang dung |
| `NIDS-RealTime-System/Dockerfile.flink` | Build image PyFlink rieng | Dang dung |

Luu y: Dockerfile nam o root cua `NIDS-RealTime-System/` vi compose trong `docker/` dang build voi `context: ..`. Thu muc `docker/` chu yeu chua compose va script chay stack.

## 3. Runtime services trong Docker Compose

Compose chinh:

```text
NIDS-RealTime-System/docker/kafka-docker-compose.yml
```

Nhom ha tang:

- `zookeeper`, `kafka`, `kafka-init`, `kafka-ui`
- `mongodb`
- `redis`
- `elasticsearch`
- `mlflow`
- `flink-jobmanager`, `flink-taskmanager`

Nhom ung dung:

- `inference-api`: chay `python -m serving.api`
- `flink-pipeline`: chay `python -m streaming.flink_job`
- `inference-worker`: chay `python -m orchestration.async_inference_worker`
- `prediction-consumer`: chay `python -m orchestration.prediction_consumer`
- `traffic-producer`: chay `python -m ingestion.kafka_producer`
- `continuous-learning`: chay `python -m orchestration.continuous_learning`
- `dashboard`: Node.js dashboard

Nhom lab tan cong:

- `protected-web`: web target noi bo
- `gateway`: Nginx gateway public ra host
- `sensor`: doc log gateway va publish raw flow vao Kafka
- `attacker`: service gui HTTP request tan cong
- `attack-console`: UI/API tao attack job

## 4. Cong mac dinh

| Dich vu | URL |
| --- | --- |
| Dashboard tong quan | `http://localhost:3000/admin/dashboard` |
| Security Incidents | `http://localhost:3000/admin/incidents` |
| Protected Assets | `http://localhost:3000/admin/protected-assets` |
| Attack Console | `http://localhost:3001` |
| Protected Web qua Gateway | `http://localhost:8088` |
| Inference API | `http://localhost:8000` |
| Kafka UI | `http://localhost:8080` |
| Flink UI | `http://localhost:8081` |
| MLflow | `http://localhost:5000` |
| MongoDB | `localhost:27018` |
| Elasticsearch | `http://localhost:9200` |

## 5. Huong dan chay he thong

### 5.1 Yeu cau truoc khi chay

Can cai san:

- Docker Desktop va Docker Compose.
- PowerShell tren Windows.
- Toi thieu 8 GB RAM trong Docker Desktop de chay du Kafka, Flink, MongoDB, model API va dashboard.

Kiem tra Docker dang san sang:

```powershell
docker version
docker compose version
```

Neu may da co service dung cac cong `3000`, `3001`, `5000`, `8000`, `8080`, `8081`, `8088`, `9092`, `9200`, `27018`, hay tat service do truoc khi chay stack.

### 5.2 Chay full stack bang Docker Compose

Chay tu thu muc workspace `DA2`:

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml up --build
```

Lenh nay se build image `nids-app:local`, `nids-flink:local` va chay toan bo pipeline:

```text
Kafka -> Flink -> Inference API -> Inference Worker -> Prediction Consumer -> MongoDB -> Dashboard
```

Neu muon chay nen de van dung terminal khac:

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml up -d --build
```

Kiem tra trang thai container:

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml ps
```

Cho den khi cac service chinh o trang thai `running` hoac `healthy`, sau do mo:

| Man hinh | URL |
| --- | --- |
| Dashboard tong quan | `http://localhost:3000/admin/dashboard` |
| Security Incidents | `http://localhost:3000/admin/incidents` |
| Protected Assets | `http://localhost:3000/admin/protected-assets` |
| Attack Console | `http://localhost:3001` |
| Protected Web | `http://localhost:8088` |
| Kafka UI | `http://localhost:8080` |
| Flink UI | `http://localhost:8081` |
| Inference API health | `http://localhost:8000/health` |

### 5.3 Chay nhanh lab/demo attack

Neu chi can demo luong tan cong HTTP flood qua gateway, dung script Phase 3:

```powershell
cd NIDS-RealTime-System/docker
.\phase3-up.ps1
```

Script nay start cac service can cho demo lab: Kafka, MongoDB, dashboard, inference API, Flink pipeline, inference worker, prediction consumer, protected web, gateway, sensor, attacker va attack console.

Luu y: `phase3-up.ps1` khong build image. Neu moi clone repo hoac vua sua Dockerfile/dependency, hay build truoc:

```powershell
cd ..\..
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml build
cd NIDS-RealTime-System/docker
.\phase3-up.ps1
```

### 5.4 Tao traffic tan cong de kiem tra dashboard

Chay attack verification tu PowerShell:

```powershell
cd NIDS-RealTime-System/docker
.\phase3-verify.ps1
```

Hoac tao job bang API:

```powershell
$body = @{
  target_asset_id = "protected-web"
  attack_type = "http_flood"
  rate = 25
  duration_seconds = 4
} | ConvertTo-Json

Invoke-RestMethod -Method Post `
  -Uri "http://127.0.0.1:3001/api/jobs" `
  -ContentType "application/json" `
  -Body $body
```

Sau do xem:

- `http://localhost:3000/admin/dashboard`: prediction/alert realtime.
- `http://localhost:3000/admin/incidents`: incident va policy automation.
- `docker logs -f nids-sensor`: sensor publish flow tu gateway log.
- `docker logs -f nids-prediction-consumer`: decision va incident duoc tao.

### 5.5 Cac lenh van hanh hay dung

Xem log cac service chinh:

```powershell
docker logs -f nids-dashboard
docker logs -f nids-inference-api
docker logs -f nids-flink-pipeline
docker logs -f nids-inference-worker
docker logs -f nids-prediction-consumer
docker logs -f nids-sensor
```

Restart rieng dashboard sau khi sua Pug/JS/CSS:

```powershell
docker restart nids-dashboard
```

Restart rieng model API sau khi thay artifact model:

```powershell
docker restart nids-inference-api
```

Dung stack:

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml down
```

Dung va xoa volume:

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml down -v
```

Xoa volume se mat du lieu Kafka, MongoDB, Elasticsearch va MLflow da sinh trong lan chay truoc.

### 5.6 Kiem tra API nhanh

```powershell
Invoke-RestMethod http://127.0.0.1:8000/health
Invoke-RestMethod http://127.0.0.1:8000/metrics
Invoke-RestMethod http://127.0.0.1:3000/api/stats
```

## 6. Kich ban traffic va tan cong

He thong hien co 3 cach tao traffic.

### 6.1 Synthetic producer

Service `traffic-producer` sinh event gia lap va day vao Kafka topic `network-traffic-raw`.

Mode trong code:

- `fixed`: toc do gui co dinh.
- `random`: toc do gui thay doi trong khoang min/max.
- `historical_profile`: replay timing tu CSV/Parquet.

Trong compose hien tai, producer dang chay mode `random`:

```text
python -m ingestion.kafka_producer --mode random --min-rate 1 --max-rate 20 --count 0 --malicious-ratio 0.25
```

Synthetic attack label duoc sinh trong `ingestion/data_simulator.py`, gom:

- `ddos`
- `portscan`
- `bruteforce`

Day la traffic gia lap de giu pipeline co du lieu lien tuc.

### 6.2 Historical profile replay

Mode `historical_profile` dung de replay CSV/Parquet lich su. File dau vao can co cac cot feature theo schema full va cot label:

```text
avg_ipt, bytes_in, bytes_out, dest_ip, dest_port, entropy,
num_pkts_in, num_pkts_out, proto, src_ip, src_port,
time_end, time_start, total_entropy, duration,
label, label_name
```

Vi du chay tay:

```powershell
cd NIDS-RealTime-System
python -m ingestion.kafka_producer --config configs/system_config.yaml --mode historical_profile --dataset-path ..\processed_data\test_processed.csv --replay-speed 10 --count 1000
```

### 6.3 Lab HTTP flood qua gateway

Day la kich ban tan cong that trong lab:

```text
attack-console -> attacker -> gateway -> protected-web
                              |
                              v
                         sensor log
                              |
                              v
                       Kafka raw topic
```

Thanh phan:

- `protected-web`: target web noi bo trong subnet `192.168.1.0/24`.
- `gateway`: Nginx expose ra host tai `http://127.0.0.1:8088`.
- `attacker`: gui request HTTP toi `http://gateway/`.
- `attack-console`: UI tai `http://127.0.0.1:3001`.
- `sensor`: tail file `/var/log/nids/access.sensor.json`, gom log thanh flow 2 giay, publish vao Kafka.

Attack type hien duoc ho tro:

- `http_flood`

Co the tao attack tu UI `http://127.0.0.1:3001`, hoac gui API:

```powershell
$body = @{
  target_asset_id = "protected-web"
  attack_type = "http_flood"
  rate = 25
  duration_seconds = 4
} | ConvertTo-Json

Invoke-RestMethod -Method Post `
  -Uri "http://127.0.0.1:3001/api/jobs" `
  -ContentType "application/json" `
  -Body $body
```

Xem log sensor va decision:

```powershell
docker logs -f nids-sensor
docker logs -f nids-prediction-consumer
```

Ket qua ky vong:

- `nids-sensor` in `Published sensor flow`.
- `nids-prediction-consumer` in `Decision made`.
- Dashboard cap nhat prediction/incident neu score vuot nguong.

## 7. Model va feature schema

Model dang dung:

- Kieu model: CNN-LSTM trong `NIDS-RealTime-System/ml/model/cnn_lstm.py`.
- Active model duoc serve boi `serving/api.py`.
- Schema mac dinh hien tai: `full`.
- So feature mac dinh: `15`.

Thu tu feature full:

```text
avg_ipt, bytes_in, bytes_out, dest_ip, dest_port, entropy,
num_pkts_in, num_pkts_out, proto, src_ip, src_port,
time_end, time_start, total_entropy, duration
```

Bootstrap artifact duoc mount trong compose:

- Seed model: `Data/models/cnn_lstm_luflow.keras`
- Seed metadata: `Data/models/model_metadata.json`
- Seed scaler: `Data/processed_data/standard_scaler.joblib`

Active artifact khi container chay:

- `NIDS-RealTime-System/ml/model_store/active_model.keras`
- `NIDS-RealTime-System/ml/model_store/active_scaler.joblib`
- `NIDS-RealTime-System/ml/model_store/active_metadata.json`

Neu active artifact chua co, `ml/inference/artifacts.py` se copy tu seed artifact.

## 8. Config quan trong

File config chinh:

```text
NIDS-RealTime-System/configs/system_config.yaml
```

Gia tri dang quan tam trong config hien tai:

- `flink.inference_topology: external_worker`
- `flink.inference_mode: api`
- `flink.use_window_aggregation: false`
- `model.feature_schema: full`
- `model.expected_num_features: 15`
- `decision_engine.attack_threshold: 0.75`
- `decision_engine.high_severity_threshold: 0.9`
- `storage.enable_mongo: true`
- `storage.enable_elasticsearch: false`
- `storage.enable_data_lake: false`
- `storage.enable_feature_store: false`
- `training.enable_retrain: true`
- `training.require_ground_truth_for_retrain: true`

Nghia la:

- Runtime mac dinh luu MongoDB.
- Elasticsearch, data lake va feature store co code nhung dang tat.
- Retrain bat ve mat config, nhung can du sample attack da duoc gan nhan/ground truth.

## 9. Decision va dashboard

`prediction-consumer` doc topic `network-traffic-predictions`, sau do:

1. Chuan hoa feature theo schema.
2. Goi `DecisionEngine`.
3. Tinh severity theo `attack_score`.
4. Luu prediction/attack vao MongoDB.
5. Neu attack trung protected asset thi tao security incident.
6. Push prediction/incident sang dashboard qua HTTP.

Severity policy:

| Severity | Dieu kien mac dinh | Hanh dong |
| --- | --- | --- |
| `normal` | score < 0.55 | baseline monitoring |
| `low` | score >= 0.55 | record only |
| `medium` | score >= 0.75 | dua vao dashboard monitoring |
| `high` | score >= 0.90 | tu dong escalated va gui admin notification |
| `critical` | score >= 0.95 | auto action theo config, mac dinh `block_source` |

## 10. Continuous learning va retrain

Service `continuous-learning` dieu phoi retrain:

```text
orchestration/continuous_learning.py
        -> pipeline/retrain_pipeline.py
        -> ml/training/train_cnn_lstm.py
```

Nguon du lieu retrain:

- MongoDB collection `predictions`
- MongoDB collection `detected_attacks`

Mac dinh chi nhan sample co:

- `label` thuoc `{0, 1}`
- `label_status` thuoc `confirmed_human` hoac `ground_truth`
- feature hop le theo schema

Sau khi retrain:

1. Tao parquet dataset trong `NIDS-RealTime-System/pipeline/artifacts/`.
2. Train candidate CNN-LSTM.
3. Luu candidate vao `NIDS-RealTime-System/ml/model_store/candidates/`.
4. So sanh `f1_macro` voi active model.
5. Neu candidate tot hon thi promote thanh active model.
6. Goi `/reload-model` de inference API nap model moi.

Luu y quan trong: neu chi co prediction tu model ma chua duoc human/ground truth xac nhan, retrain co the khong du dieu kien chay vi `require_ground_truth_for_retrain: true`.

## 11. File nen doc truoc khi sua code

- `NIDS-RealTime-System/docker/kafka-docker-compose.yml`
- `NIDS-RealTime-System/configs/system_config.yaml`
- `NIDS-RealTime-System/streaming/flink_job.py`
- `NIDS-RealTime-System/serving/api.py`
- `NIDS-RealTime-System/orchestration/async_inference_worker.py`
- `NIDS-RealTime-System/orchestration/prediction_consumer.py`
- `NIDS-RealTime-System/storage/decision_engine.py`
- `NIDS-RealTime-System/orchestration/continuous_learning.py`
- `NIDS-RealTime-System/pipeline/retrain_pipeline.py`
- `NIDS-RealTime-System/ml/training/train_cnn_lstm.py`
- `NIDS-RealTime-System/lab/sensor/service.py`
- `NIDS-RealTime-System/lab/attacker_service/app.py`

## 12. Dependencies

Python runtime app:

```text
NIDS-RealTime-System/requirements.runtime.txt
```

PyFlink runtime:

```text
NIDS-RealTime-System/requirements.flink.txt
```

Dashboard Node.js:

```text
NIDS-RealTime-System/dashboard/package.json
```

Root `requirements.txt` chu yeu phuc vu notebook/local analysis, khong phai dependency chinh cua Docker runtime.

## 13. Artifact sinh ra khi chay

- `NIDS-RealTime-System/ml/model_store/`: active va candidate model artifacts.
- `NIDS-RealTime-System/pipeline/artifacts/`: parquet retrain dataset.
- `NIDS-RealTime-System/data_lake/`: chi sinh ra neu bat data lake.
- `NIDS-RealTime-System/feature_store/offline/`: chi ghi file neu bat feature store.
- Docker volumes: Kafka, MongoDB, Elasticsearch, MLflow, gateway sensor logs.

## 14. Troubleshooting nhanh

Kiem tra container:

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml ps
```

Xem log service chinh:

```powershell
docker logs -f nids-inference-api
docker logs -f nids-flink-pipeline
docker logs -f nids-inference-worker
docker logs -f nids-prediction-consumer
docker logs -f nids-sensor
```

Kiem tra API model:

```powershell
Invoke-RestMethod http://127.0.0.1:8000/health
Invoke-RestMethod http://127.0.0.1:8000/metrics
```

Neu inference API bao thieu model/scaler, kiem tra cac seed artifact:

```text
Data/models/cnn_lstm_luflow.keras
Data/models/model_metadata.json
Data/processed_data/standard_scaler.joblib
```

Neu attack console khong tao duoc job, kiem tra:

```powershell
docker logs -f nids-attack-console
docker logs -f nids-attacker
docker logs -f nids-gateway
```
