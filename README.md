# NIDS Real-Time System Workspace

Workspace nay chua du an phat hien xam nhap mang thoi gian thuc dua tren Kafka, Flink, FastAPI, MongoDB, Redis, MLflow va dashboard Node.js. Ung dung chinh nam trong thu muc `NIDS-RealTime-System/`; cac thu muc `Data/` va `processed_data/` chua du lieu huan luyen, scaler va bootstrap artifacts cho model.

## 1. Tong quan nhanh

- Bai toan chinh: phat hien xam nhap mang trong luong su kien streaming.
- Model dang dung: 1 CNN-LSTM active model cho suy luan.
- Luong xu ly mac dinh:
  `traffic-producer -> flink-pipeline -> inference-worker -> inference-api -> prediction-consumer -> MongoDB/dashboard`.
- Retrain hien tai chi dung du lieu da gan nhan trong MongoDB, khong phu thuoc vao `data_lake/raw`.

## 2. Cau truc workspace

- `NIDS-RealTime-System/`: code nguon va docker compose cua he thong.
- `Data/`: du lieu goc, notebook EDA/preprocessing, va model bootstrap trong `Data/models/`.
- `processed_data/`: du lieu da xu ly, scaler, label mapping va cac artifact preprocessing.
- `.venv/`: moi truong Python cuc bo.
- `Tailieuthamkhao/`, `decuong.pdf`, `decuong.txt`: tai lieu tham khao/de cuong, khong nam trong runtime path chinh.

## 3. Kien truc dang chay

File entrypoint chinh:

- Compose: `NIDS-RealTime-System/docker/kafka-docker-compose.yml`
- App image: `NIDS-RealTime-System/Dockerfile.app`
- Flink image: `NIDS-RealTime-System/Dockerfile.flink`
- Config runtime: `NIDS-RealTime-System/configs/system_config.yaml`
- Env mau: `NIDS-RealTime-System/.env.example`

Service chinh trong Compose:

- `zookeeper`, `kafka`, `kafka-ui`
- `mongodb`, `redis`, `elasticsearch`, `mlflow`
- `flink-jobmanager`, `flink-taskmanager`
- `inference-api`
- `flink-pipeline`
- `inference-worker`
- `prediction-consumer`
- `traffic-producer`
- `continuous-learning`
- `dashboard`
- `kafka-init`

Cong mac dinh:

- Dashboard: `http://localhost:3000`
- Inference API: `http://localhost:8000`
- Kafka UI: `http://localhost:8080`
- Flink UI: `http://localhost:8081`
- MLflow: `http://localhost:5000`
- MongoDB: `localhost:27018`
- Elasticsearch: `http://localhost:9200`

## 4. Luong streaming

### 4.1 Nguon su kien

- `traffic-producer` chay `python -m ingestion.kafka_producer`.
- Ho tro 3 mode:
  - `fixed`: sinh traffic gia lap voi toc do co dinh.
  - `random`: sinh traffic gia lap voi toc do bien thien.
  - `historical_profile`: replay lai timing tu CSV/Parquet lich su.

### 4.2 Flink pipeline

- `streaming/flink_job.py` doc topic `network-traffic-raw`.
- Parse JSON, chuan hoa IP/protocol ve dang so, va tao feature payload.
- Cau hinh hien tai trong `system_config.yaml`:
  - `inference_topology: external_worker`
  - `inference_mode: api`
  - `parallelism: 4`
  - `use_window_aggregation: false`
- Nghia la hien tai Flink phat 1 feature record cho moi event, khong gom cua so truot.

### 4.3 Suy luan

- `orchestration/async_inference_worker.py` consume tu topic features.
- Worker goi `serving/api.py` thong qua HTTP `/predict`.
- `serving/api.py` load active model, scaler va metadata; neu active artifacts chua co thi se bootstrap tu seed artifacts.

### 4.4 Decision va luu tru

- `orchestration/prediction_consumer.py` consume prediction tu Kafka.
- `storage/decision_engine.py` ap dung nguong `attack_threshold` va `high_severity_threshold`.
- Kiem tra hien tai:
  - MongoDB: bat
  - Elasticsearch: tat
  - Data lake: tat
  - Feature store: tat
- Dashboard nhan push qua HTTP va Socket.IO de hien thi real-time.

## 5. Model va feature schema

- Chi co 1 model active duoc serve tai mot thoi diem.
- Trong luc retrain co the ton tai them 1 candidate model, nhung candidate chi de so sanh va promote.
- Kieu model: CNN-LSTM trong `ml/model/cnn_lstm.py`.
- Feature schema cau hinh hien tai: `full`.
- So feature hien tai: `15`.

Thu tu feature mac dinh:

```text
avg_ipt, bytes_in, bytes_out, dest_ip, dest_port, entropy,
num_pkts_in, num_pkts_out, proto, src_ip, src_port,
time_end, time_start, total_entropy, duration
```

Bootstrap artifacts ngoai repo:

- Model seed: `Data/models/cnn_lstm_luflow.keras`
- Metadata seed: `Data/models/model_metadata.json`
- Scaler seed: `processed_data/standard_scaler.joblib`

Active artifacts khi chay:

- `NIDS-RealTime-System/ml/model_store/active_model.keras`
- `NIDS-RealTime-System/ml/model_store/active_scaler.joblib`
- `NIDS-RealTime-System/ml/model_store/active_metadata.json`

## 6. Co che retrain

Retrain duoc dieu phoi boi `orchestration/continuous_learning.py`.

Nguyen tac hien tai:

- Chu ky kiem tra mac dinh: `30` phut.
- Dieu kien trigger mac dinh: it nhat `200` attack samples du dieu kien.
- Co bat/tat bang env:
  - `NIDS_ENABLE_RETRAIN=true|false`
- Dataset retrain duoc tao trong `pipeline/retrain_pipeline.py`.
- Nguon du lieu retrain: MongoDB collections `predictions` va `detected_attacks`.
- Pipeline chi nhan cac sample co `features` hop le va `label` thuoc `{0, 1}`.
- Mac dinh `require_ground_truth_for_retrain: true`, nen chi dung cac nhan:
  - `label_status in {confirmed_human, ground_truth}`
- Neu tat co nay, he thong co the nhan them auto-signature attack labels khi du confidence.

Sau khi retrain:

1. Tao parquet tam o `NIDS-RealTime-System/pipeline/artifacts/`.
2. Train candidate model trong `ml/training/train_cnn_lstm.py`.
3. Luu candidate model/scaler/metadata vao `NIDS-RealTime-System/ml/model_store/candidates/`.
4. So sanh `f1_macro` voi active model.
5. Neu tot hon thi promote candidate thanh active model.
6. Goi `/reload-model` de `inference-api` nap lai model moi.

Luu y:

- Retrain hien tai la retrain lai chinh CNN-LSTM model phuc vu suy luan xam nhap mang.
- Muon retrain co hieu qua, Mongo can co ca benign va attack samples da gan nhan.
- `store_normal_predictions: true` dang giup giu them mau benign vao Mongo.

## 7. Cach chay nhanh

Yeu cau toi thieu:

- Docker Desktop hoac Docker Engine + Docker Compose
- Bo nho du cho Kafka, Flink, TensorFlow, MongoDB, MLflow

Chay toan bo stack tu thu muc `DA2`:

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml up --build
```

Dung stack:

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml down
```

Neu muon xoa volume:

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml down -v
```

## 8. Cau hinh quan trong

Config logic nam o:

- `NIDS-RealTime-System/configs/system_config.yaml`
- `NIDS-RealTime-System/.env.example`

Bien moi truong quan trong:

- `NIDS_KAFKA_BOOTSTRAP`
- `NIDS_MONGODB_URI`
- `NIDS_INFERENCE_BASE_URL`
- `NIDS_MLFLOW_URI`
- `NIDS_ATTACK_THRESHOLD`
- `NIDS_ENABLE_RETRAIN`
- `NIDS_RETRAIN_INTERVAL_MINUTES`
- `NIDS_MIN_ATTACK_SAMPLES`
- `NIDS_MODEL_ACTIVE_PATH`
- `NIDS_MODEL_SCALER_PATH`
- `NIDS_MODEL_METADATA_PATH`
- `NIDS_MODEL_SEED_PATH`
- `NIDS_MODEL_SEED_SCALER_PATH`
- `NIDS_MODEL_SEED_METADATA_PATH`

File requirements dang duoc dung:

- `NIDS-RealTime-System/requirements.runtime.txt`: dependencies cho app services
- `NIDS-RealTime-System/requirements.flink.txt`: dependencies cho Flink Python driver

## 9. Thu muc/artifact sinh ra khi chay

- `NIDS-RealTime-System/ml/model_store/`: active va candidate model artifacts
- `NIDS-RealTime-System/pipeline/artifacts/`: parquet tam cho retrain
- `NIDS-RealTime-System/data_lake/`: chi sinh ra neu bat data lake
- `NIDS-RealTime-System/feature_store/offline/`: chi sinh ra neu bat feature store
- MongoDB volumes, Kafka volumes, Elasticsearch volumes, MLflow volume: do Docker quan ly

## 10. Ghi chu quan trong

- Dashboard khong commit `node_modules`; container tu `npm install` luc khoi dong.
- `requirements.txt` ben trong repo khong con la nguon build chinh; runtime da tach thanh 2 file requirements rieng.
- He thong hien duoc thiet ke uu tien Docker Compose. Chay tung service bang tay van duoc, nhung can tu set Kafka, Mongo, Redis, MLflow va bootstrap paths.
- Thu muc `Data/` va `processed_data/` la thanh phan quan trong cua workspace, vi compose dang mount truc tiep model/scaler seed tu day.

## 11. File code quan trong nen doc truoc

- `NIDS-RealTime-System/docker/kafka-docker-compose.yml`
- `NIDS-RealTime-System/configs/system_config.yaml`
- `NIDS-RealTime-System/streaming/flink_job.py`
- `NIDS-RealTime-System/serving/api.py`
- `NIDS-RealTime-System/orchestration/async_inference_worker.py`
- `NIDS-RealTime-System/orchestration/prediction_consumer.py`
- `NIDS-RealTime-System/orchestration/continuous_learning.py`
- `NIDS-RealTime-System/pipeline/retrain_pipeline.py`
- `NIDS-RealTime-System/ml/training/train_cnn_lstm.py`
- `NIDS-RealTime-System/storage/decision_engine.py`

README nay duoc viet lai dua tren code hien tai trong workspace, uu tien hanh vi runtime thuc te thay vi tai lieu cu.
