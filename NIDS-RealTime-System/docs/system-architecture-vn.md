# Kien Truc He Thong NIDS Real-Time

## 1. Muc tieu he thong

He thong NIDS Real-Time duoc xay dung de:

- Phat hien tan cong mang theo thoi gian thuc.
- Xu ly dong du lieu lon theo kieu event-driven.
- Luu tru su kien de truy vet, thong ke va retrain model.
- Tu dong cai thien model theo vong lap continuous learning.
- Truc quan hoa canh bao tren dashboard.

## 2. Tong quan kien truc

```text
Data Source/Simulator
        |
        v
Kafka (network-traffic-raw)
        |
        v
Flink Streaming Job (parse + window + feature)
        |
        v
FastAPI Inference (CNN-LSTM)
        |
        v
Kafka (network-traffic-predictions)
        |
        v
Prediction Consumer + Decision Engine
   |            |              |
   |            |              +--> Elasticsearch (search/analytics)
   |            +------------------> MongoDB (alerts/predictions)
   +-------------------------------> Data Lake + Feature Store
                                      |
                                      v
                              Spark Retrain Pipeline
                                      |
                                      v
                               MLflow Registry
                                      |
                                      v
                              Reload Inference API
```

## 3. Vai tro tung phan trong he thong

| Thanh phan | Nhiem vu chinh | Tac dung trong kien truc | Cong nghe su dung |
|---|---|---|---|
| `configs/` | Quan ly cau hinh tap trung (`system_config.yaml`, `settings.py`) | Dong bo tham so giua ingestion, stream, inference, storage, retrain | YAML, Python |
| `ingestion/` | Tao du lieu gia lap va day event vao Kafka | Khoi tao dong traffic de he thong xu ly lien tuc | Python, kafka-python/confluent-kafka |
| `streaming/flink_job.py` | Tieu thu raw events, xu ly stream/window, tao feature, goi inference API | Lop stream processing trung tam, bien dong du lieu thanh input cho model | Apache Flink (PyFlink), Kafka |
| `serving/api.py` | Cung cap endpoint `predict`, `health`, reload model | Dich vu suy luan real-time, tao prediction cho moi su kien/goi feature | FastAPI, Uvicorn, TensorFlow/Keras |
| `orchestration/prediction_consumer.py` | Doc prediction tu Kafka va day vao decision engine/dashboard | Cau noi giua model output va nghiep vu canh bao | Python, Kafka |
| `storage/decision_engine.py` | Danh gia muc do nguy hiem theo threshold | Chuyen xac suat model thanh hanh dong canh bao | Rule-based logic |
| `storage/mongo_connector.py` | Ghi du lieu attack/prediction | Luu lich su va phuc vu thong ke truy vet | MongoDB |
| `storage/elasticsearch_connector.py` | Index su kien | Tim kiem nhanh, phan tich log su kien | Elasticsearch |
| `storage/data_lake.py` | Luu parquet raw/features/attacks | Nguon du lieu offline cho phan tich va retrain | Parquet, filesystem data lake |
| `storage/feature_store.py` | Quan ly feature online/offline | Tai su dung feature cho serving/training, giam lech online-offline | Redis, Parquet |
| `pipeline/retrain_pipeline.py` | Tao dataset retrain va huan luyen model moi | Tu dong cap nhat model theo du lieu moi | PySpark, scikit-learn, TensorFlow |
| `ml/training/` | Huan luyen CNN-LSTM, log metric/artifact | Nhan model candidate phuc vu so sanh va promote | TensorFlow/Keras, MLflow |
| `ml/model_store/` | Luu active model, scaler, metadata, candidate | Quan ly version model dang phuc vu va model du phong | Filesystem artifacts |
| `orchestration/continuous_learning.py` | Giam sat dieu kien retrain, promote model, kich reload API | Vong lap tu hoc lien tuc, nang cao chat luong theo thoi gian | Python orchestration, MLflow |
| `dashboard/` | Hien thi monitoring va canh bao theo thoi gian thuc | Giao dien cho van hanh va giam sat SOC | Node.js, Express, Pug, Socket.IO |
| `docker/kafka-docker-compose.yml` | Dung cac service ha tang va app stack | Chuan hoa moi truong local/dev, de khoi dong end-to-end | Docker, Docker Compose |

## 4. Luong xu ly real-time (online path)

1. `ingestion/kafka_producer.py` dua su kien mang vao topic `network-traffic-raw`.
2. `streaming/flink_job.py` consume event, xu ly window, tao bo feature.
3. Flink goi `serving/api.py` de nhan nhan model (class/probability/severity).
4. Ket qua duoc dua vao `network-traffic-predictions`.
5. `orchestration/prediction_consumer.py` consume ket qua va goi `decision_engine`.
6. Decision engine luu su kien vao MongoDB, Elasticsearch, Data Lake va Feature Store.
7. Dashboard lay du lieu/stream su kien de cap nhat bieu do va canh bao.

Tac dung: dam bao phat hien nhanh, co kha nang mo rong, de truy vet sau su co.

Luu y quan trong o buoc 3:

- Neu moi ban tin deu goi HTTP API inference, do tre tong se tang nhanh khi luu luong cao.
- Day la diem de gay that co chai (high latency va backpressure trong Flink).

Huong toi uu de trien khai thuc te:

1. Uu tien `Model Embedded`: nhung model vao Flink TaskManager (khi model vua phai, RAM/CPU dap ung).
2. Neu model nang: dung `Inference Service` rieng nhung goi theo micro-batch/asynchronous thay vi tung ban tin.
3. Co co che fallback: API down thi day qua error topic va canh bao van hanh.

## 5. Luong continuous learning (offline + online)

1. `continuous_learning.py` theo doi so luong/tinh chat mau tan cong moi.
2. Data Labeling/Ground Truth: xac dinh nhan dung cho du lieu moi truoc khi retrain.
3. Khi dat nguong, goi `pipeline/retrain_pipeline.py` de tao bo du lieu retrain.
4. Model candidate duoc train va log len MLflow (metric, artifact, metadata).
5. Neu model moi tot hon active model (theo metric), he thong promote model.
6. Inference API reload model moi ma khong can thay doi luong stream.

Tac dung: model duoc cap nhat theo data moi, giam model drift theo thoi gian.

Chi tiet buoc Data Labeling/Ground Truth:

- Human-in-the-loop: analyst xac nhan mot phan alert quan trong (mau dai dien).
- Automatic labeling: doi chieu signature/rule co san (IDS rules, IOC, blacklist, behavioral rule).
- Chi dua mau da gan nhan vao retrain de tranh hoc sai (label noise).
- Luu nguon nhan, do tin cay, va thoi diem gan nhan de audit ve sau.

## 6. Cong nghe su dung theo tung lop

| Lop | Cong nghe |
|---|---|
| Ngon ngu chinh | Python, JavaScript (Node.js) |
| Streaming/Event Bus | Apache Kafka, Apache Flink (PyFlink), Zookeeper |
| ML/AI | TensorFlow, Keras, scikit-learn, imbalanced-learn |
| Inference Service | FastAPI, Uvicorn, Pydantic |
| Data Processing/Retrain | PySpark, Pandas, NumPy, PyArrow |
| Model Tracking/Registry | MLflow |
| Luu tru online | MongoDB, Redis |
| Tim kiem/phan tich su kien | Elasticsearch |
| Data Lake/Offline Store | Parquet (filesystem) |
| Dashboard/UI | Express, Pug, Socket.IO, Bootstrap ecosystem |
| Van hanh/ha tang | Docker, Docker Compose, Kafka UI |

## 7. Cac topic va du lieu chinh

- `network-traffic-raw`: du lieu mang dau vao.
- `network-traffic-features`: du lieu da feature engineering.
- `network-traffic-predictions`: ket qua du doan cua model.
- `network-traffic-errors`: su kien loi trong pipeline.
- `network-traffic-alerts`: canh bao bao mat.
- `network-model-retrain`: su kien kich hoat/quan ly retrain.

## 8. Gia tri kien truc mang lai

- Tach lop ro rang (ingestion -> stream -> inference -> decision -> storage -> retrain).
- Dap ung dong thoi yeu cau real-time va hoc lien tuc.
- De scale theo tung thanh phan (Kafka partition, Flink task slots, service replicas).
- De bao tri vi tung module co trach nhiem doc lap, cau hinh tap trung.

Dieu kien de kien truc van hanh on dinh:

- Online path phai tranh goi blocking per-event den inference API.
- Offline path phai co ground truth ro rang truoc retrain.

## 9. File/thu muc can xem nhanh khi onboarding

- `configs/system_config.yaml`
- `streaming/flink_job.py`
- `serving/api.py`
- `orchestration/prediction_consumer.py`
- `orchestration/continuous_learning.py`
- `pipeline/retrain_pipeline.py`
- `storage/decision_engine.py`
- `docker/kafka-docker-compose.yml`