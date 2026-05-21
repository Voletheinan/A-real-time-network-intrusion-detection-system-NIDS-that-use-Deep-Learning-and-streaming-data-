# Hệ thống NIDS thời gian thực dùng Deep Learning và dữ liệu streaming

Repository này chứa một hệ thống phát hiện xâm nhập mạng theo thời gian thực, kết hợp Kafka, Flink, FastAPI, MongoDB và mô hình CNN-LSTM. Hệ thống có thể nhận traffic mô phỏng hoặc traffic HTTP thật trong lab, sinh feature stream, suy luận bằng mô hình học sâu, tạo incident và hiển thị kết quả trên dashboard realtime.

Mã nguồn runtime chính nằm trong thư mục `NIDS-RealTime-System/`.

## Chạy nhanh

1. Chuẩn bị đủ model artifacts:
   - `Data/models/cnn_lstm_luflow.keras`
   - `Data/models/model_metadata.json`
   - `Data/processed_data/standard_scaler.joblib`

2. Build các image:

   ```powershell
   docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml build
   ```

3. Khởi động stack lab/demo:

   ```powershell
   cd NIDS-RealTime-System/docker
   .\phase3-up.ps1
   ```

4. Mở các màn hình chính:
   - Dashboard: `http://127.0.0.1:3000/admin/dashboard`
   - Incidents: `http://127.0.0.1:3000/admin/incidents`
   - Protected Assets: `http://127.0.0.1:3000/admin/protected-assets`
   - Attack Console: `http://127.0.0.1:3001`
   - Protected Web qua gateway: `http://127.0.0.1:8088`

5. Chạy bài test demo:

   ```powershell
   .\phase3-verify.ps1
   ```

Lưu ý quan trọng: snapshot hiện tại của repo có `Data/models/cnn_lstm_luflow.keras` và `Data/models/model_metadata.json`, nhưng không thấy `Data/processed_data/standard_scaler.joblib`. Nếu thiếu file này, `inference-api` sẽ không bootstrap được seed scaler trong lần chạy đầu tiên. Xem chi tiết ở [docs/INSTALL.md](docs/INSTALL.md) và [docs/MODEL_TRAINING.md](docs/MODEL_TRAINING.md).

## Các chế độ chạy

- `Lab/demo mode`: dùng `NIDS-RealTime-System/docker/phase3-up.ps1` để chạy luồng gateway -> sensor -> Kafka -> inference -> dashboard.
- `Full compose mode`: dùng `docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml up --build` để chạy toàn bộ stack, gồm cả `traffic-producer` và `continuous-learning`.
- `Multi-machine mode`: dùng generator trong `NIDS-RealTime-System/deploy/multi_machine/` để tách vai trò `core`, `edge`, `attacker`.

## Tài liệu

- [docs/INSTALL.md](docs/INSTALL.md): cài đặt Docker, Python, Node.js, artifact bắt buộc, kiểm tra môi trường.
- [docs/USAGE.md](docs/USAGE.md): cách chạy, verify, sinh traffic tấn công, kiểm tra log, dừng hệ thống.
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md): kiến trúc hệ thống, topic Kafka, service, luồng dữ liệu, collection MongoDB.
- [docs/MODEL_TRAINING.md](docs/MODEL_TRAINING.md): huấn luyện, retrain, artifact active/seed, reload model.
- [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md): các lỗi thường gặp và cách xử lý.
- [NIDS-RealTime-System/deploy/multi_machine/README.md](NIDS-RealTime-System/deploy/multi_machine/README.md): hướng dẫn triển khai nhiều máy.
- [multi-machine-hotspot-setup.md](multi-machine-hotspot-setup.md): hướng dẫn hotspot/multi-machine ở mức thao tác.
- [attack-system.md](attack-system.md): mô tả logic khối attack/lab/protected assets.

## Kiến trúc tóm tắt

```text
Traffic producer / Lab sensor
        |
        v
Kafka topic: network-traffic-raw
        |
        v
Flink feature pipeline
        |
        v
Kafka topic: network-traffic-features
        |
        v
Async inference worker
        |
        v
FastAPI inference API /predict
        |
        v
Kafka topic: network-traffic-predictions
        |
        v
Prediction consumer + Decision Engine
        |
        +--> MongoDB
        +--> Dashboard
        +--> Security incidents
```

Trong lab HTTP flood, luồng demo là:

```text
attack-console -> attacker -> gateway -> protected-web
                              |
                              v
                            sensor
                              |
                              v
                      Kafka raw topic -> Flink -> Inference -> Dashboard
```

## Thành phần chính

| Thành phần | Vai trò |
| --- | --- |
| `ingestion/` | Sinh traffic mô phỏng hoặc replay dữ liệu lịch sử |
| `streaming/flink_job.py` | Tạo feature stream từ raw Kafka topic |
| `serving/api.py` | FastAPI model server, có `/predict`, `/reload-model`, `/metrics` |
| `orchestration/async_inference_worker.py` | Đọc feature topic và gọi inference API đồng thời |
| `orchestration/prediction_consumer.py` | Chạy `DecisionEngine`, ghi MongoDB, đẩy dashboard |
| `storage/decision_engine.py` | Phân mức severity, tạo incident, gán response policy |
| `dashboard/` | Dashboard Node.js + Express + Pug + Socket.IO |
| `lab/` | Protected web, gateway, sensor, attacker, attack console |
| `pipeline/retrain_pipeline.py` | Tạo dữ liệu retrain từ MongoDB và gọi training |

## URL mặc định

| Dịch vụ | URL |
| --- | --- |
| Dashboard | `http://localhost:3000/admin/dashboard` |
| Security incidents | `http://localhost:3000/admin/incidents` |
| Protected assets | `http://localhost:3000/admin/protected-assets` |
| Attack console | `http://localhost:3001` |
| Protected web | `http://localhost:8088` |
| Inference API | `http://localhost:8000` |
| Kafka UI | `http://localhost:8080` |
| Flink UI | `http://localhost:8081` |
| MLflow | `http://localhost:5000` |
| MongoDB | `localhost:27018` |
| Elasticsearch | `http://localhost:9200` |

## Cấu trúc repo

```text
.
|-- Data/
|-- NIDS-RealTime-System/
|   |-- configs/
|   |-- dashboard/
|   |-- docker/
|   |-- ingestion/
|   |-- lab/
|   |-- ml/
|   |-- orchestration/
|   |-- pipeline/
|   |-- serving/
|   |-- storage/
|   `-- streaming/
|-- reporting/
|-- attack-system.md
|-- multi-machine-hotspot-setup.md
`-- nids-system-mechanism-diagram.html
```

## Ghi chú cấu hình quan trọng

- `configs/system_config.yaml` đang để `model.feature_schema: full`, nên payload mặc định tới `/predict` phải có đủ 15 feature.
- `flink.use_window_aggregation` đang để `false`, nên pipeline mặc định phát feature theo từng event thay vì sliding window.
- `flink.inference_topology` đang để `external_worker`, nên Flink chỉ sinh feature, còn suy luận do `inference-worker` đảm nhiệm.
- `storage.enable_mongo` đang bật, còn Elasticsearch, data lake, feature store đang tắt theo cấu hình mặc định.
- `ml/model_store/` chưa có sẵn trong snapshot này; thư mục và active artifacts sẽ được tạo khi bootstrap thành công hoặc sau khi training/promote model.
