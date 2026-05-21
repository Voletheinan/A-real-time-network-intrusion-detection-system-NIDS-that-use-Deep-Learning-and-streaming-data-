# Hệ thống phát hiện xâm nhập mạng thời gian thực (NIDS) dùng Deep Learning và dữ liệu streaming

Repository này chứa một hệ thống phát hiện xâm nhập mạng theo thời gian thực, kết hợp Kafka, Flink, FastAPI, MongoDB và mô hình CNN-LSTM. Hệ thống có thể nhận traffic mô phỏng hoặc traffic HTTP thật trong lab, sinh feature stream, suy luận bằng mô hình học sâu, tạo incident và hiển thị kết quả trên dashboard realtime.

Mã nguồn runtime chính nằm trong thư mục `NIDS-RealTime-System/`.

## Demo

<p align="center">
  <a href="https://www.youtube.com/watch?v=eHg0vzqJ0tM">
    <img
      src="https://img.youtube.com/vi/eHg0vzqJ0tM/hqdefault.jpg"
      alt="Demo video of the real-time NIDS system"
      width="720"
    />
  </a>
</p>

<p align="center">
  <strong>Xem video demo trên YouTube:</strong>
  <a href="https://www.youtube.com/watch?v=eHg0vzqJ0tM">https://www.youtube.com/watch?v=eHg0vzqJ0tM</a>
</p>

- Bấm vào ảnh phía trên để mở video demo.
- Sơ đồ cơ chế hệ thống: [nids-system-mechanism-diagram.html](nids-system-mechanism-diagram.html)

## Tính năng chính

- Xử lý dữ liệu mạng theo thời gian thực qua pipeline Kafka -> Flink -> inference -> dashboard.
- Suy luận tấn công bằng mô hình CNN-LSTM phục vụ bài toán NIDS.
- Tạo incident và áp response policy theo mức độ nghiêm trọng.
- Dashboard realtime để theo dõi prediction, incident và protected assets.
- Lab demo với `gateway`, `sensor`, `attacker`, `attack-console`, `protected-web`.
- Hỗ trợ triển khai một máy hoặc nhiều máy cho mô hình `core`, `edge`, `attacker`.

## Kiến trúc tổng quát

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
Prediction consumer + DecisionEngine
        |
        +--> MongoDB
        +--> Dashboard
        +--> Security incidents
```

Luồng lab HTTP flood:

```text
attack-console -> attacker -> gateway -> protected-web
                              |
                              v
                            sensor
                              |
                              v
                      Kafka raw topic -> Flink -> Inference -> Dashboard
```

## Công nghệ sử dụng

| Thành phần | Công nghệ |
| --- | --- |
| Stream ingestion | Kafka, Zookeeper |
| Stream processing | Apache Flink |
| Model serving | FastAPI, TensorFlow/Keras |
| Storage | MongoDB, Redis, Elasticsearch |
| Dashboard | Node.js, Express, Pug, Socket.IO |
| Lab demo | Nginx, FastAPI attacker service |
| Containerization | Docker Compose |

## Cấu trúc repo

```text
.
|-- Data/
|-- docs/
|-- NIDS-RealTime-System/
|   |-- configs/
|   |-- dashboard/
|   |-- deploy/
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

## Yêu cầu trước khi chạy

- Docker Desktop hoặc Docker Engine + Docker Compose V2
- PowerShell trên Windows
- Git
- RAM khả dụng cho Docker nên từ 8 GB trở lên
- Dung lượng trống đủ cho Kafka, MongoDB, Elasticsearch, image Docker và artifact ML

Khuyến nghị thêm:

- Python 3.11 cho training hoặc debug cục bộ
- Node.js 20 cho dashboard khi chạy ngoài Docker

Lưu ý: nếu Docker Desktop hoặc bind mount trên Windows gặp lỗi do đường dẫn quá dài, có dấu hoặc có khoảng trắng, nên clone repo sang một đường dẫn ngắn hơn như `D:\nids`.

## Artifact bắt buộc

Stack Docker hiện tại cần các artifact bootstrap sau:

- `Data/models/cnn_lstm_luflow.keras`
- `Data/models/model_metadata.json`
- `Data/processed_data/standard_scaler.joblib`

Trong snapshot hiện tại của repo:

- Có `Data/models/cnn_lstm_luflow.keras`
- Có `Data/models/model_metadata.json`
- Không thấy `Data/processed_data/standard_scaler.joblib`

Nếu thiếu scaler seed, bạn có thể thay thế bằng active artifacts:

- `NIDS-RealTime-System/ml/model_store/active_model.keras`
- `NIDS-RealTime-System/ml/model_store/active_scaler.joblib`
- `NIDS-RealTime-System/ml/model_store/active_metadata.json`

## Chạy nhanh

### 1. Build Docker images

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml build
```

### 2. Khởi động stack lab/demo

```powershell
cd NIDS-RealTime-System/docker
.\phase3-up.ps1
```

### 3. Mở các giao diện chính

| Dịch vụ | URL |
| --- | --- |
| Dashboard | `http://127.0.0.1:3000/admin/dashboard` |
| Incidents | `http://127.0.0.1:3000/admin/incidents` |
| Protected Assets | `http://127.0.0.1:3000/admin/protected-assets` |
| Attack Console | `http://127.0.0.1:3001` |
| Protected Web qua gateway | `http://127.0.0.1:8088` |
| Inference API docs | `http://127.0.0.1:8000/docs` |
| Kafka UI | `http://127.0.0.1:8080` |
| Flink UI | `http://127.0.0.1:8081` |
| MLflow | `http://127.0.0.1:5000` |

### 4. Chạy bài test demo

```powershell
.\phase3-verify.ps1
```

Script này sẽ tạo một job `http_flood`, đợi pipeline xử lý và lấy log từ các service chính để kiểm tra nhanh toàn bộ luồng demo.

## Các chế độ chạy

- `Lab/demo mode`: dùng `NIDS-RealTime-System/docker/phase3-up.ps1` để chạy luồng `gateway -> sensor -> Kafka -> inference -> dashboard`.
- `Full compose mode`: dùng `docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml up --build` để chạy toàn bộ stack, gồm cả `traffic-producer` và `continuous-learning`.
- `Multi-machine mode`: dùng generator trong `NIDS-RealTime-System/deploy/multi_machine/` để tách vai trò `core`, `edge`, `attacker`.

## Cấu hình mặc định đáng chú ý

- `configs/system_config.yaml` đang để `model.feature_schema: full` và `model.expected_num_features: 15`.
- `flink.inference_topology` đang để `external_worker`, tức là Flink chỉ sinh feature, còn suy luận do `inference-worker` đảm nhiệm.
- `flink.use_window_aggregation` đang để `false`, nên pipeline mặc định phát feature theo từng event.
- `storage.enable_mongo` đang bật, còn Elasticsearch, data lake và feature store đang tắt theo cấu hình mặc định.

## Thành phần chính trong mã nguồn

| Thành phần | Vai trò |
| --- | --- |
| `ingestion/` | Sinh traffic mô phỏng hoặc replay dữ liệu lịch sử |
| `streaming/flink_job.py` | Tạo feature stream từ raw Kafka topic |
| `serving/api.py` | FastAPI model server với các endpoint `/predict`, `/reload-model`, `/metrics` |
| `orchestration/async_inference_worker.py` | Đọc feature topic và gọi inference API đồng thời |
| `orchestration/prediction_consumer.py` | Chạy `DecisionEngine`, ghi MongoDB và đồng bộ dashboard |
| `storage/decision_engine.py` | Phân mức severity, tạo incident và áp response policy |
| `dashboard/` | Dashboard Node.js + Express + Pug + Socket.IO |
| `lab/` | Protected web, gateway, sensor, attacker, attack console |
| `pipeline/retrain_pipeline.py` | Tạo dữ liệu retrain từ MongoDB và kích hoạt training |

## Quy trình demo khuyến nghị

1. Build image bằng Docker Compose.
2. Chạy `phase3-up.ps1`.
3. Mở dashboard và attack console.
4. Chạy `phase3-verify.ps1` hoặc tạo attack job thủ công.
5. Theo dõi log `nids-sensor`, `nids-inference-worker`, `nids-prediction-consumer`.
6. Mở trang `admin/incidents` để trình bày incident và response policy.

## Tài liệu chi tiết

- [docs/INSTALL.md](docs/INSTALL.md): hướng dẫn cài đặt và kiểm tra môi trường.
- [docs/USAGE.md](docs/USAGE.md): cách chạy, verify, tạo traffic tấn công, kiểm tra log và dừng hệ thống.
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md): kiến trúc hệ thống, service, topic Kafka, MongoDB collections và luồng dữ liệu.
- [docs/MODEL_TRAINING.md](docs/MODEL_TRAINING.md): huấn luyện, retrain, artifact active/seed và reload model.
- [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md): lỗi thường gặp và cách xử lý.
- [NIDS-RealTime-System/deploy/multi_machine/README.md](NIDS-RealTime-System/deploy/multi_machine/README.md): hướng dẫn triển khai nhiều máy.
- [multi-machine-hotspot-setup.md](multi-machine-hotspot-setup.md): hướng dẫn hotspot/multi-machine ở mức thao tác.
- [attack-system.md](attack-system.md): mô tả logic khối attack, lab và protected assets.

## License

Dự án được phát hành theo giấy phép [MIT](LICENSE).
