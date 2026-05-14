# Hệ thống NIDS thời gian thực dùng Deep Learning và dữ liệu streaming

Repository này chứa một hệ thống phát hiện xâm nhập mạng theo thời gian thực, kết hợp pipeline streaming với mô hình Deep Learning. Hệ thống nhận traffic mạng, biến đổi thành đặc trưng, dự đoán nguy cơ tấn công bằng mô hình CNN-LSTM, áp dụng chính sách phản ứng tự động, lưu dữ liệu vào MongoDB và hiển thị kết quả trên dashboard quản trị.

Mã nguồn runtime chính nằm trong thư mục `NIDS-RealTime-System/`.

## 1. Tổng quan hệ thống

Mục tiêu của hệ thống là mô phỏng một kiến trúc NIDS hiện đại có khả năng xử lý dữ liệu liên tục:

- Thu thập traffic mạng từ producer giả lập hoặc sensor trong môi trường lab.
- Đẩy sự kiện traffic vào Kafka để xử lý streaming.
- Dùng Flink để chuẩn hóa và tạo feature vector.
- Gọi FastAPI inference service để dự đoán bằng mô hình CNN-LSTM.
- Đưa kết quả dự đoán vào Decision Engine để phân loại mức độ nguy hiểm.
- Tạo incident nếu traffic tấn công trúng protected asset.
- Tự động áp dụng policy đối với incident critical.
- Hiển thị prediction, alert, incident và asset trên dashboard Node.js.
- Lưu prediction, detected attack và incident vào MongoDB để phục vụ báo cáo và retrain.

Luồng xử lý mặc định:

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

## 2. Kiến trúc runtime

Hệ thống được chia thành bốn lớp chính.

| Lớp | Thành phần | Vai trò |
| --- | --- | --- |
| Thu thập dữ liệu | `traffic-producer`, `sensor`, `gateway`, `attacker`, `attack-console` | Sinh traffic giả lập hoặc tạo traffic HTTP flood trong lab |
| Streaming | Kafka, Flink | Nhận raw event, tạo feature, truyền dữ liệu giữa các service |
| AI inference | `inference-worker`, `inference-api`, mô hình CNN-LSTM | Chuẩn hóa feature, gọi model, trả về attack score và nhãn dự đoán |
| Quyết định và hiển thị | `prediction-consumer`, `DecisionEngine`, MongoDB, dashboard | Tính severity, tạo incident, áp dụng policy, lưu dữ liệu và hiển thị realtime |

Trong môi trường demo, hệ thống có thêm lab HTTP flood:

```text
attack-console -> attacker -> gateway -> protected-web
                              |
                              v
                         sensor đọc log
                              |
                              v
                         Kafka raw topic
```

## 3. Công nghệ sử dụng

| Nhóm | Công nghệ |
| --- | --- |
| Streaming | Apache Kafka, Apache Flink |
| AI/ML | TensorFlow/Keras, CNN-LSTM, scikit-learn scaler |
| API | FastAPI |
| Dashboard | Node.js, Express, Pug, Socket.IO |
| Lưu trữ | MongoDB, Redis, Elasticsearch, MLflow |
| Triển khai local | Docker Compose |
| Lab demo | Nginx gateway, protected web, attacker service, sensor service |

Một số thành phần như Elasticsearch, Redis, MLflow, feature store và data lake đã có cấu trúc trong compose/code, nhưng không phải tất cả đều là luồng bắt buộc trong demo mặc định.

## 4. Cấu trúc thư mục quan trọng

| Thư mục/file | Vai trò |
| --- | --- |
| `NIDS-RealTime-System/ingestion/` | Producer Kafka, simulator, replay dữ liệu lịch sử |
| `NIDS-RealTime-System/streaming/` | PyFlink job đọc raw topic và tạo feature |
| `NIDS-RealTime-System/serving/` | FastAPI model server, endpoint `/predict`, `/reload-model`, `/metrics` |
| `NIDS-RealTime-System/orchestration/` | Inference worker, prediction consumer, continuous learning |
| `NIDS-RealTime-System/storage/` | Mongo connector, Decision Engine, Elasticsearch, data lake, feature store |
| `NIDS-RealTime-System/ml/` | Model CNN-LSTM, feature schema, inference artifact, training code |
| `NIDS-RealTime-System/pipeline/` | Retrain pipeline và dataset artifact sinh ra khi retrain |
| `NIDS-RealTime-System/lab/` | Protected web, gateway, sensor, attacker, attack console |
| `NIDS-RealTime-System/configs/` | File cấu hình hệ thống |
| `NIDS-RealTime-System/docker/` | Docker Compose và script chạy nhanh |
| `reporting/` | Script/tài nguyên phục vụ báo cáo đánh giá |

Compose chính nằm tại:

```text
NIDS-RealTime-System/docker/kafka-docker-compose.yml
```

## 5. Các URL mặc định

| Màn hình/dịch vụ | URL |
| --- | --- |
| Dashboard tổng quan | `http://localhost:3000/admin/dashboard` |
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

## 6. Hướng dẫn chạy hệ thống

### 6.1 Yêu cầu trước khi chạy

Cần cài sẵn:

- Docker Desktop.
- Docker Compose.
- PowerShell trên Windows.
- Tối thiểu khoảng 8 GB RAM cấp cho Docker Desktop nếu muốn chạy đủ Kafka, Flink, MongoDB, model API và dashboard.

Kiểm tra Docker:

```powershell
docker version
docker compose version
```

Nếu máy đang dùng các cổng `3000`, `3001`, `5000`, `8000`, `8080`, `8081`, `8088`, `9092`, `9200`, `27018`, hãy tắt service đang chiếm cổng trước khi chạy.

### 6.2 Chạy toàn bộ hệ thống

Chạy từ thư mục gốc `DA2`:

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml up --build
```

Nếu muốn chạy nền:

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml up -d --build
```

Kiểm tra trạng thái container:

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml ps
```

Khi các service chính ở trạng thái `running` hoặc `healthy`, mở dashboard tại:

```text
http://localhost:3000/admin/dashboard
```

### 6.3 Chạy nhanh môi trường lab/demo

Nếu chỉ cần demo luồng HTTP flood qua gateway:

```powershell
cd NIDS-RealTime-System/docker
.\phase3-up.ps1
```

Script này khởi động nhóm service cần cho demo:

- Kafka, MongoDB, dashboard.
- Inference API, Flink pipeline, inference worker, prediction consumer.
- Protected web, gateway, sensor, attacker, attack console.

Lưu ý: `phase3-up.ps1` chỉ chạy service, không build image. Nếu mới clone repo hoặc vừa sửa Dockerfile/dependency, build trước:

```powershell
cd ..\..
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml build
cd NIDS-RealTime-System/docker
.\phase3-up.ps1
```

### 6.4 Tạo traffic tấn công để kiểm tra

Cách nhanh nhất là dùng script verify:

```powershell
cd NIDS-RealTime-System/docker
.\phase3-verify.ps1
```

Hoặc tạo attack job bằng API:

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

Sau khi tạo attack, kiểm tra:

- `http://localhost:3000/admin/dashboard`: prediction và alert realtime.
- `http://localhost:3000/admin/incidents`: incident và policy automation.
- `docker logs -f nids-sensor`: sensor publish flow từ gateway log.
- `docker logs -f nids-prediction-consumer`: Decision Engine tạo decision/incident.

### 6.5 Dừng hệ thống

Dừng stack nhưng giữ volume dữ liệu:

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml down
```

Dừng stack và xóa volume:

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml down -v
```

Lệnh `down -v` sẽ xóa dữ liệu Kafka, MongoDB, Elasticsearch và MLflow đã sinh trong lần chạy trước.

## 7. Các service chính trong Docker Compose

| Service | Vai trò |
| --- | --- |
| `nids-kafka` | Kafka broker |
| `nids-kafka-ui` | Giao diện xem topic Kafka |
| `nids-flink-jobmanager`, `nids-flink-taskmanager` | Runtime Flink |
| `nids-flink-pipeline` | Job tạo feature từ raw event |
| `nids-inference-api` | FastAPI phục vụ model CNN-LSTM |
| `nids-inference-worker` | Đọc feature topic và gọi inference API |
| `nids-prediction-consumer` | Đọc prediction topic, chạy Decision Engine |
| `nids-dashboard` | Dashboard quản trị realtime |
| `nids-mongodb` | Lưu prediction, attack, incident, asset |
| `nids-protected-web` | Web mục tiêu trong lab |
| `nids-gateway` | Gateway Nginx public ra host |
| `nids-sensor` | Đọc log gateway và publish raw flow |
| `nids-attacker` | Service gửi traffic tấn công |
| `nids-attack-console` | UI/API tạo attack job |

## 8. Model và feature schema

Model đang dùng là CNN-LSTM trong:

```text
NIDS-RealTime-System/ml/model/cnn_lstm.py
```

Inference API load active artifact từ:

```text
NIDS-RealTime-System/ml/model_store/active_model.keras
NIDS-RealTime-System/ml/model_store/active_scaler.joblib
NIDS-RealTime-System/ml/model_store/active_metadata.json
```

Nếu active artifact chưa tồn tại, hệ thống bootstrap từ seed artifact:

```text
Data/models/cnn_lstm_luflow.keras
Data/models/model_metadata.json
Data/processed_data/standard_scaler.joblib
```

Schema feature mặc định có 15 cột:

```text
avg_ipt, bytes_in, bytes_out, dest_ip, dest_port, entropy,
num_pkts_in, num_pkts_out, proto, src_ip, src_port,
time_end, time_start, total_entropy, duration
```

## 9. Decision Engine và chính sách incident

`prediction-consumer` đọc kết quả từ topic `network-traffic-predictions`, sau đó gọi `DecisionEngine` để:

1. Tính severity từ `attack_score`.
2. Xác định response mode.
3. Lưu prediction/attack vào MongoDB.
4. Tạo security incident nếu attack trúng protected asset.
5. Tự động ghi nhận action theo policy đối với incident critical.
6. Đẩy dữ liệu mới sang dashboard.

Chính sách mặc định:

| Severity | Điều kiện | Hành động |
| --- | --- | --- |
| `normal` | `score < 0.55` | Baseline monitoring |
| `low` | `score >= 0.55` | Chỉ ghi nhận telemetry, không tạo incident |
| `medium` | `score >= 0.75` | Đưa lên dashboard monitoring |
| `high` | `score >= 0.90` | Escalate và gửi admin notification |
| `critical` | `score >= 0.95` | Tự động mitigation theo config, mặc định `block_source` |

Cấu hình policy nằm trong:

```text
NIDS-RealTime-System/configs/system_config.yaml
```

Các giá trị quan trọng:

```yaml
decision_engine:
  low_severity_threshold: 0.55
  attack_threshold: 0.75
  high_severity_threshold: 0.9
  critical_severity_threshold: 0.95
  critical_auto_action: block_source
```

## 10. Continuous learning và retrain

Service `continuous-learning` điều phối retrain theo luồng:

```text
orchestration/continuous_learning.py
        -> pipeline/retrain_pipeline.py
        -> ml/training/train_cnn_lstm.py
```

Nguồn dữ liệu retrain:

- MongoDB collection `predictions`.
- MongoDB collection `detected_attacks`.

Mặc định pipeline ưu tiên sample có nhãn tin cậy:

- `label` thuộc `{0, 1}`.
- `label_status` là `confirmed_human` hoặc `ground_truth`.
- Feature hợp lệ theo schema.

Sau khi retrain, hệ thống tạo candidate model, so sánh metric với active model và promote candidate nếu tốt hơn.

## 11. Lệnh vận hành thường dùng

Xem log:

```powershell
docker logs -f nids-dashboard
docker logs -f nids-inference-api
docker logs -f nids-flink-pipeline
docker logs -f nids-inference-worker
docker logs -f nids-prediction-consumer
docker logs -f nids-sensor
```

Kiểm tra API:

```powershell
Invoke-RestMethod http://127.0.0.1:8000/health
Invoke-RestMethod http://127.0.0.1:8000/metrics
Invoke-RestMethod http://127.0.0.1:3000/api/stats
```

Restart riêng dashboard sau khi sửa Pug/JS/CSS:

```powershell
docker restart nids-dashboard
```

Restart riêng inference API sau khi thay model artifact:

```powershell
docker restart nids-inference-api
```

## 12. Troubleshooting nhanh

Nếu dashboard không cập nhật:

- Kiểm tra `nids-dashboard` có healthy không.
- Kiểm tra `nids-prediction-consumer` có log `Decision made` không.
- Kiểm tra MongoDB có chạy không.

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml ps
docker logs -f nids-dashboard
docker logs -f nids-prediction-consumer
```

Nếu inference API báo thiếu model/scaler, kiểm tra seed artifact:

```text
Data/models/cnn_lstm_luflow.keras
Data/models/model_metadata.json
Data/processed_data/standard_scaler.joblib
```

Nếu attack console không tạo được job:

```powershell
docker logs -f nids-attack-console
docker logs -f nids-attacker
docker logs -f nids-gateway
```

Nếu sensor không publish flow:

```powershell
docker logs -f nids-sensor
docker logs -f nids-gateway
```

## 13. File nên đọc khi phát triển tiếp

- `NIDS-RealTime-System/docker/kafka-docker-compose.yml`
- `NIDS-RealTime-System/configs/system_config.yaml`
- `NIDS-RealTime-System/streaming/flink_job.py`
- `NIDS-RealTime-System/serving/api.py`
- `NIDS-RealTime-System/orchestration/async_inference_worker.py`
- `NIDS-RealTime-System/orchestration/prediction_consumer.py`
- `NIDS-RealTime-System/storage/decision_engine.py`
- `NIDS-RealTime-System/lab/sensor/service.py`
- `NIDS-RealTime-System/lab/attacker_service/app.py`
- `NIDS-RealTime-System/dashboard/index.js`

## 14. Artifact sinh ra khi chạy

Các thư mục/file sau có thể được sinh ra trong quá trình chạy:

- `NIDS-RealTime-System/ml/model_store/`: active và candidate model.
- `NIDS-RealTime-System/pipeline/artifacts/`: parquet dataset cho retrain.
- `NIDS-RealTime-System/data_lake/`: chỉ có dữ liệu nếu bật data lake.
- `NIDS-RealTime-System/feature_store/offline/`: chỉ có dữ liệu nếu bật feature store.
- Docker volumes của Kafka, MongoDB, Elasticsearch, MLflow và gateway sensor logs.

Không nên commit các artifact runtime lớn nếu chúng chỉ là dữ liệu sinh ra khi chạy demo.
