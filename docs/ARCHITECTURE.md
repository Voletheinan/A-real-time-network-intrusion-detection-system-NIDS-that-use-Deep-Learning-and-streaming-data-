# Kiến trúc hệ thống

Tài liệu này mô tả kiến trúc đang được triển khai thực tế trong code, bao gồm luồng dữ liệu, service, topic Kafka, collection MongoDB và các lựa chọn cấu hình quan trọng.

## 1. Luồng dữ liệu chính

```text
Traffic producer hoặc lab sensor
        |
        v
Kafka topic: network-traffic-raw
        |
        v
Flink job: parse -> feature engineering
        |
        v
Kafka topic: network-traffic-features
        |
        v
Async inference worker
        |
        v
FastAPI /predict
        |
        v
Kafka topic: network-traffic-predictions
        |
        v
Prediction consumer + DecisionEngine
        |
        +--> MongoDB
        +--> Dashboard HTTP API
        +--> Incident / alert / policy logic
```

Trong demo lab:

```text
attack-console -> attacker -> gateway -> protected-web
                              |
                              v
                            sensor
                              |
                              v
                    network-traffic-raw
```

## 2. Vai trò của các service chính

| Service | Vai trò |
| --- | --- |
| `zookeeper` | Metadata coordinator cho Kafka |
| `kafka` | Message broker trung tâm |
| `kafka-ui` | Giao diện quan sát topic và message |
| `flink-jobmanager` / `flink-taskmanager` | Runtime xử lý stream |
| `flink-pipeline` | Chạy `streaming/flink_job.py` |
| `inference-api` | FastAPI phục vụ model CNN-LSTM |
| `inference-worker` | Đọc feature topic và gọi API suy luận song song |
| `prediction-consumer` | Chạy `DecisionEngine`, ghi DB, đồng bộ dashboard |
| `dashboard` | Giao diện quản trị realtime |
| `mongodb` | Lưu prediction, attack, asset, incident |
| `redis` | Dự phòng cho feature store online |
| `elasticsearch` | Dự phòng cho search/analytics |
| `mlflow` | Theo dõi thí nghiệm và registry |
| `traffic-producer` | Sinh traffic synthetic |
| `protected-web` | Mục tiêu được bảo vệ trong lab |
| `gateway` | Nginx trung gian public traffic ra host |
| `sensor` | Đọc log gateway, gộp flow, publish raw events |
| `attacker` | Tạo lưu lượng HTTP flood |
| `attack-console` | UI/API để điều khiển attack job |
| `continuous-learning` | Theo dõi dữ liệu gán nhãn và kích hoạt retrain |

## 3. Topic Kafka

Các topic được khai báo trong `configs/system_config.yaml` và tạo trong `kafka-init`:

| Topic | Mục đích |
| --- | --- |
| `network-traffic-raw` | Raw event từ simulator hoặc sensor |
| `network-traffic-features` | Feature record do Flink sinh ra |
| `network-traffic-predictions` | Kết quả dự đoán sau khi gọi model |
| `network-traffic-errors` | Parse error, feature error, inference error |
| `network-traffic-alerts` | Topic dự phòng cho alerting |
| `network-model-retrain` | Event retrain/reload model |

## 4. Feature schema

Hệ thống hỗ trợ 2 schema:

- `engineered`: 3 feature `packet_size`, `frequency`, `time_window`
- `full`: 15 feature legacy từ `ml/model/features.py`

Theo `configs/system_config.yaml`, chế độ hiện tại là:

- `model.feature_schema: full`
- `model.expected_num_features: 15`

Danh sách 15 feature hiện dùng:

- `avg_ipt`
- `bytes_in`
- `bytes_out`
- `dest_ip`
- `dest_port`
- `entropy`
- `num_pkts_in`
- `num_pkts_out`
- `proto`
- `src_ip`
- `src_port`
- `time_end`
- `time_start`
- `total_entropy`
- `duration`

## 5. Chế độ Flink hiện tại

Theo `configs/system_config.yaml`:

- `flink.inference_topology: external_worker`
- `flink.inference_mode: api`
- `flink.use_window_aggregation: false`

Ý nghĩa:

- Flink không gọi model trực tiếp trong flow mặc định.
- Flink chỉ chuẩn hóa raw event thành feature record.
- `inference-worker` mới là service gọi `inference-api`.
- Feature đang được phát theo từng event, không dùng sliding window mặc định.

## 6. DecisionEngine

`storage/decision_engine.py` chịu trách nhiệm:

- chuyển `attack_score` thành `severity`
- áp response policy
- quyết định có ghi prediction thường hay không
- xác định protected asset theo IP đích
- promote attack thành incident nếu phù hợp
- kích hoạt callback alert cho dashboard/admin

Ngưỡng mặc định:

- `low_severity_threshold: 0.55`
- `attack_threshold: 0.75`
- `high_severity_threshold: 0.90`
- `critical_severity_threshold: 0.95`
- `critical_auto_action: block_source`

Response policy theo severity:

- `normal`: chỉ monitor
- `low`: record only
- `medium`: dashboard review
- `high`: admin notification
- `critical`: automatic mitigation

## 7. MongoDB collections

Theo code hiện tại, hệ thống sử dụng các collection chính:

| Collection | Nguồn ghi |
| --- | --- |
| `predictions` | `DecisionEngine` khi cần lưu prediction |
| `detected_attacks` | `DecisionEngine` khi score vượt ngưỡng attack |
| `protected_assets` | seed từ config và cập nhật từ dashboard |
| `security_incidents` | incident do `DecisionEngine` tạo |
| `manual_actions` | dashboard ghi khi admin thao tác với incident |

## 8. Dashboard data path

Luồng dashboard hiện tại không đọc trực tiếp từ Kafka. Thay vào đó:

1. `prediction-consumer` xử lý prediction.
2. Service này gửi HTTP POST tới dashboard:
   - `/api/prediction`
   - `/api/incidents`
   - `/api/system-status`
3. Dashboard lưu state trong bộ nhớ, đồng thời hydrating thêm từ MongoDB khi khởi động.
4. Dashboard phát realtime ra client qua Socket.IO.

## 9. Protected asset matching

`storage/mongo_connector.py` resolve protected asset bằng cách:

- lấy IP đích của event
- so khớp với `cidr` trong collection `protected_assets`
- ưu tiên asset có `priority` cao hơn và prefix dài hơn

Trong config mặc định có asset:

- `asset_id: protected-web`
- `cidr: 192.168.1.10/32`
- `display_url: http://127.0.0.1:8088`

## 10. Cấu trúc thư mục quan trọng

| Thư mục | Nội dung |
| --- | --- |
| `NIDS-RealTime-System/configs/` | YAML config, feature schema loader |
| `NIDS-RealTime-System/docker/` | Compose và script chạy nhanh |
| `NIDS-RealTime-System/ingestion/` | Producer synthetic và replay dữ liệu lịch sử |
| `NIDS-RealTime-System/streaming/` | Flink job |
| `NIDS-RealTime-System/serving/` | FastAPI model service |
| `NIDS-RealTime-System/orchestration/` | Worker, consumer, continuous learning |
| `NIDS-RealTime-System/storage/` | Mongo, Elasticsearch, data lake, feature store, decision engine |
| `NIDS-RealTime-System/ml/` | Model, inference artifact logic, training code |
| `NIDS-RealTime-System/pipeline/` | Retrain pipeline và artifact dataset |
| `NIDS-RealTime-System/lab/` | Gateway, sensor, attacker, attack console, protected web |
| `NIDS-RealTime-System/dashboard/` | Node.js admin/client dashboard |

## 11. Các chế độ triển khai

- `Single machine local`: toàn bộ service chạy trên một máy bằng compose chính.
- `Phase 3 lab/demo`: dùng `phase3-up.ps1` để chỉ chạy nhóm service cần demo.
- `Multi-machine`: tách `core`, `edge`, `attacker`, sinh compose riêng bằng `deploy/multi_machine/generate_configs.py`.
