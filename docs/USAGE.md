# Hướng dẫn sử dụng

Tài liệu này mô tả cách chạy hệ thống theo đúng luồng đã có trong code: từ khởi động stack, sinh traffic, kiểm tra dashboard, gọi API và dừng hệ thống.

## 1. Hai cách chạy chính

### 1.1 Chạy lab/demo

Đây là cách phù hợp nhất để trình diễn đồ án:

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml build
cd NIDS-RealTime-System/docker
.\phase3-up.ps1
```

Stack này khởi động các service:

- `zookeeper`
- `kafka`
- `kafka-init`
- `redis`
- `mongodb`
- `elasticsearch`
- `dashboard`
- `inference-api`
- `flink-jobmanager`
- `flink-taskmanager`
- `flink-pipeline`
- `inference-worker`
- `prediction-consumer`
- `protected-web`
- `gateway`
- `sensor`
- `attacker`
- `attack-console`

### 1.2 Chạy toàn bộ compose

Nếu muốn chạy cả `traffic-producer` và `continuous-learning`:

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml up --build
```

Chạy nền:

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml up -d --build
```

## 2. URL mặc định

- Dashboard: `http://127.0.0.1:3000/admin/dashboard`
- Incidents: `http://127.0.0.1:3000/admin/incidents`
- Protected Assets: `http://127.0.0.1:3000/admin/protected-assets`
- Attack Console: `http://127.0.0.1:3001`
- Protected Web qua gateway: `http://127.0.0.1:8088`
- Inference API docs: `http://127.0.0.1:8000/docs`
- Kafka UI: `http://127.0.0.1:8080`
- Flink UI: `http://127.0.0.1:8081`
- MLflow: `http://127.0.0.1:5000`

## 3. Kiểm tra hệ thống vừa khởi động

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml ps
docker logs -f nids-sensor
docker logs -f nids-prediction-consumer
```

Các endpoint kiểm tra nhanh:

```powershell
Invoke-WebRequest http://127.0.0.1:3001/health
Invoke-WebRequest http://127.0.0.1:8000/health
Invoke-WebRequest http://127.0.0.1:8088/health
Invoke-WebRequest http://127.0.0.1:3000/api/system-status
```

## 4. Tạo traffic tấn công

### 4.1 Cách nhanh nhất

```powershell
cd NIDS-RealTime-System/docker
.\phase3-verify.ps1
```

Script sẽ:

- gửi một job `http_flood` vào `attack-console`
- đợi sensor và pipeline xử lý
- in trạng thái job
- lấy log gần nhất của `nids-sensor` và `nids-prediction-consumer`

### 4.2 Tạo attack thủ công bằng API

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

Lấy danh sách job:

```powershell
Invoke-RestMethod -Method Get -Uri "http://127.0.0.1:3001/api/jobs"
```

Dừng một job:

```powershell
Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:3001/api/jobs/<job-id>/stop"
```

Xóa lịch sử job đã kết thúc:

```powershell
Invoke-RestMethod -Method Delete -Uri "http://127.0.0.1:3001/api/jobs"
```

## 5. Theo dõi kết quả trên dashboard

Sau khi tạo attack, theo dõi các trang:

- `admin/dashboard`: thống kê tổng quan, prediction realtime, system status
- `admin/incidents`: incident đã được `DecisionEngine` promote
- `admin/protected-assets`: quản lý danh sách tài sản được bảo vệ

Theo code hiện tại:

- prediction được `prediction-consumer` đẩy vào dashboard qua `/api/prediction`
- incident được đẩy qua `/api/incidents`
- dashboard dùng Socket.IO để phát realtime cho giao diện admin

## 6. Gọi trực tiếp Inference API

Mặc định `configs/system_config.yaml` đang để:

- `model.feature_schema: full`
- `model.expected_num_features: 15`

Vì vậy payload tới `/predict` phải có đủ 15 field.

Ví dụ:

```powershell
$body = @{
  features = @{
    avg_ipt = 0.02
    bytes_in = 4000
    bytes_out = 1600
    dest_ip = 64513
    dest_port = 80
    entropy = 1.8
    num_pkts_in = 20
    num_pkts_out = 20
    proto = 6
    src_ip = 64512
    src_port = 51000
    time_end = 1710000001
    time_start = 1710000000
    total_entropy = 2.7
    duration = 1.0
  }
} | ConvertTo-Json -Depth 4

Invoke-RestMethod -Method Post `
  -Uri "http://127.0.0.1:8000/predict" `
  -ContentType "application/json" `
  -Body $body
```

Các endpoint khác:

- `GET /health`
- `POST /reload-model`
- `GET /metrics`
- `GET /docs`

Nếu bạn đổi schema sang `engineered`, payload phải chứa đúng:

- `packet_size`
- `frequency`
- `time_window`

## 7. Xem log theo service

```powershell
docker logs -f nids-sensor
docker logs -f nids-flink-pipeline
docker logs -f nids-inference-api
docker logs -f nids-inference-worker
docker logs -f nids-prediction-consumer
docker logs -f nids-dashboard
docker logs -f nids-attacker
```

## 8. Reset hoặc dừng hệ thống

Dừng stack nhưng giữ volume:

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml down
```

Dừng stack và xóa volume:

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml down -v
```

Reset thống kê dashboard:

```powershell
Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:3000/api/stats/reset"
```

## 9. Quy trình demo khuyến nghị

1. Build image.
2. Chạy `phase3-up.ps1`.
3. Mở dashboard và attack console.
4. Chạy `phase3-verify.ps1` hoặc tạo attack job thủ công.
5. Theo dõi log `nids-sensor` và `nids-prediction-consumer`.
6. Mở trang `admin/incidents` để trình bày incident và response policy.
