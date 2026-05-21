# Yêu cầu cấu hình máy `core + edge` để tương thích với máy `attacker`

Tài liệu này dùng để gửi cho máy còn lại trong mô hình hiện tại.

## 1. Mô hình chốt hiện tại

- Máy `core + edge`: `10.14.50.17`
- Máy `attacker`: `10.14.50.136`

Máy `attacker` của tôi hiện đã được cấu hình để bắn traffic vào:

- `http://10.14.50.17:8088/`

Asset mà hệ thống đang nhắm tới là:

- `asset_id = protected-web`

## 2. Mục tiêu phía máy của bạn

Máy `10.14.50.17` cần chạy **đồng thời 2 vai trò**:

1. `core`
2. `edge`

Không cần chạy `attacker` trên máy này.

## 3. Repo và file cấu hình phải dùng

Nếu hai máy đang dùng cùng repo, hãy dùng đúng file inventory này:

- `NIDS-RealTime-System/deploy/multi_machine/inventory.core-edge-attacker-only.yaml`

Nội dung chính của inventory:

```yaml
machines:
  core:
    ip: 10.14.50.17
  edge:
    ip: 10.14.50.17
  attacker:
    ip: 10.14.50.136
```

## 4. Các bước cần làm trên máy `10.14.50.17`

### Bước 1. Sinh lại config đúng cho máy `core + edge`

Chạy từ thư mục gốc repo:

```powershell
python NIDS-RealTime-System/deploy/multi_machine/generate_configs.py --inventory NIDS-RealTime-System/deploy/multi_machine/inventory.core-edge-attacker-only.yaml --role core
python NIDS-RealTime-System/deploy/multi_machine/generate_configs.py --inventory NIDS-RealTime-System/deploy/multi_machine/inventory.core-edge-attacker-only.yaml --role edge
```

Sau đó máy bạn phải có 2 file:

- `NIDS-RealTime-System/docker/compose.core.generated.yml`
- `NIDS-RealTime-System/docker/compose.edge.generated.yml`

### Bước 2. Mở firewall bằng quyền Administrator

Chạy PowerShell với quyền `Run as Administrator`, rồi chạy:

```powershell
powershell -ExecutionPolicy Bypass -File NIDS-RealTime-System/deploy/multi_machine/generated/core-firewall.ps1
powershell -ExecutionPolicy Bypass -File NIDS-RealTime-System/deploy/multi_machine/generated/edge-firewall.ps1
```

Các cổng tối thiểu cần mở:

- `9092` Kafka external
- `3000` Dashboard
- `8000` Inference API
- `8080` Kafka UI
- `8081` Flink UI
- `5000` MLflow
- `8088` Gateway

### Bước 3. Kiểm tra artifact model

Máy `core` cần có ít nhất một trong hai phương án sau:

Phương án A, seed artifact:

- `Data/models/cnn_lstm_luflow.keras`
- `Data/models/model_metadata.json`
- `Data/processed_data/standard_scaler.joblib`

Phương án B, active artifact:

- `NIDS-RealTime-System/ml/model_store/active_model.keras`
- `NIDS-RealTime-System/ml/model_store/active_scaler.joblib`
- `NIDS-RealTime-System/ml/model_store/active_metadata.json`

Nếu thiếu scaler thì `inference-api` sẽ không lên.

### Bước 4. Khởi động role `core`

```powershell
cd NIDS-RealTime-System/docker
docker compose -f compose.core.generated.yml up -d --build
```

### Bước 5. Khởi động role `edge`

```powershell
cd NIDS-RealTime-System/docker
docker compose -f compose.edge.generated.yml up -d --build
```

## 5. Kết quả mong đợi sau khi chạy xong

Máy `10.14.50.17` phải mở được:

- `http://10.14.50.17:8088/health`
- `http://10.14.50.17:3000/admin/dashboard`
- `http://10.14.50.17:8000/health`
- `http://10.14.50.17:8080`
- `http://10.14.50.17:8081`

Và các port quan trọng phải nghe:

- `9092`
- `8088`
- `3000`
- `8000`

## 6. Điều tôi đang cần để tương thích với máy bạn

Từ máy `attacker` của tôi, tối thiểu cần truy cập được:

```text
http://10.14.50.17:8088/
```

Ngoài ra hệ thống đầy đủ cần máy bạn có Kafka ở:

```text
10.14.50.17:9092
```

## 7. Cách kiểm tra nhanh phía máy bạn

```powershell
docker ps
Invoke-WebRequest http://127.0.0.1:8088/health
Invoke-WebRequest http://127.0.0.1:8000/health
Invoke-WebRequest http://127.0.0.1:3000/api/system-status
Test-NetConnection 127.0.0.1 -Port 9092
```

Theo dõi log:

```powershell
docker logs -f nids-gateway
docker logs -f nids-sensor
docker logs -f nids-inference-api
docker logs -f nids-prediction-consumer
```

## 8. Phản hồi mong muốn từ máy bạn

Sau khi làm xong, vui lòng gửi lại:

1. Kết quả `docker ps`
2. Kết quả mở `http://10.14.50.17:8088/health`
3. Kết quả `Test-NetConnection 127.0.0.1 -Port 9092`
4. Xác nhận dashboard có mở được hay không

## 9. Ghi chú quan trọng

- Máy của tôi bây giờ chỉ còn vai trò `attacker`
- Attack Console trên máy tôi hiện đã trỏ đúng vào:

```text
http://10.14.50.17:8088/
```

- Nếu máy bạn chưa bật `edge`, tôi sẽ không tấn công được vào gateway
- Nếu máy bạn chưa mở `9092`, sensor/inference pipeline sẽ không chạy hoàn chỉnh
