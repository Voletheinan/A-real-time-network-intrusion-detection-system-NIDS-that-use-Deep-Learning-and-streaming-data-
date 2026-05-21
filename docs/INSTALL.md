# Hướng dẫn cài đặt

Tài liệu này tập trung vào việc cài môi trường để chạy repo đúng với code hiện tại, ưu tiên cách chạy bằng Docker trước. Các bước cài cục bộ cho Python/Node.js được ghi riêng ở phần cuối để phục vụ training, debug hoặc phát triển.

## 1. Yêu cầu tối thiểu

- Docker Desktop hoặc Docker Engine + Docker Compose V2
- PowerShell trên Windows
- Git
- RAM khả dụng cho Docker: nên từ 8 GB trở lên
- Dung lượng trống đủ cho Kafka, MongoDB, Elasticsearch, image Docker và artifact ML

Khuyến nghị thêm:

- Python 3.11 cho training/script cục bộ
- Node.js 20 cho dashboard khi chạy ngoài Docker

## 2. Clone repo

```powershell
git clone <repository-url>
cd A-real-time-network-intrusion-detection-system-NIDS-that-use-Deep-Learning-and-streaming-data-
```

Nếu Docker Desktop hoặc bind mount trên Windows gặp lỗi do đường dẫn quá dài, có dấu hoặc có khoảng trắng, nên clone repo sang đường dẫn ngắn hơn, ví dụ `D:\nids`.

## 3. Kiểm tra artifact bắt buộc

Stack Docker hiện tại mount trực tiếp các file bootstrap sau:

- `Data/models/cnn_lstm_luflow.keras`
- `Data/models/model_metadata.json`
- `Data/processed_data/standard_scaler.joblib`

Trong snapshot hiện tại:

- Có `Data/models/cnn_lstm_luflow.keras`
- Có `Data/models/model_metadata.json`
- Không thấy `Data/processed_data/standard_scaler.joblib`

Bạn có 2 cách để vượt qua bước này:

1. Cung cấp đủ seed artifacts như code đang mong đợi, đặc biệt là `Data/processed_data/standard_scaler.joblib`.
2. Hoặc chuẩn bị sẵn active artifacts trong:
   - `NIDS-RealTime-System/ml/model_store/active_model.keras`
   - `NIDS-RealTime-System/ml/model_store/active_scaler.joblib`
   - `NIDS-RealTime-System/ml/model_store/active_metadata.json`

Nếu active artifacts đã tồn tại, `serving/api.py` sẽ dùng trực tiếp chúng và không cần seed scaler trong `Data/processed_data/`.

## 4. Kiểm tra Docker

```powershell
docker version
docker compose version
```

Kiểm tra file compose hợp lệ:

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml config > $null
```

## 5. Kiểm tra cổng sẽ dùng

Các cổng mặc định của hệ thống:

- `3000` dashboard
- `3001` attack console
- `5000` MLflow
- `6379` Redis
- `8000` inference API
- `8080` Kafka UI
- `8081` Flink UI
- `8088` gateway
- `9092` Kafka
- `9200` Elasticsearch
- `27018` MongoDB

Nếu đang có service khác chiếm cổng, hãy tắt trước khi chạy stack.

## 6. Build image Docker

Từ thư mục gốc repo:

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml build
```

Lệnh này build:

- `nids-app:local` từ `NIDS-RealTime-System/Dockerfile.app`
- `nids-flink:local` từ `NIDS-RealTime-System/Dockerfile.flink`

## 7. Khởi động thử stack lab/demo

Sau khi build xong:

```powershell
cd NIDS-RealTime-System/docker
.\phase3-up.ps1
```

Kiểm tra trạng thái:

```powershell
docker compose -f .\kafka-docker-compose.yml ps
```

Kiểm tra endpoint:

```powershell
Invoke-WebRequest http://127.0.0.1:3000/api/system-status
Invoke-WebRequest http://127.0.0.1:3001/health
Invoke-WebRequest http://127.0.0.1:8000/health
Invoke-WebRequest http://127.0.0.1:8088/health
```

## 8. Cài đặt Python cục bộ

Phần này chỉ cần nếu bạn muốn chạy notebook, train model hoặc debug service ngoài Docker.

### 8.1 Tạo môi trường ảo

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
```

### 8.2 Cài dependencies gốc cho notebook/training

```powershell
pip install -r requirements.txt
```

### 8.3 Cài dependencies runtime cho service Python

```powershell
pip install -r NIDS-RealTime-System/requirements.runtime.txt
```

### 8.4 Cài dependencies PyFlink cục bộ

```powershell
pip install -r NIDS-RealTime-System/requirements.flink.txt
```

Lưu ý: chạy PyFlink cục bộ ngoài Docker thường phức tạp hơn do còn phụ thuộc Flink runtime và Kafka connector jar. Với demo thông thường, nên ưu tiên Docker.

## 9. Cài dashboard cục bộ

Chỉ cần nếu bạn muốn chạy dashboard ngoài container:

```powershell
cd NIDS-RealTime-System/dashboard
npm install
```

Chạy thử:

```powershell
npm start
```

Dashboard mặc định dùng:

- `NIDS_MONGODB_URI`
- `NIDS_MONGODB_DATABASE`

Nếu không khai báo, code sẽ dùng URI mặc định trỏ tới MongoDB trong Docker network.

## 10. Kết quả mong đợi sau khi cài xong

Bạn nên xác nhận được các điểm sau:

- `docker compose ... build` chạy thành công
- `phase3-up.ps1` khởi động được `dashboard`, `gateway`, `sensor`, `inference-api`, `prediction-consumer`
- mở được `http://127.0.0.1:3000/admin/dashboard`
- mở được `http://127.0.0.1:3001`
- `Invoke-WebRequest http://127.0.0.1:8000/health` trả về trạng thái `ok`

Nếu bị chặn ở bước bootstrap model hoặc scaler, xem [MODEL_TRAINING.md](MODEL_TRAINING.md) và [TROUBLESHOOTING.md](TROUBLESHOOTING.md).
