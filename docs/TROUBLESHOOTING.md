# Xử lý sự cố

## 1. `inference-api` không lên do thiếu scaler

Triệu chứng:

- container `nids-inference-api` thoát sớm
- log báo thiếu `active_scaler.joblib` hoặc `seed_scaler.joblib`

Nguyên nhân:

- repo hiện không thấy `Data/processed_data/standard_scaler.joblib`
- `ml/model_store/active_scaler.joblib` cũng chưa tồn tại

Cách xử lý:

1. Bổ sung `Data/processed_data/standard_scaler.joblib`.
2. Hoặc đặt sẵn:
   - `NIDS-RealTime-System/ml/model_store/active_model.keras`
   - `NIDS-RealTime-System/ml/model_store/active_scaler.joblib`
   - `NIDS-RealTime-System/ml/model_store/active_metadata.json`

## 2. Dashboard mở được nhưng không có prediction

Kiểm tra lần lượt:

```powershell
docker logs -f nids-sensor
docker logs -f nids-flink-pipeline
docker logs -f nids-inference-worker
docker logs -f nids-prediction-consumer
```

Các nguyên nhân thường gặp:

- chưa tạo traffic thật hoặc chưa chạy `phase3-verify.ps1`
- `sensor` chưa đọc được log gateway
- Kafka chưa healthy
- inference API lỗi bootstrap model
- `prediction-consumer` không đẩy được HTTP vào dashboard

## 3. Tạo attack job thành công nhưng không sinh incident

Nguyên nhân có thể là:

- score chưa vượt `attack_threshold` (`0.75` theo config)
- flow chưa match vào `protected_assets`
- dashboard đang xem cũ, nhưng Mongo chưa được cập nhật

Kiểm tra:

```powershell
docker logs -f nids-prediction-consumer
Invoke-RestMethod -Method Get -Uri "http://127.0.0.1:3000/api/incidents"
```

## 4. `/predict` trả `400 Validation error`

Nguyên nhân phổ biến nhất:

- payload không đúng schema
- thiếu field
- thừa field
- có giá trị `NaN`, `Inf` hoặc kiểu không phải số

Với config mặc định, `/predict` đang yêu cầu schema `full` gồm đủ 15 feature. Xem ví dụ đúng ở [USAGE.md](USAGE.md).

## 5. Dashboard hiển thị link asset cũ

Nguyên nhân:

- `protected_assets` đã được seed vào Mongo từ lần chạy trước

Cách xử lý:

- cập nhật trong giao diện `Protected Assets`
- hoặc xóa volume MongoDB rồi chạy lại:

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml down -v
```

## 6. `sensor` không publish flow

Kiểm tra:

```powershell
docker logs -f nids-sensor
docker logs -f nids-gateway
```

Nguyên nhân thường gặp:

- gateway chưa ghi được file `/var/log/nids/access.sensor.json`
- chưa có request thực sự đi qua `http://127.0.0.1:8088`
- `sensor` đang `read_from_start: false`, nên chỉ đọc log mới sinh sau khi service attach vào file

## 7. `phase3-up.ps1` chạy được nhưng image chưa có

`phase3-up.ps1` chỉ gọi `docker compose up -d` cho danh sách service; nó không build lại image trước.

Cách xử lý đúng:

```powershell
docker compose -f NIDS-RealTime-System/docker/kafka-docker-compose.yml build
cd NIDS-RealTime-System/docker
.\phase3-up.ps1
```

## 8. Lỗi cổng bị chiếm

Nếu `docker compose up` báo bind port thất bại, kiểm tra các cổng:

- `3000`, `3001`, `5000`, `6379`, `8000`, `8080`, `8081`, `8088`, `9092`, `9200`, `27018`

Tắt service đang chiếm cổng hoặc đổi port trong compose/config.

## 9. Multi-machine đổi hotspot xong không chạy

Nguyên nhân:

- IP `core`, `edge`, `attacker` đã đổi
- nhưng inventory chưa sửa và chưa generate lại compose

Cách xử lý:

1. Sửa inventory.
2. Chạy lại `deploy/multi_machine/generate_configs.py`.
3. Chạy lại compose đúng role ở từng máy.

Chi tiết xem `NIDS-RealTime-System/deploy/multi_machine/README.md`.

## 10. `ml/model_store` không tồn tại

Đây không phải lỗi.

Thư mục này được code tạo tự động khi:

- bootstrap artifact thành công
- hoặc training/promote model thành công

Chỉ coi là lỗi khi service cần load active artifact nhưng thư mục vẫn rỗng và seed artifact cũng không có.
