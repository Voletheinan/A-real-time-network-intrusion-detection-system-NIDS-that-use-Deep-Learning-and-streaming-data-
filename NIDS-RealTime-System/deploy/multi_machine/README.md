# Hướng dẫn setup multi-machine

README này dùng để trả lời 3 câu hỏi quan trọng nhất khi triển khai đồ án trên nhiều máy:

1. Máy nào đóng vai trò gì?
2. Mỗi máy cần cài và chạy những gì?
3. Phải sửa chỗ nào khi IP hotspot thay đổi?

Tài liệu này bám theo code hiện có trong repo, đặc biệt là:

- `deploy/multi_machine/inventory.example.yaml`
- `deploy/multi_machine/generate_configs.py`
- `docker/compose.core.generated.yml`
- `docker/compose.edge.generated.yml`
- `docker/compose.attacker.generated.yml`

## 1. Hiểu nhanh về vai trò từng máy

Trong triển khai multi-machine hiện tại, hệ thống được chia thành 3 role:

| Role | Tên dễ hiểu | Service chính | Nhiệm vụ |
| --- | --- | --- | --- |
| `core` | Máy trung tâm | Kafka, Flink, MongoDB, MLflow, Inference API, Dashboard | Xử lý dữ liệu, suy luận AI, lưu trữ, hiển thị dashboard |
| `edge` | Máy gateway | `gateway`, `sensor`, `protected-web` | Nhận traffic thật, ghi log gateway, đẩy raw event về Kafka |
| `attacker` | Máy phát tấn công | `attacker`, `attack-console` | Tạo và gửi traffic tấn công vào máy gateway |

Điểm dễ nhầm nhất:

- Không có role tên `gateway` riêng.
- "Máy gateway" trong buổi demo chính là máy `edge`.
- Máy `edge` chạy cả `gateway + sensor + protected-web`.

## 2. Sơ đồ triển khai nên dùng

Đây là mô hình đơn giản nhất và sát code hiện tại nhất:

```text
Laptop C (attacker)
  - attacker
  - attack-console
        |
        | HTTP flood / attack traffic
        v
Laptop B (edge = gateway machine)
  - gateway
  - protected-web
  - sensor
        |
        | raw events -> Kafka
        v
Laptop A (core)
  - zookeeper
  - kafka
  - kafka-ui
  - mongodb
  - redis
  - elasticsearch
  - mlflow
  - flink-jobmanager
  - flink-taskmanager
  - inference-api
  - flink-pipeline
  - inference-worker
  - prediction-consumer
  - dashboard
```

Luồng demo:

```text
attack-console -> attacker -> gateway -> sensor -> kafka -> flink/inference -> prediction-consumer -> dashboard
```

## 3. File cấu hình trung tâm: `inventory`

Bạn không nên sửa tay từng compose file cho mỗi lần đổi hotspot.

Thay vào đó, chỉ cần sửa một file inventory duy nhất. File mẫu đã có sẵn:

- `deploy/multi_machine/inventory.example.yaml`

Bạn nên copy thành file riêng, ví dụ:

- `deploy/multi_machine/inventory.hotspot.yaml`

### 3.1 Ý nghĩa từng phần trong inventory

```yaml
deployment:
  name: hotspot-demo

machines:
  core:
    ip: 172.20.10.13
  edge:
    ip: 172.20.10.2
  attacker:
    ip: 172.20.10.14

network:
  hotspot_cidr: 172.20.10.0/28
  protected_cidr: 192.168.1.0/24
  protected_host_cidr: 192.168.1.10/32

ports:
  kafka_external: 9092
  dashboard: 3000
  inference_api: 8000
  gateway: 8088
  attack_console: 3001
  kafka_ui: 8080
  flink_ui: 8081
  mlflow: 5000

options:
  include_traffic_producer: false
  include_continuous_learning: false
```

Giải thích:

- `deployment.name`: tên deployment, sẽ được dùng khi sinh tên compose project.
- `machines.core.ip`: IP thật của máy core trên hotspot/LAN.
- `machines.edge.ip`: IP thật của máy edge, cũng là IP của máy gateway.
- `machines.attacker.ip`: IP thật của máy attacker.
- `network.hotspot_cidr`: subnet mà các laptop đang kết nối chung.
- `network.protected_cidr`: subnet nội bộ mô phỏng phía sau gateway.
- `network.protected_host_cidr`: host protected-web phía sau gateway.
- `ports.*`: các port public mà bạn muốn expose ra ngoài.
- `options.include_traffic_producer`: bật/tắt traffic giả lập.
- `options.include_continuous_learning`: bật/tắt retrain tự động.

Khuyến nghị cho demo nhiều máy:

- Giữ `include_traffic_producer: false`
- Giữ `include_continuous_learning: false`

Vì như vậy dashboard sẽ dễ quan sát attack thật hơn.

## 4. Script sinh config tự động

Sau khi chỉnh inventory, chạy:

```powershell
python NIDS-RealTime-System/deploy/multi_machine/generate_configs.py --inventory NIDS-RealTime-System/deploy/multi_machine/inventory.hotspot.yaml
```

Script sẽ sinh ra:

- `deploy/multi_machine/generated/shared.overlay.yaml`
- `deploy/multi_machine/generated/core-firewall.ps1`
- `deploy/multi_machine/generated/edge-firewall.ps1`
- `deploy/multi_machine/generated/attacker-firewall.ps1`
- `deploy/multi_machine/generated/summary.md`
- `docker/compose.core.generated.yml`
- `docker/compose.edge.generated.yml`
- `docker/compose.attacker.generated.yml`

Ý nghĩa:

- `shared.overlay.yaml`: override các config deployment-specific như `sensor.asn_mappings` và `protected_assets.display_url`.
- `compose.*.generated.yml`: file compose đúng cho từng role.
- `*-firewall.ps1`: script mở firewall theo từng máy.
- `summary.md`: bản tóm tắt IP, URL và lệnh khởi động để đối chiếu nhanh.

## 5. Tất cả máy cần chuẩn bị gì

Mọi máy đều nên có:

- Windows đặt network profile là `Private`
- Docker Desktop
- Git
- Python 3.x
- Trình duyệt
- Repo được clone cùng một phiên bản

Để chạy `generate_configs.py`, máy cần có `PyYAML`.

Ví dụ:

```powershell
pip install pyyaml
```

Kiểm tra mạng giữa các máy:

```powershell
ipconfig
ping <ip-may-khac>
```

Nếu ping không được, mở ICMP:

```powershell
netsh advfirewall firewall add rule name="Allow ICMPv4 Echo" dir=in action=allow protocol=icmpv4:8,any
```

## 6. Setup cho máy `core`

### 6.1 Máy `core` dùng để làm gì

Máy này là trung tâm của toàn bộ hệ thống. Nó chạy pipeline xử lý, AI, lưu trữ và dashboard.

Service chạy trên `core`:

- `zookeeper`
- `kafka`
- `kafka-ui`
- `mongodb`
- `redis`
- `elasticsearch`
- `mlflow`
- `flink-jobmanager`
- `flink-taskmanager`
- `inference-api`
- `flink-pipeline`
- `inference-worker`
- `prediction-consumer`
- `dashboard`
- `kafka-init`

Tùy chọn:

- `traffic-producer` nếu bật trong inventory
- `continuous-learning` nếu bật trong inventory

### 6.2 Máy `core` cần có gì thêm

Ngoài repo và Docker, máy core cần có đủ bootstrap artifacts:

- `Data/models/cnn_lstm_luflow.keras`
- `Data/models/model_metadata.json`
- `Data/processed_data/standard_scaler.joblib`

Lý do:

- `inference-api` đang mount trực tiếp các file này để bootstrap model/scaler/metadata.

### 6.3 Firewall trên `core`

Port bắt buộc:

- `9092` cho Kafka external
- `8000` cho Inference API
- `3000` cho Dashboard

Port nên mở để debug:

- `8080` cho Kafka UI
- `8081` cho Flink UI
- `5000` cho MLflow

Chạy script đã generate:

```powershell
powershell -ExecutionPolicy Bypass -File NIDS-RealTime-System/deploy/multi_machine/generated/core-firewall.ps1
```

### 6.4 Lệnh chạy trên `core`

Từ thư mục `NIDS-RealTime-System/docker`:

```powershell
docker compose -f compose.core.generated.yml up --build -d
```

### 6.5 Cách kiểm tra `core`

```powershell
docker compose -f NIDS-RealTime-System/docker/compose.core.generated.yml ps
Invoke-WebRequest http://127.0.0.1:3000/api/system-status
Invoke-WebRequest http://127.0.0.1:8000/health
```

Nếu muốn truy cập từ máy khác, URL sẽ là:

- `http://<core-ip>:3000`
- `http://<core-ip>:8000`
- `http://<core-ip>:8080`
- `http://<core-ip>:8081`
- `http://<core-ip>:5000`

## 7. Setup cho máy `edge` (máy gateway)

### 7.1 Máy `edge` dùng để làm gì

Đây là máy nhận traffic thật từ attacker.

Nó chạy:

- `gateway`
- `protected-web`
- `sensor`

Ý nghĩa:

- `gateway`: Nginx đứng ở cửa ngoài.
- `protected-web`: web nội bộ phía sau gateway.
- `sensor`: đọc log từ gateway rồi gửi event về Kafka trên máy core.

Nếu bạn đang thắc mắc "máy gateway là máy nào", thì chính là máy `edge`.

### 7.2 Firewall trên `edge`

Port bắt buộc:

- `8088` cho gateway

Chạy script đã generate:

```powershell
powershell -ExecutionPolicy Bypass -File NIDS-RealTime-System/deploy/multi_machine/generated/edge-firewall.ps1
```

### 7.3 Lệnh chạy trên `edge`

Từ thư mục `NIDS-RealTime-System/docker`:

```powershell
docker compose -f compose.edge.generated.yml up --build -d
```

### 7.4 Cách kiểm tra `edge`

```powershell
Invoke-WebRequest http://127.0.0.1:8088/health
docker logs -f nids-sensor
Test-NetConnection <core-ip> -Port 9092
```

Điều quan trọng:

- `sensor` không dùng Kafka local.
- `sensor` sẽ dùng `NIDS_KAFKA_BOOTSTRAP=<core-ip>:9092` do script generate tự thêm.

## 8. Setup cho máy `attacker`

### 8.1 Máy `attacker` dùng để làm gì

Máy này tạo lưu lượng tấn công và gửi vào gateway.

Nó chạy:

- `attacker`
- `attack-console`

Ý nghĩa:

- `attack-console`: giao diện web để tạo job tấn công.
- `attacker`: service thực thi job tấn công thật.

### 8.2 Firewall trên `attacker`

Port cần mở nếu bạn muốn truy cập UI `attack-console` từ máy khác:

- `3001`

Chạy script đã generate:

```powershell
powershell -ExecutionPolicy Bypass -File NIDS-RealTime-System/deploy/multi_machine/generated/attacker-firewall.ps1
```

### 8.3 Lệnh chạy trên `attacker`

Từ thư mục `NIDS-RealTime-System/docker`:

```powershell
docker compose -f compose.attacker.generated.yml up --build -d
```

### 8.4 Cách kiểm tra `attacker`

```powershell
Invoke-WebRequest http://127.0.0.1:3001/health
Invoke-WebRequest http://<edge-ip>:8088/health
```

Điều quan trọng:

- `ATTACK_CONSOLE_TARGETS` sẽ được script generate tự trỏ về `http://<edge-ip>:8088/`.
- Bạn không cần sửa tay `DEFAULT_ASSETS` trong code.

## 9. Thứ tự setup chuẩn cho cả 3 máy

Đây là quy trình nên dùng cho mỗi lần demo:

1. Xác định IP mới của `core`, `edge`, `attacker`.
2. Sửa `inventory.hotspot.yaml`.
3. Chạy `generate_configs.py`.
4. Đưa cùng nội dung inventory sang cả 3 máy.
5. Trên mỗi máy, chạy lại `generate_configs.py` để sinh đúng file local.
6. Trên mỗi máy, chạy firewall script đúng role.
7. Khởi động `core`.
8. Khởi động `edge`.
9. Khởi động `attacker`.
10. Mở dashboard trên `core` và attack-console trên `attacker`.

## 10. Máy nào chạy lệnh nào

Bạn có thể nhớ cực ngắn như sau:

| Máy | Role phải dùng | Compose phải chạy |
| --- | --- | --- |
| Máy trung tâm xử lý | `core` | `docker/compose.core.generated.yml` |
| Máy gateway | `edge` | `docker/compose.edge.generated.yml` |
| Máy phát tấn công | `attacker` | `docker/compose.attacker.generated.yml` |

Tất cả máy đều dùng cùng một inventory.

Khác nhau duy nhất là:

- máy `core` chỉ chạy compose của `core`
- máy `edge` chỉ chạy compose của `edge`
- máy `attacker` chỉ chạy compose của `attacker`

## 11. Verify toàn hệ thống

### 11.1 Verify mạng

Từ `core`:

```powershell
ping <edge-ip>
ping <attacker-ip>
```

Từ `edge`:

```powershell
ping <core-ip>
Test-NetConnection <core-ip> -Port 9092
```

Từ `attacker`:

```powershell
ping <edge-ip>
Test-NetConnection <edge-ip> -Port 8088
```

### 11.2 Verify URL chính

```text
Dashboard      -> http://<core-ip>:3000
Inference API  -> http://<core-ip>:8000
Kafka UI       -> http://<core-ip>:8080
Flink UI       -> http://<core-ip>:8081
MLflow         -> http://<core-ip>:5000
Gateway        -> http://<edge-ip>:8088
Attack Console -> http://<attacker-ip>:3001
```

### 11.3 Verify luồng demo

1. Mở dashboard ở máy `core`.
2. Mở attack-console ở máy `attacker`.
3. Tạo attack job nhắm vào gateway của máy `edge`.
4. Theo dõi log:

```powershell
docker logs -f nids-sensor
docker logs -f nids-prediction-consumer
```

## 12. Những lỗi thường gặp

### 12.1 Đổi hotspot xong hệ thống không chạy đúng

Nguyên nhân thường gặp:

- IP `core`, `edge`, `attacker` đã đổi nhưng inventory chưa cập nhật.
- Chưa chạy lại `generate_configs.py`.

### 12.2 `edge` không gửi được Kafka

Nguyên nhân thường gặp:

- `core` chưa mở port `9092`
- `core` chưa chạy Kafka
- inventory đang ghi sai `machines.core.ip`

### 12.3 Dashboard vẫn hiện link cũ

Nguyên nhân:

- protected asset cũ đã được seed vào Mongo trước đó

Cách xử lý:

- sửa trong UI `Protected Assets`
- hoặc reset dữ liệu Mongo cũ nếu cần

### 12.4 Attack-console bắn nhưng không tới gateway

Nguyên nhân:

- `edge` chưa mở `8088`
- `ATTACK_CONSOLE_TARGETS` đang trỏ sai IP do inventory sai

### 12.5 Ping không được dù cùng hotspot

Nguyên nhân:

- network profile chưa là `Private`
- Windows Firewall đang chặn ICMP

## 13. Những điều không nên làm

Để tránh rối cấu hình, không nên:

- sửa trực tiếp `docker/kafka-docker-compose.yml` cho từng buổi demo
- sửa trực tiếp `configs/system_config.yaml` chỉ để đổi IP deployment
- hardcode lại target trong code của `attack-console`
- coi `edge` và `gateway` là 2 máy khác nhau

Nên làm:

- sửa inventory
- chạy lại generator
- chạy đúng compose file theo từng role

## 14. Ví dụ mapping nhanh theo inventory mẫu hiện tại

Nếu inventory đang là:

- `core = 172.20.10.13`
- `edge = 172.20.10.2`
- `attacker = 172.20.10.14`

Thì:

- Dashboard: `http://172.20.10.13:3000`
- Gateway: `http://172.20.10.2:8088`
- Attack Console: `http://172.20.10.14:3001`

Và role từng máy là:

- máy `172.20.10.13` chạy `compose.core.generated.yml`
- máy `172.20.10.2` chạy `compose.edge.generated.yml`
- máy `172.20.10.14` chạy `compose.attacker.generated.yml`

## 15. Kết luận ngắn gọn

Để nhớ nhanh cho đồ án này:

- `core` = máy trung tâm xử lý
- `edge` = máy gateway
- `attacker` = máy phát tấn công

Bạn chỉ cần:

1. sửa `inventory`
2. generate lại config
3. mỗi máy chạy đúng compose theo role của nó

Nếu làm đúng theo README này, bạn sẽ không cần đoán "máy nào là core" hay "máy nào là gateway" nữa.
