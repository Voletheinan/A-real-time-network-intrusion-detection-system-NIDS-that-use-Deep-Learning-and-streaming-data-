# Hướng dẫn thiết lập hotspot đa máy

## 1. Mục tiêu

Tài liệu này mô tả cách nâng cấp demo hiện tại từ mô hình `single-host Docker Compose` lên mô hình `multi-machine` dùng nhiều laptop kết nối cùng một hotspot.

Tài liệu được viết dựa trên code hiện tại trong repo, không dựa trên suy đoán.

Mục tiêu của mô hình này:

- Giữ nguyên pipeline Kafka -> Flink -> AI -> MongoDB -> Dashboard trên máy `core`
- Tách `gateway + sensor + protected-web` sang máy `edge`
- Tách `attacker + attack-console` sang máy `attacker`
- Cho phép traffic tấn công đi qua máy `edge`, được sensor thu thập và gửi về `core`
- Giữ được luồng demo hiện tại: `attack -> gateway -> sensor -> kafka -> model -> dashboard`

## 2. Giới hạn của hệ thống hiện tại

Hệ thống hiện tại KHÔNG phải sensor packet-level. Sensor đang đọc access log JSON của Nginx gateway.

Điều này có nghĩa:

- Hệ thống nhìn thấy HTTP request đi qua gateway
- Hệ thống KHÔNG nhìn thấy `ping` hay traffic L3/L4 tổng quát
- Nếu các máy chỉ ping nhau trực tiếp, pipeline hiện tại sẽ không có dữ liệu

Muốn detect `ping`, `scan`, `ssh`, `tcp syn`, bạn phải nâng cấp sensor lên packet/flow sensor trên gateway/router.

## 3. Kiến trúc đề xuất đơn giản nhất

Để dễ setup và ít phải sửa code nhất, nên dùng 3 máy:

- Máy A: `core`
- Máy B: `edge`
- Máy C: `attacker`

Sơ đồ:

```text
Laptop C (attacker)
  - attacker
  - attack-console
        |
        | HTTP flood to edge host IP:8088
        v
Laptop B (edge)
  - gateway
  - protected-web
  - sensor
        |
        | Kafka raw events to core IP:9092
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
  - flink-pipeline
  - inference-api
  - inference-worker
  - prediction-consumer
  - dashboard
```

## 4. Vì sao đây là phương án nên dùng

- Giữ được logic hiện tại gần như nguyên vẹn
- Không cần VMware
- Mỗi máy chỉ chạy một nhóm vai trò rõ ràng
- `gateway` và `protected-web` vẫn ở cùng máy nên `nginx.conf` gần như không cần đổi
- `attack-console` và `attacker` vẫn ở cùng máy nên giao tiếp nội bộ giữa 2 service này vẫn đơn giản

## 5. Vai trò từng máy

### 5.1 Máy A - Core

Chạy:

- `zookeeper`
- `kafka`
- `kafka-ui`
- `mongodb`
- `redis`
- `elasticsearch`
- `mlflow`
- `flink-jobmanager`
- `flink-taskmanager`
- `flink-pipeline`
- `inference-api`
- `inference-worker`
- `prediction-consumer`
- `dashboard`

Máy này là trung tâm xử lý, lưu trữ, suy luận và hiển thị.

### 5.2 Máy B - Edge

Chạy:

- `gateway`
- `protected-web`
- `sensor`

Máy này là nơi nhận traffic tấn công, forward traffic vào service protected, đồng thời tạo raw flow event từ log Nginx.

### 5.3 Máy C - Attacker

Chạy:

- `attacker`
- `attack-console`

Máy này là nơi phát attack job và thực thi attack thật vào máy `edge`.

## 6. Những thứ cần cài trên từng máy

### 6.1 Tất cả các máy

- Windows đã đặt network hotspot thành `Private`
- Ping được qua lại giữa các máy
- Docker Desktop
- Git
- Trình duyệt

### 6.2 Máy A - Core

- Clone đầy đủ repo
- Có thư mục `Data/` và artifact model bootstrap

Cần giữ các file:

- `Data/models/cnn_lstm_luflow.keras`
- `Data/models/model_metadata.json`
- `Data/processed_data/standard_scaler.joblib`

### 6.3 Máy B và C

- Clone repo
- Không bắt buộc phải có full artifact model
- Không cần Kafka/Flink/Mongo chạy local

## 7. Điều kiện mạng tối thiểu

### 7.1 Hotspot

Tất cả máy nối vào cùng một hotspot và ping được nhau.

Ví dụ:

- Core: `172.20.10.13`
- Edge: `172.20.10.2`
- Attacker: `172.20.10.14`

Lưu ý:

- iPhone hotspot thường cấp DHCP động
- IP có thể thay đổi sau mỗi lần reconnect
- Trước mỗi buổi demo phải ghi lại IP mới nhất

### 7.2 Kiểm tra cơ bản

Trên mỗi máy:

```powershell
ipconfig
ping <ip_máy_khác>
```

### 7.3 Rule ping trên Windows

Nếu ping không được, trên từng máy chạy PowerShell `Run as administrator`:

```powershell
netsh advfirewall firewall add rule name="Allow ICMPv4 Echo" dir=in action=allow protocol=icmpv4:8,any
```

## 8. Rule firewall cần mở

### 8.1 Trên máy A - Core

Bắt buộc:

- TCP `3000` dashboard
- TCP `8000` inference API
- TCP `9092` Kafka external

Nên mở thêm nếu cần debug:

- TCP `8080` Kafka UI
- TCP `8081` Flink UI
- TCP `5000` MLflow

Lệnh mẫu:

```powershell
netsh advfirewall firewall add rule name="NIDS Dashboard 3000 Private" dir=in action=allow protocol=TCP localport=3000 profile=private
netsh advfirewall firewall add rule name="NIDS Inference 8000 Private" dir=in action=allow protocol=TCP localport=8000 profile=private
netsh advfirewall firewall add rule name="NIDS Kafka 9092 Private" dir=in action=allow protocol=TCP localport=9092 profile=private
netsh advfirewall firewall add rule name="NIDS Kafka UI 8080 Private" dir=in action=allow protocol=TCP localport=8080 profile=private
netsh advfirewall firewall add rule name="NIDS Flink UI 8081 Private" dir=in action=allow protocol=TCP localport=8081 profile=private
netsh advfirewall firewall add rule name="NIDS MLflow 5000 Private" dir=in action=allow protocol=TCP localport=5000 profile=private
```

### 8.2 Trên máy B - Edge

Bắt buộc:

- TCP `8088` gateway host port

Lệnh mẫu:

```powershell
netsh advfirewall firewall add rule name="NIDS Gateway 8088 Private" dir=in action=allow protocol=TCP localport=8088 profile=private
```

### 8.3 Trên máy C - Attacker

Chỉ cần mở nếu bạn muốn máy khác truy cập UI attack-console:

- TCP `3001`

Lệnh mẫu:

```powershell
netsh advfirewall firewall add rule name="NIDS Attack Console 3001 Private" dir=in action=allow protocol=TCP localport=3001 profile=private
```

## 9. Vấn đề lớn nhất của repo hiện tại

Repo hiện tại được thiết kế cho `single-host compose`.

Những thứ sau đang khóa vào local hostnames hoặc local IP:

- `localhost`
- `127.0.0.1`
- `kafka:29092`
- `inference-api:8000`
- `dashboard:3000`
- `attacker:8010`
- `http://gateway/`

Do đó, không thể lấy file compose hiện tại và chạy nguyên xi trên 3 máy mà không tách / sửa.

## 10. Cách tách hệ thống theo máy

Không nên dùng nguyên file `NIDS-RealTime-System/docker/kafka-docker-compose.yml` trên mỗi máy.

Nên tách thành 3 compose riêng:

- `compose.core.yml`
- `compose.edge.yml`
- `compose.attacker.yml`

Lý do:

- `sensor` hiện đang `depends_on: kafka`, nhưng trên máy edge không có Kafka local
- `attacker` hiện đang `depends_on: gateway`, nhưng trên máy attacker không có gateway local
- một số service đang nối qua hostname Docker nội bộ, chỉ dùng được khi ở cùng máy

## 11. Danh sách các điểm cần sửa theo file

### 11.1 `NIDS-RealTime-System/docker/kafka-docker-compose.yml`

Đây là file cần tham chiếu để tách thành 3 compose riêng.

#### Trên máy core

Cần sửa service `kafka`:

```yaml
KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://172.20.10.13:9092
```

Lý do:

- Nội bộ Docker trên core vẫn dùng `kafka:29092`
- Máy edge và attacker cần bootstrap Kafka bằng IP thật của máy core

Không đổi:

- `dashboard -> mongodb`
- `flink-pipeline -> inference-api`
- `prediction-consumer -> dashboard`

Vì các service đó vẫn ở cùng Docker network trên máy core.

#### Trên máy edge

Service `sensor` phải đổi:

```yaml
NIDS_KAFKA_BOOTSTRAP: 172.20.10.13:9092
```

Và phải bỏ `depends_on: kafka` nếu tách compose.

#### Trên máy attacker

Service `attacker` phải bỏ `depends_on: gateway` nếu tách compose, vì gateway nằm ở máy B.

Service `attack-console` có thể giữ:

```yaml
ATTACKER_BASE_URL: http://attacker:8010
```

Nếu `attack-console` và `attacker` vẫn ở cùng máy attacker.

### 11.2 `NIDS-RealTime-System/configs/system_config.yaml`

Đây là file chứa default config chung.

#### Các key đang local-only

Cần biết để tránh nhầm khi chạy đa máy:

- `kafka.bootstrap_servers: localhost:9092`
- `inference_api.base_url: http://localhost:8000`
- `mongodb.uri: mongodb://...@localhost:27018/...`
- `elasticsearch.hosts: http://localhost:9200`
- `feature_store.redis_url: redis://localhost:6379/0`
- `mlflow.tracking_uri: http://localhost:5000`
- `protected_assets.display_url: http://127.0.0.1:8088`

#### Có cần sửa file này không

Đa số KHÔNG cần sửa trực tiếp, vì `settings.py` đã hỗ trợ env override cho:

- `NIDS_KAFKA_BOOTSTRAP`
- `NIDS_INFERENCE_BASE_URL`
- `NIDS_MONGODB_URI`
- `NIDS_ELASTICSEARCH_HOSTS`
- `NIDS_REDIS_URL`
- `NIDS_MLFLOW_URI`

Tuy nhiên có 2 nhóm dữ liệu nên sửa rõ ràng:

##### A. `sensor.asn_mappings`

Hiện tại:

- external lab cidr là `10.10.0.0/24`
- protected lab cidr là `192.168.1.0/24`

Nếu chuyển sang hotspot mà attacker tới gateway bằng IP `172.20.10.x`, thì `src_asn` sẽ về `0` nếu không đổi mapping.

Cần sửa thành:

```yaml
sensor:
  asn_mappings:
    - cidr: 172.20.10.0/28
      asn: 64512
      label: hotspot-external
    - cidr: 192.168.1.0/24
      asn: 64513
      label: lab-protected
    - cidr: 127.0.0.0/8
      asn: 64514
      label: localhost
```

##### B. `protected_assets.display_url`

Nếu admin mở dashboard trên máy core và bấm link asset, `127.0.0.1:8088` sẽ sai.

Cần đổi thành:

```yaml
display_url: http://172.20.10.2:8088
```

Lưu ý rất quan trọng:

- `prediction-consumer` seed protected assets vào Mongo bằng `$setOnInsert`
- Nếu asset đã tồn tại trong Mongo, sửa YAML có thể KHÔNG cập nhật record cũ
- Khi đó phải sửa bằng UI `Protected Assets` hoặc xóa collection / volume Mongo cũ

### 11.3 `NIDS-RealTime-System/configs/settings.py`

Không cần sửa code.

File này là điểm mạnh của repo vì nó cho phép env override cho các địa chỉ quan trọng.

Đây là file cần giữ nguyên và tận dụng.

### 11.4 `NIDS-RealTime-System/lab/attack_console/app.py`

Không nên sửa `DEFAULT_ASSETS` hardcode nếu chỉ để deploy đa máy.

Tốt hơn là dùng env:

- `ATTACK_CONSOLE_TARGETS`

Vì file này đã hỗ trợ override sẵn.

Giá trị nên đặt trên máy attacker:

```json
[
  {
    "asset_id": "protected-web",
    "name": "Protected Web via Gateway",
    "attack_type": "http_flood",
    "target_url": "http://172.20.10.2:8088/",
    "target_ip": "172.20.10.2",
    "target_port": 8088
  }
]
```

Nếu KHÔNG set env này, attack-console sẽ vẫn target `http://gateway/`, chỉ dùng khi gateway ở cùng Docker network local.

### 11.5 `NIDS-RealTime-System/lab/gateway/nginx.conf`

Nếu `gateway` và `protected-web` vẫn ở cùng máy edge và cùng compose edge, thì có thể giữ nguyên:

```nginx
upstream protected_web_upstream {
    server protected-web:80;
}
```

Chỉ cần sửa file này nếu:

- bạn đặt `protected-web` sang máy khác
- hoặc không giữ chung Docker network ở máy edge

Trong phương án đề xuất, KHÔNG cần sửa file này.

### 11.6 `NIDS-RealTime-System/.env.example`

Không phải file runtime chính, nhưng nên cập nhật sau này để tránh nhầm.

Hiện tại file này vẫn ghi:

- `localhost:9092`
- `http://localhost:8000`
- `mongodb://localhost:27018`
- `http://localhost:5000`
- `SOCKET_URL=http://localhost:3000`

### 11.7 `NIDS-RealTime-System/docker/phase3-up.ps1`

Đây là script local. Hiện tại in ra:

- `http://127.0.0.1:3001`
- `http://127.0.0.1:8088`

Khi đa máy, script này không còn dùng nguyên xi.

## 12. Service nào nên tắt trong buổi demo đa máy

Để dễ quan sát attack thật, nên tắt:

- `traffic-producer`
- `continuous-learning`

Lý do:

- `traffic-producer` tạo traffic Neill gia, làm dashboard bị lộn dữ liệu
- `continuous-learning` không cần thiết cho buổi demo tấn công live

## 13. Gợi ý compose theo từng máy

### 13.1 Compose core

Chỉ giữ:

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

Bỏ:

- `gateway`
- `protected-web`
- `sensor`
- `attacker`
- `attack-console`
- `traffic-producer`

### 13.2 Compose edge

Chỉ giữ:

- `protected-web`
- `gateway`
- `sensor`

Sửa:

- bỏ `sensor.depends_on.kafka`
- đặt `NIDS_KAFKA_BOOTSTRAP=172.20.10.13:9092`

### 13.3 Compose attacker

Chỉ giữ:

- `attacker`
- `attack-console`

Sửa:

- bỏ `attacker.depends_on.gateway`
- đặt `ATTACK_CONSOLE_TARGETS` như đã nêu ở trên

## 14. Checklist setup từng máy

### 14.1 Máy A - Core

1. Clone repo đầy đủ
2. Có artifact model trong `Data/`
3. Mở firewall cho `3000`, `8000`, `9092`
4. Tách compose core
5. Sửa Kafka advertised listener thành IP thật của core
6. Chạy stack core
7. Kiểm tra:

```powershell
docker compose -f compose.core.yml ps
Invoke-WebRequest http://127.0.0.1:3000/api/system-status
```

### 14.2 Máy B - Edge

1. Clone repo
2. Tách compose edge
3. Sửa `sensor.asn_mappings` cho subnet hotspot
4. Sửa `protected_assets.display_url` hoặc update bằng UI sau khi stack chạy
5. Đặt `NIDS_KAFKA_BOOTSTRAP=172.20.10.13:9092`
6. Mở firewall `8088`
7. Chạy stack edge
8. Kiểm tra:

```powershell
Invoke-WebRequest http://127.0.0.1:8088/health
docker logs -f nids-sensor
```

### 14.3 Máy C - Attacker

1. Clone repo
2. Tách compose attacker
3. Đặt `ATTACK_CONSOLE_TARGETS` về IP edge
4. Nếu cần, mở firewall `3001`
5. Chạy stack attacker
6. Kiểm tra:

```powershell
Invoke-WebRequest http://127.0.0.1:3001/health
Invoke-WebRequest http://172.20.10.2:8088/health
```

## 15. Thứ tự verify hệ thống

### 15.1 Verify mạng

Từ core:

```powershell
ping 172.20.10.2
ping 172.20.10.14
```

Từ edge:

```powershell
ping 172.20.10.13
Test-NetConnection 172.20.10.13 -Port 9092
```

Từ attacker:

```powershell
ping 172.20.10.2
Test-NetConnection 172.20.10.2 -Port 8088
```

### 15.2 Verify service

Từ edge:

```powershell
Test-NetConnection 172.20.10.13 -Port 9092
```

Từ attacker:

```powershell
Invoke-WebRequest http://172.20.10.2:8088/health
```

Từ máy nào cũng được nếu firewall đã mở:

```powershell
Invoke-WebRequest http://172.20.10.13:3000/api/system-status
```

### 15.3 Verify luồng demo

1. Mở dashboard trên core
2. Mở incidents page trên core
3. Mở attack-console trên attacker
4. Submit attack job
5. Theo dõi:

```powershell
docker logs -f nids-sensor
docker logs -f nids-prediction-consumer
```

## 16. Những chỗ dễ bị lỗi

### 16.1 Dashboard vẫn hiện link `127.0.0.1:8088`

Nguyên nhân:

- protected asset cũ đã nằm trong Mongo
- YAML mới không overwrite được vì seed dùng `$setOnInsert`

Xử lý:

- Sửa trong trang `Protected Assets`
- hoặc xóa dữ liệu Mongo cũ

### 16.2 Sensor lên event nhưng `src_asn = 0`

Nguyên nhân:

- attacker IP hotspot `172.20.10.x` không nằm trong `sensor.asn_mappings`

Xử lý:

- cập nhật `sensor.asn_mappings`

### 16.3 Edge không gửi Kafka được

Nguyên nhân:

- Kafka vẫn advertise `localhost:9092`
- hoặc firewall trên core chưa mở `9092`

Xử lý:

- sửa `KAFKA_ADVERTISED_LISTENERS`
- mở port firewall

### 16.4 Attack-console tạo job nhưng attacker không tới được gateway

Nguyên nhân:

- `target_url` vẫn là `http://gateway/`

Xử lý:

- đặt `ATTACK_CONSOLE_TARGETS` về IP thật của edge

## 17. Kết luận

Để deploy hệ thống hiện tại lên nhiều máy bằng hotspot, bạn KHÔNG cần viết lại cả hệ thống.

Bạn cần:

- tách compose theo vai trò máy
- đổi các endpoint cross-machine sang IP thật
- sửa Kafka advertised listener
- sửa `sensor.asn_mappings`
- sửa `protected_assets.display_url`
- mở firewall cho các cổng cần thiết

Nếu làm đúng theo tài liệu này, bạn sẽ giữ được cơ chế demo hiện tại mà không cần VMware và không cần router thật.

## 18. Cấu hình mẫu theo IP hiện tại

Nếu tạm thời dùng:

- Core: `172.20.10.13`
- Edge: `172.20.10.2`
- Attacker: `172.20.10.14`

Thì giá trị quan trọng nhất là:

### Core

- Kafka advertised listener external: `172.20.10.13:9092`

### Edge

- `NIDS_KAFKA_BOOTSTRAP=172.20.10.13:9092`
- gateway host URL: `http://172.20.10.2:8088`
- `sensor.asn_mappings` cho `172.20.10.0/28`

### Attacker

- `ATTACK_CONSOLE_TARGETS` target tới `http://172.20.10.2:8088/`

## 19. De xuat moi de quan ly cau hinh

Tai lieu nay dang mo ta theo cach "file nao sua gi". Cach do dung de hieu he thong,
nhung khong phai cach van hanh tot nhat khi ban phai doi IP, doi hotspot, doi may.

Neu tiep tuc lam thu cong, ban se gap dung 3 van de:

- cung mot thong tin bi lap o `kafka-docker-compose.yml`, `system_config.yaml`, env service, va default trong code
- rat de sua sot khi thay IP `core`, `edge`, `attacker`
- rat kho nhin tong quan vi khong co "single source of truth"

Tu bay gio nen doi sang mo hinh:

1. Mot file inventory trung tam
2. Mot file overlay sinh ra tu inventory
3. Ba file compose sinh ra theo vai tro may
4. Khong sua tay `system_config.yaml` cho deployment nua

### 19.1 File nguon cau hinh duy nhat

Dung file:

- `NIDS-RealTime-System/deploy/multi_machine/inventory.example.yaml`

Ban copy file nay thanh file rieng cua ban, vi du:

- `NIDS-RealTime-System/deploy/multi_machine/inventory.hotspot.yaml`

Trong file do, ban chi can doi:

- IP may `core`
- IP may `edge`
- IP may `attacker`
- subnet hotspot
- cac port ben ngoai

Day la file mo ta ca deployment, KHONG phai file rieng cho tung may.

Nghia la:

- ca 3 may dung cung mot noi dung inventory
- khac nhau chi o cho may nao thi chay compose role do
- core chay `compose.core.generated.yml`
- edge chay `compose.edge.generated.yml`
- attacker chay `compose.attacker.generated.yml`

Trong `inventory.example.yaml`, cac section sau la tuy chon:

- `protected_assets`
- `attack_console_targets`

Neu ban bo trong 2 section nay, script se tu sinh gia tri dung theo:

- `machines.edge.ip`
- `network.protected_host_cidr`
- `ports.gateway`

Do do, trong case thong thuong ban chi can doi:

- IP may `core`
- IP may `edge`
- IP may `attacker`
- subnet hotspot
- cac port ben ngoai

### 19.2 Script sinh cau hinh

Repo da co them script:

- `NIDS-RealTime-System/deploy/multi_machine/generate_configs.py`

Lenh chay:

```powershell
python NIDS-RealTime-System/deploy/multi_machine/generate_configs.py --inventory NIDS-RealTime-System/deploy/multi_machine/inventory.hotspot.yaml
```

Script se sinh:

- `NIDS-RealTime-System/deploy/multi_machine/generated/shared.overlay.yaml`
- `NIDS-RealTime-System/docker/compose.core.generated.yml`
- `NIDS-RealTime-System/docker/compose.edge.generated.yml`
- `NIDS-RealTime-System/docker/compose.attacker.generated.yml`
- `NIDS-RealTime-System/deploy/multi_machine/generated/core-firewall.ps1`
- `NIDS-RealTime-System/deploy/multi_machine/generated/edge-firewall.ps1`
- `NIDS-RealTime-System/deploy/multi_machine/generated/attacker-firewall.ps1`
- `NIDS-RealTime-System/deploy/multi_machine/generated/summary.md`

Neu ban moi setup rieng may A truoc, chua biet IP may `edge` va `attacker`, co the dung inventory toi thieu cho role `core`, vi du:

- `NIDS-RealTime-System/deploy/multi_machine/inventory.laptop-a.core.yaml`

Lenh chay:

```powershell
python NIDS-RealTime-System/deploy/multi_machine/generate_configs.py --inventory NIDS-RealTime-System/deploy/multi_machine/inventory.laptop-a.core.yaml --role core
```

Lenh nay van sinh:

- `NIDS-RealTime-System/deploy/multi_machine/generated/shared.overlay.yaml`
- `NIDS-RealTime-System/docker/compose.core.generated.yml`
- `NIDS-RealTime-System/deploy/multi_machine/generated/core-firewall.ps1`
- `NIDS-RealTime-System/deploy/multi_machine/generated/summary.md`

Luc da co IP may `edge` va `attacker`, ban bo sung lai inventory roi chay lai script de sinh day du ca 3 role.

### 19.3 Vi sao cach nay gon hon

- ban chi sua 1 file inventory
- overlay se override nhung phan ma env truoc day khong cover du, nhu `sensor.asn_mappings` va `protected_assets.display_url`
- compose theo vai tro may duoc sinh tu mot nguon, khong can sua tung service bang tay
- khi doi hotspot, ban chay lai script la co bo config moi

### 19.4 Overlay config moi

He thong da ho tro env:

- `NIDS_CONFIG_OVERLAY`

Bien nay cho phep nap them 1 hoac nhieu file YAML overlay truoc khi ap env override.

Dieu nay co nghia:

- `system_config.yaml` tiep tuc giu vai tro base default commit trong repo
- deployment-specific config dua vao `shared.overlay.yaml`
- khong can sua tay file goc moi lan doi may

### 19.5 Khuyen nghi van hanh

Tu luc nay, de setup da may, thu tu dung nen la:

1. sua `inventory.hotspot.yaml`
2. chay `generate_configs.py`
3. copy hoac commit file inventory do sang cac may con lai
4. tren moi may, chay `generate_configs.py` tu cung mot inventory
5. chay script firewall dung voi tung may
6. chay `compose.*.generated.yml` theo vai tro may

Khong nen:

- sua truc tiep `kafka-docker-compose.yml` cho tung lan demo
- sua truc tiep `system_config.yaml` cho deployment hotspot
- hardcode lai `DEFAULT_ASSETS` trong code chi de doi IP
