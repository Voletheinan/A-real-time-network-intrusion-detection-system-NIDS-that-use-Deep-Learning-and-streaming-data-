**Tổng thể**
Hệ thống được chia thành 3 khối chính:

- `Khối tài sản được bảo vệ`
- `Khối tấn công trong môi trường lab`
- `Khối NIDS giám sát và cảnh báo`

Mục tiêu của hệ thống không phải chặn tự động ngay lập tức, mà là:
- cho traffic đi qua bình thường
- thu thập và phân tích luồng dữ liệu theo thời gian thực
- dùng AI để đánh giá nguy cơ
- hiển thị cảnh báo trên dashboard
- để admin quyết định có chặn hay không

**Kiến trúc tổng thể**
Luồng hệ thống:

```text
Attack Console -> Attacker Service -> Gateway -> Protected Web/Service
                                         |
                                       Sensor
                                         |
                                  Kafka raw topic
                                         |
                                      Flink
                                         |
                                  Inference API
                                         |
                                Prediction Consumer
                                         |
                                 Decision Engine
                                         |
                            MongoDB + Dashboard chính
```

**1. Khối tài sản được bảo vệ**
Khối này đại diện cho hệ thống nội bộ doanh nghiệp nhỏ.

Các thành phần:
- `gateway`
- `protected subnet`
- `protected web/service`

Cơ chế:
- gateway là điểm vào của traffic từ bên ngoài
- phía sau gateway là subnet protected, ví dụ `192.168.1.0/24`
- trong subnet có ít nhất 1 dịch vụ thật để demo, ví dụ `protected-web`
- traffic tấn công sẽ đi tới gateway rồi được chuyển tiếp vào service thật này

Ý nghĩa:
- hệ thống AI không bảo vệ “trừu tượng”
- nó phải bảo vệ một tài sản thật trong lab
- ít nhất phải có 1 web hoặc API thật để chứng minh luồng traffic đi qua

**2. Cơ chế `Protected Assets`**
Đây là phần cấu hình phạm vi cần bảo vệ.

Vai trò:
- không tạo traffic
- không tự capture traffic
- chỉ dùng để xác định tài sản hoặc subnet nào là vùng protected

Dữ liệu nên lưu:
- `asset_id`
- `name`
- `scope_type`: `host` hoặc `subnet`
- `cidr`: ví dụ `192.168.1.10/32` hoặc `192.168.1.0/24`
- `service_type`
- `enabled`
- `priority`

Ý nghĩa hoạt động:
- nếu một flow có `dest_ip` thuộc subnet/IP đã khai báo thì flow đó được coi là traffic nhắm vào tài sản được bảo vệ
- từ đó dashboard có thể hiện rõ “dịch vụ nào đang bị nhắm tới”

Điểm quan trọng:
- nhập subnet chỉ là `policy scope`
- không phải tự động sinh flow hay tự động nhìn thấy traffic

**3. Khối tấn công trong lab**
Khối này phục vụ demo có kiểm soát.

Các thành phần:
- `attack-console`
- `attacker-service`

`Attack Console`
- là web riêng, nên chạy port khác, ví dụ `3001`
- không phải dashboard chính
- chỉ là giao diện điều khiển tấn công

Chức năng:
- chọn target asset
- chọn loại tấn công
- chọn tốc độ
- chọn thời gian
- start/stop attack
- xem lịch sử attack jobs

`Attacker Service`
- là container thực thi traffic thật
- nhận lệnh từ Attack Console
- sinh traffic vào gateway
- không dùng browser của user để flood trực tiếp

Lý do tách riêng:
- dashboard chính chỉ quan sát
- attack console chỉ điều khiển
- attacker service mới là nơi thực thi

**4. Các kiểu tấn công phù hợp**
Với pipeline hiện tại, nên dùng các kiểu tạo dấu hiệu rõ ở tầng flow mạng.

Nên dùng:
- `HTTP flood`
- `login brute-force-like`
- `scan-like traffic`

Không nên dùng:
- SQL injection thật
- exploit thật
- MITM thật
- DDoS ngoài Internet thật

Lý do:
- model hiện tại nhìn flow/features mạng
- không phù hợp để phân tích payload ứng dụng quá sâu

**5. Cơ chế gateway**
Gateway có 2 vai trò:

- chuyển tiếp traffic vào dịch vụ protected
- cung cấp điểm quan sát ổn định cho sensor

Trong phiên bản bạn chốt, gateway không chặn tự động.
Traffic vẫn đi qua bình thường.

Vai trò thực tế trong demo:
- làm điểm vào duy nhất tới protected web
- giúp toàn bộ traffic đáng quan tâm đi qua một chỗ
- sensor có thể quan sát dễ hơn

**6. Cơ chế sensor**
Sensor là thành phần quan trọng nhất nếu muốn dùng traffic thật.

Vai trò:
- quan sát traffic đi qua gateway
- chuyển traffic thành flow/event
- gửi event vào Kafka raw topic

Sensor không cần hiểu toàn bộ hệ thống AI.
Nó chỉ cần tạo raw event đúng schema mà pipeline hiện tại chấp nhận.

Ví dụ các trường cần có:
- `src_ip`
- `dest_ip`
- `src_port`
- `dest_port`
- `proto`
- `bytes_in`
- `bytes_out`
- `num_pkts_in`
- `num_pkts_out`
- `duration`
- `time_start`
- `time_end`
- `entropy`
- `avg_ipt`

Ý nghĩa:
- sensor là cầu nối giữa traffic thật và pipeline hiện tại
- nếu không có sensor, subnet protected chỉ lọc trên luồng giả lập

**7. Khối NIDS hiện tại**
Khối này phần lớn giữ nguyên.

Các container hiện tại nên giữ:
- `kafka`
- `zookeeper`
- `kafka-ui`
- `flink-jobmanager`
- `flink-taskmanager`
- `flink-pipeline`
- `inference-api`
- `inference-worker`
- `prediction-consumer`
- `mongodb`
- `redis`
- `mlflow`
- `dashboard`

Vai trò:
- Kafka nhận raw flow
- Flink xử lý feature
- Inference API dự đoán
- prediction-consumer nhận kết quả
- decision engine kết luận và ghi log
- dashboard hiển thị realtime

**8. Cơ chế dự đoán**
Luồng dự đoán sẽ là:

1. sensor tạo flow event
2. event được gửi vào Kafka raw topic
3. Flink đọc và xử lý
4. inference worker/API dự đoán
5. prediction consumer nhận kết quả
6. decision engine đánh giá nguy cơ

Decision engine sẽ dựa vào:
- `attack_score`
- `predicted_label`
- `dest_ip`
- `dest_ip có thuộc protected scope không`

Kết quả:
- ghi prediction vào Mongo
- nếu nguy cơ cao thì tạo attack record / incident
- gửi dữ liệu cho dashboard chính

**9. Cơ chế hiển thị trên dashboard**
Dashboard chính ở port `3000` chỉ dùng để quan sát.

Nó nên hiển thị:
- tổng số flow
- số cảnh báo
- source IP
- target IP
- asset bị nhắm tới
- score dự đoán
- severity
- attack type dự đoán
- thời gian xảy ra

Điểm quan trọng:
- dashboard không tự tấn công
- dashboard không tự block
- dashboard là nơi AI hỗ trợ admin quan sát và ra quyết định

**10. Cơ chế phản ứng**
Theo hướng bạn chốt, AI chỉ cảnh báo, còn admin quyết định.

Luồng phản ứng:
1. traffic đi qua gateway bình thường
2. AI phân tích và ghi nhận nguy cơ
3. dashboard hiển thị cảnh báo
4. admin xem chi tiết
5. admin chọn hành động

Các hành động có thể có:
- `Ignore`
- `Monitor`
- `Block Source`
- `Rate Limit`
- `Mark Benign`

Ý nghĩa:
- AI là hệ thống hỗ trợ phát hiện
- admin là người quyết định phản ứng
- tránh rủi ro false positive gây chặn nhầm

**11. Cơ chế attack job**
Attack Console nên tạo `attack job`.

Một job nên có:
- `job_id`
- `target_asset_id`
- `target_ip`
- `target_port`
- `attack_type`
- `rate`
- `duration_seconds`
- `status`
- `created_at`

Luồng:
- user bấm start trên web
- attack console gọi attacker service
- attacker service thực thi traffic thật
- khi xong thì cập nhật trạng thái job

**12. Các container mới nên thêm**
Các container mới khuyến nghị:

- `attack-console`
  - web điều khiển tấn công
  - port `3001`

- `attacker`
  - service sinh traffic tấn công

- `gateway`
  - điểm vào của subnet protected

- `sensor`
  - bắt traffic tại gateway và đẩy flow vào Kafka

- `protected-web`
  - web thật trong lab để làm mục tiêu

Có thể thêm sau:
- `protected-api`
- `protected-db`

**13. Những phần hiện tại nên bỏ**
Nên bỏ cơ chế giả lập cũ kiểu:
- tab attack simulation hiện tại
- endpoint tự emit prediction giả lên dashboard

Lý do:
- không đi qua pipeline thật
- quá “demo UI”
- không phản ánh cơ chế NIDS thực

**14. Mô tả vận hành hoàn chỉnh**
Một vòng hoạt động hoàn chỉnh sẽ là:

1. Admin khai báo `192.168.1.0/24` trong `Protected Assets`
2. Trong subnet có `protected-web` tại `192.168.1.10`
3. Admin mở `Attack Console`
4. Chọn `protected-web`
5. Chọn `HTTP flood`
6. Chọn `200 req/s`, `30 giây`
7. Attack Console gửi job cho attacker service
8. Attacker service gửi traffic vào gateway
9. Gateway forward vào protected-web
10. Sensor quan sát traffic tại gateway
11. Sensor aggregate traffic thành flow event
12. Flow event được gửi vào Kafka
13. Flink xử lý feature
14. Inference API dự đoán hành vi
15. prediction-consumer nhận kết quả
16. decision engine kiểm tra:
    - score có cao không
    - `dest_ip` có nằm trong subnet protected không
17. Nếu có nguy cơ:
    - ghi attack/prediction vào Mongo
    - hiển thị cảnh báo lên dashboard
18. Admin xem dashboard và quyết định có chặn nguồn đó hay không

**15. Ý nghĩa học thuật và thực tế**
Kiến trúc này phù hợp để trình bày như sau:

- đây là mô hình `AI-assisted NIDS`
- hệ thống phát hiện bất thường/tấn công theo thời gian thực
- hệ thống có khả năng bảo vệ một cụm tài sản trong subnet được khai báo
- trong môi trường demo, traffic thật được tạo trong lab qua gateway và sensor
- ngoài thực tế, sensor demo có thể được thay bằng:
  - SPAN/mirroring
  - NetFlow/sFlow/IPFIX
  - firewall/router logs
  - host agents

**16. Bản rút gọn để bạn lưu**
Nếu cần một câu mô tả ngắn:

> Hệ thống gồm một subnet tài sản được bảo vệ phía sau gateway, một web điều khiển tấn công trong môi trường lab, một attacker service tạo traffic thật, một sensor thu thập traffic tại gateway và chuyển thành flow cho pipeline Kafka-Flink-AI. AI chỉ đưa ra cảnh báo và đánh giá rủi ro trên dashboard chính; quyết định chặn hay không do admin thực hiện.

Nếu bạn muốn, tôi có thể làm tiếp một bản thứ hai gọn hơn theo kiểu:
- sơ đồ container
- chức năng từng service
- luồng dữ liệu 1 chiều
- luồng quyết định của admin  
để bạn dán thẳng vào `attack-require.md`.
_____
**Mục tiêu**
Hoàn thành một hệ thống lab gồm `Protected Assets`, `Attack Console`, `gateway`, `sensor`, `attacker`, `protected-web`, và nối toàn bộ vào pipeline Kafka/Flink/AI hiện tại, theo mô hình AI chỉ cảnh báo còn admin quyết định chặn.

**Kế hoạch thực hiện**
1. Chốt MVP và phạm vi trước.
- Chỉ làm 1 mục tiêu thật: `protected-web`
- Chỉ làm 1 kiểu attack đầu tiên: `HTTP flood`
- Chỉ làm 1 kiểu protected scope đầu tiên: `host` rồi mới mở rộng `subnet`
- Chỉ làm `alert + admin quyết định`, chưa làm auto-block

2. Giữ nguyên stack hiện tại và cô lập phần mới.
- Không xóa producer giả lập ngay
- Thêm các service mới song song trong compose: `gateway`, `protected-web`, `sensor`, `attacker`, `attack-console`
- Khi luồng mới chạy ổn mới bỏ cơ chế giả lập cũ

3. Thiết kế dữ liệu trước khi code UI.
- `protected_assets`
- `attack_jobs`
- `security_incidents`
- có thể thêm `manual_actions`
- chuẩn hóa trạng thái: `enabled`, `queued`, `running`, `completed`, `failed`, `open`, `reviewed`, `blocked`, `ignored`

4. Thêm mạng Docker cho lab.
- Tạo `external_net`
- Tạo `protected_net` với subnet kiểu `192.168.1.0/24`
- `gateway` nối cả hai mạng
- `protected-web` chỉ nằm trong `protected_net`
- `attacker` chỉ đi vào `gateway`

5. Dựng `protected-web` và `gateway`.
- `protected-web`: Nginx hoặc app web đơn giản
- `gateway`: Nginx reverse proxy
- chỉ publish port của `gateway` ra host
- xác nhận truy cập từ ngoài chỉ đi qua gateway rồi tới protected-web

6. Làm `Attack Console` thành web riêng.
- port riêng như `3001`
- form tạo attack job: target, attack type, rate, duration
- trang lịch sử job
- nút start/stop
- chưa cần đẹp, ưu tiên chạy được

7. Làm `attacker` service.
- nhận job từ `Attack Console`
- phát `HTTP flood` tới `gateway`
- hỗ trợ các tham số `rate`, `duration`, `target`
- log rõ job đang chạy, kết thúc, lỗi
- giai đoạn sau mới thêm `bruteforce-like` và `scan-like`

8. Làm `sensor` service.
- quan sát traffic tại gateway
- gộp request thành flow/event
- map về schema raw hiện tại của pipeline
- gửi vào Kafka raw topic
- đây là bước quan trọng nhất vì nó nối traffic thật với NIDS hiện có

9. Tích hợp `Protected Assets` vào decision path.
- decision engine nhận `dest_ip`
- match `dest_ip` với `protected_assets`
- nếu match thì ghi `incident`
- hiển thị rõ asset nào đang bị nhắm tới
- chưa block tự động

10. Hiển thị cảnh báo trên dashboard chính.
- danh sách incident
- source IP
- target asset
- score
- severity
- thời gian
- trạng thái admin xử lý hay chưa

11. Thêm thao tác admin thủ công.
- `Ignore`
- `Mark Benign`
- `Block Source`
- `Rate Limit`
- trước mắt có thể chỉ ghi DB và cập nhật UI
- bước sau mới nối thật vào gateway nếu cần

12. Kiểm thử theo từng mốc.
- Mốc 1: gateway + protected-web chạy
- Mốc 2: attack-console tạo được job
- Mốc 3: attacker phát traffic thật
- Mốc 4: sensor đẩy flow vào Kafka
- Mốc 5: pipeline dự đoán được
- Mốc 6: dashboard hiện incident đúng target
- Mốc 7: admin thao tác được trên incident

13. Sau khi MVP ổn mới mở rộng.
- thêm `subnet protected` thay vì chỉ `host`
- thêm `protected-api`
- thêm `bruteforce-like`
- thêm `scan-like`
- thêm block/rate-limit thật ở gateway

**Thứ tự code khuyến nghị**
1. `docker-compose` và networks
2. `gateway` + `protected-web`
3. `attack-console`
4. `attacker`
5. `sensor`
6. `protected_assets` storage/API
7. `decision_engine` match protected asset
8. dashboard incident UI
9. admin manual action
10. subnet/CIDR support

**Mốc bàn giao hợp lý**
- `Phase 1`: chạy được lab với `gateway + protected-web`
- `Phase 2`: chạy được attack từ `Attack Console`
- `Phase 3`: sensor bơm được flow thật vào pipeline
- `Phase 4`: dashboard hiện incident theo asset protected
- `Phase 5`: admin xử lý thủ công incident

**Khuyến nghị thực tế**
- Đừng bắt đầu từ `subnet` ngay. Làm `1 host protected` trước.
- Đừng bắt đầu từ nhiều attack type. Làm `HTTP flood` trước.
- Đừng bỏ simulator cũ cho tới khi sensor mới đưa flow thật vào Kafka ổn định.

Nếu muốn, tôi có thể chuyển kế hoạch này thành checklist implementation cụ thể để bạn dán vào [attack-system.md](d:/doan2/RealTimeNIDS-DL-Streaming/attack-system.md).