# Huấn luyện và quản lý model

Tài liệu này mô tả cách hệ thống bootstrap model, train lại CNN-LSTM, promote active artifacts và reload model trong runtime.

## 1. Hệ thống tìm model như thế nào

`serving/api.py` gọi `ml/inference/artifacts.py::ensure_active_model_artifacts()` để đảm bảo có đủ:

- `active_model.keras`
- `active_scaler.joblib`
- `active_metadata.json`

Theo `configs/system_config.yaml`, các đường dẫn active mặc định là:

- `NIDS-RealTime-System/ml/model_store/active_model.keras`
- `NIDS-RealTime-System/ml/model_store/active_scaler.joblib`
- `NIDS-RealTime-System/ml/model_store/active_metadata.json`

Nếu active artifacts chưa tồn tại, code sẽ thử copy từ seed artifacts:

- `Data/models/cnn_lstm_luflow.keras`
- `Data/processed_data/standard_scaler.joblib`
- `Data/models/model_metadata.json`

## 2. Trạng thái hiện tại của repo

Trong snapshot hiện tại:

- Có `Data/models/cnn_lstm_luflow.keras`
- Có `Data/models/model_metadata.json`
- Không thấy `Data/processed_data/standard_scaler.joblib`
- Chưa có thư mục `NIDS-RealTime-System/ml/model_store/`

Điều này có nghĩa là:

- lần bootstrap đầu tiên sẽ thất bại nếu bạn chưa bổ sung seed scaler
- hoặc bạn cần tự chuẩn bị sẵn active artifacts trong `ml/model_store/`

## 3. Dữ liệu đầu vào cho training

Script training chính là:

```text
NIDS-RealTime-System/ml/training/train_cnn_lstm.py
```

Script này nhận:

- file `.csv` hoặc `.parquet`
- cột `label`
- đủ các feature theo schema đang cấu hình

Với schema mặc định `full`, dataset phải có 15 cột:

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

## 4. Train thủ công từ dataset

Từ thư mục `NIDS-RealTime-System/`:

```powershell
python -m ml.training.train_cnn_lstm --data <duong-dan-toi-dataset.csv-hoac-parquet> --config configs/system_config.yaml
```

Kết quả:

- model candidate được ghi vào `ml/model_store/candidates/`
- scaler candidate được ghi vào `ml/model_store/candidates/`
- metadata candidate được ghi vào `ml/model_store/candidates/`
- nếu `f1_macro` tốt hơn active model hiện tại, candidate sẽ được promote thành:
  - `ml/model_store/active_model.keras`
  - `ml/model_store/active_scaler.joblib`
  - `ml/model_store/active_metadata.json`

Ngoài ra script còn:

- log metric vào MLflow
- cố gắng register model vào model registry

## 5. Retrain từ MongoDB

Pipeline retrain:

```powershell
cd NIDS-RealTime-System
python -m pipeline.retrain_pipeline --config configs/system_config.yaml
```

Pipeline này sẽ:

1. Đọc dữ liệu đã được gán nhãn trong MongoDB từ:
   - `predictions`
   - `detected_attacks`
2. Lọc các bản ghi phù hợp cho training.
3. Ghi dataset tổng hợp vào `pipeline/artifacts/retrain_dataset_*.parquet`.
4. Gọi lại training script.
5. Promote model mới nếu tốt hơn.

## 6. Điều kiện để retrain có ý nghĩa

Theo code hiện tại:

- label phải là số nguyên liên tiếp, zero-based
- training cần ít nhất 2 lớp
- retrain chỉ dùng sample đạt điều kiện confidence/status

Các nhãn mạnh nhất là:

- `ground_truth`
- `confirmed_human`

Khi `training.require_ground_truth_for_retrain` bật, pipeline sẽ không lấy sample auto-label yếu.

## 7. Continuous learning

Service:

```text
NIDS-RealTime-System/orchestration/continuous_learning.py
```

Nó sẽ:

- kiểm tra định kỳ số lượng attack sample đủ điều kiện
- nếu đủ `training.min_attack_samples`, chạy `pipeline.retrain_pipeline`
- nếu model mới được promote, gọi `POST /reload-model` lên inference API
- gửi event vào topic `network-model-retrain`

Trong demo ngắn, service này không bắt buộc.

## 8. Reload model trong runtime

Sau khi thay active artifacts, có thể reload mà không cần restart container:

```powershell
Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:8000/reload-model"
```

Kiểm tra metrics:

```powershell
Invoke-RestMethod -Method Get -Uri "http://127.0.0.1:8000/metrics"
```

## 9. Hai cách chuẩn bị artifact để Docker chạy được

### Cách 1: Seed bootstrap

Đặt đủ:

- `Data/models/cnn_lstm_luflow.keras`
- `Data/processed_data/standard_scaler.joblib`
- `Data/models/model_metadata.json`

Đây là cách khớp nhất với compose hiện tại.

### Cách 2: Active artifacts có sẵn

Đặt trực tiếp:

- `NIDS-RealTime-System/ml/model_store/active_model.keras`
- `NIDS-RealTime-System/ml/model_store/active_scaler.joblib`
- `NIDS-RealTime-System/ml/model_store/active_metadata.json`

Khi đó inference API có thể chạy dù seed scaler không tồn tại.

## 10. Khi nào nên dùng cách nào

- Nếu bạn đã có file model/scaler đã train sẵn từ trước: dùng active artifacts.
- Nếu bạn muốn demo theo đúng ý tưởng "bootstrap từ seed model": dùng seed artifacts.
- Nếu bạn muốn cải tiến model trong quá trình làm đồ án: chạy training thủ công hoặc retrain pipeline rồi reload model.
