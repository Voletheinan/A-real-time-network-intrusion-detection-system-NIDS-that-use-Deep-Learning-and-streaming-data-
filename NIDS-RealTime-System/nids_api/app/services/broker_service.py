import os
import sys
import random
import numpy as np
from datetime import datetime
from tensorflow.keras.models import load_model 

# --- THIẾT LẬP ĐƯỜNG DẪN XUYÊN THƯ MỤC ---
# broker_service.py đang ở: NIDS-RealTime-System/nids_api/app/services/
current_dir = os.path.dirname(os.path.abspath(__file__)) # Thư mục services/
app_dir = os.path.dirname(current_dir)                   # Thư mục app/
api_dir = os.path.dirname(app_dir)                       # Thư mục nids_api/
root_dir = os.path.dirname(api_dir)                      # Thư mục gốc NIDS-RealTime-System/

# Khai báo thư mục gốc cho Python biết để nó tìm được thư mục "ml"
if root_dir not in sys.path:
    sys.path.append(root_dir)

# --- IMPORT TỪ THƯ MỤC AI (ml) ---
from ml.model.cnn_lstm import build_cnn_lstm
from ml.model.features import FEATURE_COLUMNS

# --- IMPORT TỪ KHO LƯU TRỮ CỦA API ---
from app.db.mongodb import alerts_collection
from app.db.datalake import save_to_parquet
from app.db.elastic import send_log_to_es

class BrokerService:
    def __init__(self):
        # Chỉ định nơi lưu model chính là thư mục ml/model_store/ của team bạn
        self.model_path = os.path.join(root_dir, "ml", "model_store", "nids_model.keras")
        self.model = None
        self.load_model()

    def load_model(self):
        print(f"[*] Đang tìm model AI tại: {self.model_path}")
        if os.path.exists(self.model_path):
            try:
                self.model = load_model(self.model_path) 
                print("[+] Đã load thành công model cũ!")
            except Exception as e:
                print(f"[-] Lỗi khi load file model: {e}")
        else:
            print("[!] Chưa có file Keras. Đang khởi tạo BỘ NÃO MỚI (CNN-LSTM)...")
            try:
                # Đếm số lượng đặc trưng từ file features.py
                num_features = len(FEATURE_COLUMNS)
                num_classes = 2 # 0: Normal, 1: Attack
                
                # Khởi tạo model từ code của team bạn
                self.model = build_cnn_lstm(num_features=num_features, num_classes=num_classes)
                
                # Lưu file .keras vào thư mục ml/model_store/
                os.makedirs(os.path.dirname(self.model_path), exist_ok=True)
                self.model.save(self.model_path)
                print(f"[+] Đã tạo não mới và cất vào: {self.model_path}")
            except Exception as e:
                print(f"[-] Lỗi khi khởi tạo model: {e}")

    def predict_traffic(self, features: list[float]):
        """Hàm dự đoán và phân luồng lưu trữ"""
        # 1. AI DỰ ĐOÁN
        if self.model is None:
            label = "Normal"
            confidence = 0.0
        else:
            try:
                # Ép kiểu dữ liệu về dạng ma trận 3D chuẩn bị cho Conv1D
                input_data = np.array(features, dtype=np.float32).reshape(1, 1, len(features))
                prediction = self.model.predict(input_data, verbose=0)
                
                class_idx = np.argmax(prediction[0])
                confidence = round(float(np.max(prediction[0])), 4)
                
                if class_idx == 0:
                    label = "Normal"
                else:
                    label = "Attack"
            except Exception as e:
                print(f"[-] Lỗi model khi dự đoán: {e}")
                label = "Normal"
                confidence = 0.0

        # 2. PHÂN LUỒNG LƯU TRỮ
        save_to_parquet(features, label)

        if label == "Attack":
            alert_data = {
                "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "prediction": label,
                "confidence": confidence,
                "source": "FastAPI_CNN_LSTM"
            }
            if alerts_collection is not None:
                try:
                    alerts_collection.insert_one(alert_data)
                    print(f"[!] (MongoDB) Đã cất cảnh báo ATTACK - Độ tin cậy: {confidence}")
                except Exception:
                    pass
            else:
                print(f"[!] Bắt được ATTACK ({confidence}) nhưng chưa có DB để lưu!")
        
        log_msg = f"Đã quét 1 gói tin. Kết quả: {label} (Độ tin cậy: {confidence})"
        send_log_to_es(action="Predict_Traffic", details=log_msg, status="INFO")

        return label, confidence