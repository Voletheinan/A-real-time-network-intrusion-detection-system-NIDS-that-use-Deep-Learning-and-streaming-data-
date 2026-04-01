import os
import sys
import random
import numpy as np
from datetime import datetime
# from tensorflow.keras.models import load_model 

# --- THIẾT LẬP ĐƯỜNG DẪN XUYÊN THƯ MỤC ---
# broker_service.py đang ở: NIDS-RealTime-System/serving/services/
current_dir = os.path.dirname(os.path.abspath(__file__)) # Thư mục services/
serving_dir = os.path.dirname(current_dir)               # Thư mục serving/
root_dir = os.path.dirname(serving_dir)                  # Thư mục gốc NIDS-RealTime-System/

# Khai báo thư mục gốc cho Python biết để nó tìm được thư mục "ml"
if root_dir not in sys.path:
    sys.path.append(root_dir)

# --- IMPORT TỪ THƯ MỤC AI (ml) ---
# from ml.model.cnn_lstm import build_cnn_lstm
# from ml.model.features import FEATURE_COLUMNS
FEATURE_COLUMNS = ["packet_size", "frequency", "time_window"]  # Dummy for testing

# --- IMPORT TỪ KHO LƯU TRỮ CỦA API ---
# from db.mongodb import alerts_collection
# from db.datalake import save_to_parquet
# from db.elastic import send_log_to_es

class BrokerService:
    def __init__(self):
        # Chỉ định nơi lưu model chính là thư mục ml/model_store/ của team bạn
        self.model_path = os.path.join(root_dir, "ml", "model_store", "nids_model.keras")
        self.model = None
        # self.load_model()  # Comment out to avoid loading

    def load_model(self):
        print("[*] Mock: Không load model TensorFlow để test API.")
        self.model = None  # Mock model

    def predict_traffic(self, features: list[float]):
        """Hàm dự đoán và phân luồng lưu trữ"""
        # 1. AI DỰ ĐOÁN - Mock for testing
        label = random.choice(["Normal", "Attack"])
        confidence = round(random.uniform(0.5, 1.0), 4)

        # 2. PHÂN LUỒNG LƯU TRỮ - Mock for testing
        # save_to_parquet(features, label)

        if label == "Attack":
            # alert_data = {
            #     "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            #     "prediction": label,
            #     "confidence": confidence,
            #     "source": "FastAPI_CNN_LSTM"
            # }
            # if alerts_collection is not None:
            #     try:
            #         alerts_collection.insert_one(alert_data)
            #         print(f"[!] (MongoDB) Đã cất cảnh báo ATTACK - Độ tin cậy: {confidence}")
            #     except Exception:
            #         pass
            # else:
            print(f"[!] Mock alert for ATTACK - Độ tin cậy: {confidence}")
            print(f"[!] Bắt được ATTACK ({confidence}) nhưng chưa có DB để lưu!")
        
        # send_log_to_es(action="Predict_Traffic", details=log_msg, status="INFO")  # Mock: không gửi log

        return label, confidence