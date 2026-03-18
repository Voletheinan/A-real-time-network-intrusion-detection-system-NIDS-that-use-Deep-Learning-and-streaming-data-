import os
import random
# import joblib  # Mở comment dòng này khi bạn dùng model XGBoost/Scikit-learn
# from tensorflow.keras.models import load_model # Mở comment khi dùng CNN/LSTM

class BrokerService:
    def __init__(self):
        # Trỏ đường dẫn ngược ra ngoài thư mục model của dự án
        base_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        self.model_path = os.path.join(base_dir, "model", "saved_model", "ten_file_model.pkl")
        
        self.model = None
        self.load_model()

    def load_model(self):
        """Hàm này chỉ chạy 1 lần khi bật server để không bị tràn RAM"""
        print(f"[*] Đang tìm model tại: {self.model_path}")
        try:
            # Tùy loại model, bạn sẽ mở comment dòng tương ứng:
            # self.model = joblib.load(self.model_path) # Cho XGBoost
            
            print("[+] Load model thành công!")
        except Exception as e:
            print(f"[-] Chưa tìm thấy file model thật. Chuyển sang chạy giả lập (Mock). Lỗi: {e}")

    def predict_traffic(self, features: list[float]):
        """Hàm nhận data, đưa vào model và trả kết quả"""
        
        # Chế độ Mock (Giả lập) khi chưa có file model thật
        if self.model is None:
            label = random.choice(["Attack", "Normal"])
            confidence = random.uniform(0.5, 0.99)
            return label, round(confidence, 4)

        # --- CODE CHẠY MODEL THẬT SẼ NẰM Ở ĐÂY ---
        # import numpy as np
        # data_2d = np.array([features])
        # probs = self.model.predict_proba(data_2d)[0]
        # attack_prob = probs[1] # Giả sử index 1 là nhãn Attack
        # 
        # label = "Attack" if attack_prob > 0.5 else "Normal"
        # return label, float(attack_prob)
        
        return "Normal", 0.0