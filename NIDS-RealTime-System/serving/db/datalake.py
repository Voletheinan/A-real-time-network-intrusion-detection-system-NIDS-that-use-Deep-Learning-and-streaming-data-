import os
import pandas as pd
from datetime import datetime

# Tạo thư mục Data nếu chưa có
BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DATA_DIR = os.path.join(BASE_DIR, "Data", "raw")
os.makedirs(DATA_DIR, exist_ok=True)

def save_to_parquet(features: list[float], label: str):
    """Lưu dữ liệu thô vào file Parquet theo ngày"""
    try:
        # Tạo tên file theo ngày (ví dụ: raw_data_2026-03-19.parquet)
        date_str = datetime.now().strftime("%Y-%m-%d")
        file_path = os.path.join(DATA_DIR, f"raw_data_{date_str}.parquet")

        # Tạo 1 dòng dữ liệu
        data = {
            "timestamp": [datetime.now().strftime("%Y-%m-%d %H:%M:%S")],
            "features": [str(features)], # Chuyển mảng thành string để dễ lưu
            "prediction": [label]
        }
        df = pd.DataFrame(data)

        # Nếu file đã tồn tại thì ghi nối thêm (append), chưa có thì tạo mới
        if os.path.exists(file_path):
            existing_df = pd.read_parquet(file_path)
            updated_df = pd.concat([existing_df, df], ignore_index=True)
            updated_df.to_parquet(file_path, engine='pyarrow', index=False)
        else:
            df.to_parquet(file_path, engine='pyarrow', index=False)
            
        print(f"[+] Đã cất raw data vào Data Lake (Parquet)")
    except Exception as e:
        print(f"[-] Lỗi khi lưu file Parquet: {e}")