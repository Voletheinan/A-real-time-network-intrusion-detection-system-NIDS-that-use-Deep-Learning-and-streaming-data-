from elasticsearch import Elasticsearch
from datetime import datetime

# Kết nối tới Elasticsearch (Cổng mặc định là 9200)
ES_URL = "http://localhost:9200"

try:
    es_client = Elasticsearch(ES_URL, request_timeout=3)
    if es_client.ping():
        print("[+] Ổ cắm Elasticsearch đã sẵn sàng!")
    else:
        es_client = None
except Exception:
    print("[-] Chưa bật Elasticsearch. Tạm thời bỏ qua ghi Log.")
    es_client = None

def send_log_to_es(action: str, details: str, status: str = "INFO"):
    """Hàm gửi nhật ký (Log) lên Elasticsearch"""
    if es_client is None:
        return # Nếu không có ES thì âm thầm bỏ qua

    log_doc = {
        "timestamp": datetime.now().isoformat(),
        "level": status,
        "action": action,
        "details": details
    }
    
    try:
        # Lưu vào một index (giống như database) tên là "nids-logs"
        es_client.index(index="nids-logs", document=log_doc)
    except Exception as e:
        print(f"[-] Lỗi gửi log lên ES: {e}")