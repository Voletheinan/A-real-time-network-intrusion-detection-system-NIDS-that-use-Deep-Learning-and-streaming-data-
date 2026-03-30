from pymongo import MongoClient

# Link kết nối đã được cập nhật theo đúng cấu hình của file docker-compose.yml
# Cú pháp: mongodb://[username]:[password]@[host]:[port]/?authSource=admin
MONGO_URL = "mongodb://admin:password@localhost:27018/?authSource=admin"

try:
    # Kết nối với timeout 3 giây
    client = MongoClient(MONGO_URL, serverSelectionTimeoutMS=3000)
    
    # Ép nó gửi thử một lệnh ping để chắc chắn là đã kết nối được vào bên trong
    client.admin.command('ping')
    
    # Trỏ đúng vào database tên là "nids" theo yêu cầu của team
    db = client["nids"]
    alerts_collection = db["alerts"]
    print("[+] Ổ cắm MongoDB (Docker) đã kết nối thành công!")
    
except Exception as e:
    print(f"[-] Không thể kết nối tới MongoDB. Lỗi: {e}")
    alerts_collection = None