from fastapi import APIRouter, HTTPException, Depends
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from jose import jwt, JWTError
from pydantic import BaseModel
from services.broker_service import BrokerService

SECRET_KEY = "your-secret-key-here"
ALGORITHM = "HS256"

security = HTTPBearer()

def get_current_user(credentials: HTTPAuthorizationCredentials = Depends(security)):
    try:
        payload = jwt.decode(credentials.credentials, SECRET_KEY, algorithms=[ALGORITHM])
        email: str = payload.get("sub")
        if email is None:
            raise HTTPException(status_code=401, detail="Invalid authentication credentials")
    except JWTError:
        raise HTTPException(status_code=401, detail="Invalid authentication credentials")
    return email

router = APIRouter()

# KHỞI TẠO SERVICE (Chỉ chạy 1 lần khi start API)
broker_service = BrokerService()

class PredictionRequest(BaseModel):
    features: list[float]

class PredictionResponse(BaseModel):
    status: str
    prediction: str
    confidence: float

@router.post("/predict", response_model=PredictionResponse)
async def predict(request: PredictionRequest, current_user: str = Depends(get_current_user)):
    try:
        # Ném mảng features qua cho BrokerService tính toán
        label, conf = broker_service.predict_traffic(request.features)

        # TODO: Lưu cảnh báo vào MongoDB nếu kết quả là "Attack"
        # TODO: Gửi kết quả real-time lên Dashboard qua WebSocket

        return {
            "status": "success", 
            "prediction": label, 
            "confidence": conf
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Lỗi khi xử lý dự đoán: {str(e)}")