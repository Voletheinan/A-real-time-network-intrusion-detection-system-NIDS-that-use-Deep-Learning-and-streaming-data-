from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from app.services.broker_service import BrokerService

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
async def predict(request: PredictionRequest):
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