from datetime import datetime, timedelta
from typing import Optional

from jose import JWTError, jwt
from passlib.context import CryptContext
from pydantic import BaseModel

try:
    from db.mongodb import db  # Import MongoDB db instance
except ImportError:
    db = None

# Hardcoded fallback if DB not available
ADMIN_EMAIL = "admin@example.com"
ADMIN_PASSWORD_HASH = "$pbkdf2-sha256$29000$BaBUKsU4J0QopdSa0xqj1A$fJDim3krHRVdf.fJTKRNS.5IZICBCt.YqvTIlytS/m8"  # Admin123!

# Password hashing
pwd_context = CryptContext(schemes=["pbkdf2_sha256"], deprecated="auto")

# JWT settings
SECRET_KEY = "your-secret-key-here"  # Change in production
ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = 30

class Token(BaseModel):
    access_token: str
    token_type: str

class TokenData(BaseModel):
    email: Optional[str] = None

def verify_password(plain_password: str, hashed_password: str) -> bool:
    return pwd_context.verify(plain_password, hashed_password)

def get_password_hash(password: str) -> str:
    return pwd_context.hash(password)

def create_access_token(data: dict, expires_delta: Optional[timedelta] = None):
    to_encode = data.copy()
    if expires_delta:
        expire = datetime.utcnow() + expires_delta
    else:
        expire = datetime.utcnow() + timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
    to_encode.update({"exp": expire})
    encoded_jwt = jwt.encode(to_encode, SECRET_KEY, algorithm=ALGORITHM)
    return encoded_jwt

def authenticate_user(email: str, password: str) -> Optional[str]:
    # Try to authenticate from MongoDB first
    if db is not None:
        users_collection = db["users"]
        user = users_collection.find_one({"email": email})
        if user and verify_password(password, user["password_hash"]):
            return email
    # Fallback to hardcoded if DB not available or user not found
    if email == ADMIN_EMAIL and verify_password(password, ADMIN_PASSWORD_HASH):
        return email
    return None

def validate_password(password: str) -> bool:
    # 8 chars, upper, lower, special
    if len(password) < 8:
        return False
    has_upper = any(c.isupper() for c in password)
    has_lower = any(c.islower() for c in password)
    has_special = any(not c.isalnum() for c in password)
    return has_upper and has_lower and has_special