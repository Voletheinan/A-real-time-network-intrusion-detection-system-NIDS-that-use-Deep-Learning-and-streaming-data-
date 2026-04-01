from pydantic import BaseSettings

class Settings(BaseSettings):
    # Database settings
    DATABASE_URL: str = "mongodb://localhost:27017/nids"
    
    # Model settings
    MODEL_PATH: str = "path/to/your/model"
    
    # Other settings
    DEBUG: bool = True

    class Config:
        env_file = ".env"

settings = Settings()