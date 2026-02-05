import os
from dotenv import load_dotenv

load_dotenv()

class Config:
    HOST = os.getenv("HOST", "0.0.0.0")
    PORT = int(os.getenv("PORT", "8000"))
    LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
    
    NOTIFICATION_INTERVAL = int(os.getenv("NOTIFICATION_INTERVAL", "10"))
    SHUTDOWN_TIMEOUT = int(os.getenv("SHUTDOWN_TIMEOUT", "1800"))
    SHUTDOWN_LOG_INTERVAL = int(os.getenv("SHUTDOWN_LOG_INTERVAL", "30"))
    
    USE_REDIS = os.getenv("USE_REDIS", "false").lower() == "true"
    REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
    REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
    REDIS_DB = int(os.getenv("REDIS_DB", "0"))
    REDIS_PASSWORD = os.getenv("REDIS_PASSWORD")

config = Config()
