from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    POSTGRES_USER: str
    POSTGRES_PASSWORD: str
    POSTGRES_DB: str
    POSTGRES_HOST: str
    POSTGRES_PORT: int
    POSTGRES_TABLE:str
    
    KAFKA_BOOTSTRAP_SERVERS: str
    KAFKA_TOPIC: str = "app-stream"

    class Config:
        env_file = ".env"

settings = Settings()