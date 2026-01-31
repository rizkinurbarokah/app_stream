import psycopg2
from config import settings
from loguru import logger

def get_connection():
    return psycopg2.connect(
        user=settings.POSTGRES_USER,
        password=settings.POSTGRES_PASSWORD,
        host=settings.POSTGRES_HOST,
        port=settings.POSTGRES_PORT,
        database=settings.POSTGRES_DB
    )

def init_db():
    query = f"""
    CREATE TABLE IF NOT EXISTS {settings.POSTGRES_TABLE} (
        id SERIAL PRIMARY KEY,
        batch_time TIMESTAMP,
        transaction_count INT,
        total_amount DECIMAL(12, 2)
    );
    """
    try:
        conn = get_connection()
        cur = conn.cursor()
        cur.execute(query)
        conn.commit()
        cur.close()
        conn.close()
        logger.info("Database initialized successfully.")
    except Exception as e:
        logger.error(f"DB Init Error: {e}")