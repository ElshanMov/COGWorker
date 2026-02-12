"""
Raster Worker Configuration
Bütün konfiqurasiya env variable-lardan oxunur.
K8s ConfigMap/Secret ilə inject olunacaq.
"""
import os

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

class Config:
    # ─── Kafka ────────────────────────────────────────────
    KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "minio-events")
    KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "raster-worker-group")
    KAFKA_AUTO_OFFSET_RESET = os.getenv("KAFKA_AUTO_OFFSET_RESET", "latest")

    # ─── MinIO ────────────────────────────────────────────
    MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
    MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
    MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
    MINIO_SECURE = os.getenv("MINIO_SECURE", "false").lower() == "true"

    MINIO_RAW_BUCKET = os.getenv("MINIO_RAW_BUCKET", "raster-files")
    MINIO_COG_BUCKET = os.getenv("MINIO_COG_BUCKET", "raster-cog-files")

    # ─── .NET API ─────────────────────────────────────────
    API_BASE_URL = os.getenv("API_BASE_URL", "https://localhost:7107/pipeline/api/v1")

    # ─── SignalR ──────────────────────────────────────────
    SIGNALR_HUB_URL = os.getenv("SIGNALR_HUB_URL", "https://localhost:7107/hub/raster-upload")

    # ─── Worker ───────────────────────────────────────────
    TEMP_DIR = os.getenv("TEMP_DIR", "/tmp/raster-worker")
    MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))
    LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
