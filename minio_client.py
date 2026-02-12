"""
MinIO Client — orijinal .tif yükləmə və COG upload.
"""
import os
import logging
import urllib3
from minio import Minio
from config import Config

logger = logging.getLogger(__name__)


class MinioClient:
    def __init__(self):
        self.http_client = urllib3.PoolManager(
            cert_reqs='CERT_NONE',
        )
        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

        self.client = Minio(
            endpoint=Config.MINIO_ENDPOINT,
            access_key=Config.MINIO_ACCESS_KEY,
            secret_key=Config.MINIO_SECRET_KEY,
            secure=Config.MINIO_SECURE,
            http_client=self.http_client,
        )
        self._ensure_cog_bucket()

    def _ensure_cog_bucket(self):
        """COG bucket yoxdursa yarat."""
        if not self.client.bucket_exists(Config.MINIO_COG_BUCKET):
            self.client.make_bucket(Config.MINIO_COG_BUCKET)
            logger.info(f"Bucket yaradıldı: {Config.MINIO_COG_BUCKET}")

    def download_raw(self, object_key: str, local_path: str) -> str:
        """
        Orijinal .tif faylını MinIO-dan yüklə.

        Args:
            object_key: "azeriqaz/10.00x10.00/ukraineodessa/ukraineodessa.tif"
            local_path: "/tmp/raster-worker/ukraineodessa.tif"

        Returns:
            local_path
        """
        os.makedirs(os.path.dirname(local_path), exist_ok=True)

        logger.info(f"MinIO-dan yüklənir: {Config.MINIO_RAW_BUCKET}/{object_key}")
        self.client.fget_object(Config.MINIO_RAW_BUCKET, object_key, local_path)
        logger.info(f"Yükləndi: {local_path} ({os.path.getsize(local_path)} bytes)")

        return local_path

    def upload_cog(self, local_path: str, object_key: str) -> str:
        """
        COG faylını MinIO-ya yüklə — eyni path struktur, fərqli bucket.

        Args:
            local_path: "/tmp/raster-worker/ukraineodessa_cog.tif"
            object_key: "azeriqaz/10.00x10.00/ukraineodessa/ukraineodessa.tif"

        Returns:
            COG-un tam path-i: "s3://raster-cog-files/azeriqaz/..."
        """
        file_size = os.path.getsize(local_path)

        logger.info(f"COG yüklənir: {Config.MINIO_COG_BUCKET}/{object_key} ({file_size} bytes)")
        self.client.fput_object(
            Config.MINIO_COG_BUCKET,
            object_key,
            local_path,
            content_type="image/tiff",
        )

        cog_path = f"s3://{Config.MINIO_COG_BUCKET}/{object_key}"
        logger.info(f"COG yükləndi: {cog_path}")

        return cog_path

    def cleanup(self, *paths: str):
        """Temp faylları sil."""
        for path in paths:
            try:
                if path and os.path.exists(path):
                    os.remove(path)
                    logger.debug(f"Silindi: {path}")
            except OSError as e:
                logger.warning(f"Silinmə xətası: {path} — {e}")
