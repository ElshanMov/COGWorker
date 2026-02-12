"""
Event Handler — Kafka eventini alıb bütün pipeline-ı idarə edir.

Flow:
  1. Event filtr (yalnız ObjectCreated:Copy + correlationId)
  2. Idempotency check
  3. .NET API-dan upload məlumatları al
  4. Status: Processing
  5. MinIO-dan .tif yüklə
  6. Status: CogConverting
  7. GDAL → COG çevir
  8. COG-u MinIO-ya yüklə
  9. Status: Analyzing
  10. Statistika hesabla
  11. Statistika .NET servisə göndər
  12. STAC Item yarat + göndər
  13. Status: Success
"""
import os
import json
import logging
from urllib.parse import unquote

from config import Config
from minio_client import MinioClient
from cog_converter import convert_to_cog
from stats_calculator import calculate_statistics
from api_client import ApiClient
from stac_builder import build_stac_item

logger = logging.getLogger(__name__)

# ─── Status Constants ─────────────────────────────────────

STATUS_PROCESSING = "Processing"
STATUS_COG_CONVERTING = "CogConverting"
STATUS_ANALYZING = "Analyzing"
STATUS_SUCCESS = "Success"
STATUS_PARTIAL_SUCCESS = "PartialSuccess"
STATUS_FAILED = "Failed"


class EventHandler:
    def __init__(self):
        self.minio = MinioClient()
        self.api = ApiClient()

    def handle(self, raw_message: str) -> bool:
        """
        Kafka mesajını emal et.

        Returns:
            True  → offset commit et (uğurlu və ya skip)
            False → commit etmə (retry lazım)
        """
        try:
            event = json.loads(raw_message)
        except json.JSONDecodeError as e:
            logger.error(f"JSON parse xətası: {e}")
            return True  # Pozulmuş mesaj — skip

        # ── Step 1: Event filtr ───────────────────────────
        correlation_id = self._extract_correlation_id(event)
        if not correlation_id:
            return True  # correlationId yoxdur — skip (Put event)

        object_key = self._extract_object_key(event)
        if not object_key:
            logger.warning("Object key tapılmadı, skip")
            return True

        logger.info(f"═══ Pipeline başladı: {correlation_id} ═══")
        logger.info(f"Object: {object_key}")

        # ── Step 2: Idempotency check ────────────────────
        if self.api.is_already_processed(correlation_id):
            logger.info(f"Artıq emal olunub, skip: {correlation_id}")
            return True

        # Temp fayl yolları
        raw_local = os.path.join(Config.TEMP_DIR, correlation_id, "raw.tif")
        cog_local = os.path.join(Config.TEMP_DIR, correlation_id, "cog.tif")

        try:
            # ── Step 3: Upload məlumatları ────────────────
            self._update_status(correlation_id, STATUS_PROCESSING, "Emal başladı...")
            upload_details = self.api.get_upload_details(correlation_id)

            # ── Step 4: MinIO-dan yüklə ──────────────────
            self._update_status(correlation_id, STATUS_PROCESSING, "Orijinal fayl yüklənir...")
            self.minio.download_raw(object_key, raw_local)

            # ── Step 5: COG çevirmə ──────────────────────
            self._update_status(correlation_id, STATUS_COG_CONVERTING, "COG formatına çevrilir...")
            convert_to_cog(raw_local, cog_local)

            # ── Step 6: COG-u MinIO-ya yüklə ─────────────
            self._update_status(correlation_id, STATUS_COG_CONVERTING, "COG yüklənir...")
            cog_path = self.minio.upload_cog(cog_local, object_key)

            # COG path-i DB-ə yaz
            self.api.update_cog_path(correlation_id, cog_path)

            # ── Step 7: Statistika ────────────────────────
            self._update_status(correlation_id, STATUS_ANALYZING, "Statistika hesablanır...")

            try:
                stats = calculate_statistics(cog_local)
                self.api.send_statistics(correlation_id, stats)
            except Exception as e:
                logger.warning(f"Statistika xətası: {e}")
                # Statistika uğursuz olsa da COG hazırdır — PartialSuccess
                self._update_status(
                    correlation_id,
                    STATUS_PARTIAL_SUCCESS,
                    "COG hazırdır, statistika hesablana bilmədi",
                    error_message=str(e),
                )
                return True

            # ── Step 8: STAC Item ─────────────────────────
            self._update_status(correlation_id, STATUS_ANALYZING, "STAC Item yaradılır...")

            try:
                stac_item = build_stac_item(upload_details, cog_path, stats)
                self.api.create_stac_item(stac_item)
            except Exception as e:
                logger.warning(f"STAC yaratma xətası: {e}")
                self._update_status(
                    correlation_id,
                    STATUS_PARTIAL_SUCCESS,
                    "COG hazırdır, STAC yaradıla bilmədi",
                    error_message=str(e),
                    cog_path=cog_path,
                    statistics=stats,
                )
                return True

            # ── Step 9: Uğurlu ────────────────────────────
            self._update_status(
                correlation_id,
                STATUS_SUCCESS,
                "Bütün proseslər tamamlandı!",
                cog_path=cog_path,
                statistics=stats,
            )

            logger.info(f"═══ Pipeline tamamlandı: {correlation_id} ═══")
            return True

        except Exception as e:
            logger.error(f"Pipeline xətası: {correlation_id} — {e}", exc_info=True)
            self._update_status(
                correlation_id,
                STATUS_FAILED,
                "Xəta baş verdi",
                error_message=str(e),
            )
            return True  # Commit et — retry manual olacaq

        finally:
            # Temp faylları təmizlə
            self.minio.cleanup(raw_local, cog_local)
            # Temp qovluğu sil
            temp_dir = os.path.join(Config.TEMP_DIR, correlation_id)
            if os.path.exists(temp_dir):
                try:
                    os.rmdir(temp_dir)
                except OSError:
                    pass

    # ─── Private Methods ──────────────────────────────────

    def _extract_correlation_id(self, event: dict) -> str | None:
        """
        Kafka eventindən correlationId çıxar.
        Yalnız ObjectCreated:Copy eventlərində mövcuddur.
        """
        records = event.get("Records", [])
        if not records:
            return None

        record = records[0]
        event_name = record.get("eventName", "")

        # Yalnız Copy event — metadata set edildikdən sonra gəlir
        if event_name != "s3:ObjectCreated:Copy":
            logger.debug(f"Skip: event={event_name} (Copy deyil)")
            return None

        user_metadata = record.get("s3", {}).get("object", {}).get("userMetadata", {})

        # MinIO metadata key case-insensitive ola bilər
        for key, value in user_metadata.items():
            if key.lower() == "x-amz-meta-correlation-id":
                return value

        logger.debug("Skip: userMetadata-da correlationId yoxdur")
        return None

    def _extract_object_key(self, event: dict) -> str | None:
        """
        Kafka eventindən object key çıxar.
        URL-encoded ola bilər: %2F → /
        """
        records = event.get("Records", [])
        if not records:
            return None

        key = records[0].get("s3", {}).get("object", {}).get("key", "")
        if not key:
            return None

        return unquote(key)  # %2F → /

    def _update_status(
        self,
        correlation_id: str,
        status: str,
        message: str,
        error_message: str = None,
        cog_path: str = None,
        statistics: dict = None,
    ):
        """DB status yenilə + .NET API vasitəsilə UI-a notification göndər."""
        # DB yenilə
        try:
            self.api.update_status(correlation_id, status, error_message)
        except Exception as e:
            logger.warning(f"DB status yeniləmə xətası: {e}")

        # .NET API → NotificationHub → UI-a real-time feedback
        try:
            self.api.notify_progress(
                correlation_id=correlation_id,
                status=status,
                message=message,
                cog_path=cog_path,
                error_message=error_message,
                statistics=statistics,
            )
        except Exception as e:
            logger.warning(f"Notification göndərmə xətası: {e}")

    def shutdown(self):
        """Resursları bağla."""
        pass
