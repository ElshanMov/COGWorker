"""
.NET API Client — Backend servisləri ilə əlaqə.
"""
import logging
import requests
from config import Config
import urllib3
logger = logging.getLogger(__name__)
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


class ApiClient:
    def __init__(self):
        self.base_url = Config.API_BASE_URL
        self.session = requests.Session()
        self.session.headers.update({"Content-Type": "application/json"})
        self.session.verify = False

    # ─── Upload Məlumatları ────────────────────────────────

    def get_upload_details(self, correlation_id: str) -> dict:
        url = f"{self.base_url}/raster-uploads"
        params = {"correlationId": correlation_id}

        logger.info(f"Upload məlumatları alınır: {correlation_id}")
        response = self.session.get(url, params=params)
        response.raise_for_status()

        data = response.json()
        logger.debug(f"Upload məlumatları: {data}")
        return data

     # ─── Status Yeniləmə ──────────────────────────────────

    def update_status(self, correlation_id: str, status: str, error_message: str = None):
        url = f"{self.base_url}/raster-uploads/{correlation_id}/status"
        payload = {
            "correlationId": correlation_id,
            "status": status,
        }
        if error_message:
            payload["errorMessage"] = error_message

        logger.info(f"Status yenilənir: {correlation_id} → {status}")
        response = self.session.patch(url, json=payload)
        response.raise_for_status()

    # ─── COG Path Yeniləmə ────────────────────────────────

    def update_cog_path(self, correlation_id: str, cog_path: str):
        url = f"{self.base_url}/raster-uploads/{correlation_id}/cog-path"
        payload = {
            "correlationId": correlation_id,
            "cogPath": cog_path,
        }

        logger.info(f"COG path yenilənir: {correlation_id} → {cog_path}")
        response = self.session.patch(url, json=payload)
        response.raise_for_status()

    # ─── Statistika Göndərmə ──────────────────────────────

    

    def send_statistics(self, correlation_id: str, statistics: dict):
         url = f"{self.base_url}/raster-uploads/{correlation_id}/statistics"
         payload = {
          "correlationId": correlation_id,
          "statistics": statistics,
         }
         logger.info(f"Statistika göndərilir: {correlation_id}")
         response = self.session.post(url, json=payload)
         response.raise_for_status()
         logger.info(f"Statistika qeyd olundu: {correlation_id}")

    # ─── STAC Item Yaratma ─────────────────────────────────

    def create_stac_item(self, stac_item: dict):
        url = f"{self.base_url}/files/raster/complete-upload"

        logger.info(f"STAC Item yaradılır: {stac_item.get('id', 'unknown')}")
        response = self.session.post(url, json={"stacItem": stac_item})
        response.raise_for_status()
        logger.info(f"STAC Item yaradıldı")

    # ─── Idempotency Check ─────────────────────────────────

    def is_already_processed(self, correlation_id: str) -> bool:
        try:
            data = self.get_upload_details(correlation_id)
            status = data.get("status", "")
            terminal = ["Success", "PartialSuccess", "Failed"]
            if status in terminal:
                logger.info(f"Artıq emal olunub: {correlation_id} (status={status})")
                return True
            return False
        except Exception as e:
            logger.warning(f"Idempotency check xətası: {e}")
            return False

    # ─── Real-time Notification ───────────────────────────

    def notify_progress(
        self,
        correlation_id: str,
        status: str,
        message: str,
        cog_path: str = None,
        error_message: str = None,
        statistics: dict = None,
    ):
        url = f"{self.base_url}/raster-uploads/{correlation_id}/notify"
        payload = {
            "status": status,
            "message": message,
        }
        if cog_path:
            payload["cogPath"] = cog_path
        if error_message:
            payload["errorMessage"] = error_message
        if statistics:
            payload["statistics"] = statistics

        try:
            response = self.session.post(url, json=payload)
            response.raise_for_status()
            logger.debug(f"Notification göndərildi: {correlation_id} → {status}")
        except Exception as e:
            logger.warning(f"Notification xətası: {e}")