"""
STAC Item Builder — Upload məlumatları + COG metadata-dan STAC Item formalaşdırır.
"""
import logging
from datetime import datetime, timezone

logger = logging.getLogger(__name__)


def build_stac_item(
    upload_details: dict,
    cog_path: str,
    statistics: dict,
) -> dict:
    correlation_id = upload_details.get("correlationId", "")
    original_file_name = upload_details.get("originalFileName", "unknown.tif")
    organization_id = upload_details.get("organizationId", "")
    branch_id = upload_details.get("branchId", "")

    bbox = statistics.get("bbox", [0, 0, 0, 0])
    now = datetime.now(timezone.utc).isoformat()

    min_lng, min_lat, max_lng, max_lat = bbox
    geometry = {
        "type": "Polygon",
        "coordinates": [[
            [min_lng, min_lat],
            [max_lng, min_lat],
            [max_lng, max_lat],
            [min_lng, max_lat],
            [min_lng, min_lat],
        ]],
    }

    stac_item = {
        "id": correlation_id,
        "collection": f"a12a0f2d-7b2c-42e7-a500-8aff2359b4f7_RTR",
        "type": "Feature",
        "stac_version": "1.0.0",
        "geometry": geometry,
        "bbox": bbox,
        "properties": {
            "datetime": now,
            "organization_name": organization_id,
            "branch_name": branch_id,
            "data_type": "Raster",
        },
        "assets": {
            "data": {
                "href": cog_path,
                "type": "image/tiff; application=geotiff; profile=cloud-optimized",
                "title": original_file_name,
                "roles": ["data"],
            }
        },
        "links": [],
    }

    logger.info(f"STAC Item formalaşdırıldı: {correlation_id}")
    return stac_item