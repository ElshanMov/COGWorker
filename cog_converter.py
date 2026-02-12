"""
COG Converter — GDAL ilə Cloud-Optimized GeoTIFF çevirmə.
"""
import os
import logging
from osgeo import gdal

logger = logging.getLogger(__name__)



def convert_to_cog(input_path: str, output_path: str) -> str:
    """
    GeoTIFF faylını Cloud-Optimized GeoTIFF-ə çevirir.

    Args:
        input_path:  "/tmp/raster-worker/ukraineodessa.tif"
        output_path: "/tmp/raster-worker/ukraineodessa_cog.tif"

    Returns:
        output_path

    Raises:
        RuntimeError: GDAL çevirmə uğursuz olduqda
    """
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    input_size_mb = os.path.getsize(input_path) / (1024 * 1024)
    logger.info(f"COG çevirmə başladı: {input_path} ({input_size_mb:.1f} MB)")

    try:
        translate_options = gdal.TranslateOptions(
            format="COG",
            creationOptions=[
                "COMPRESS=DEFLATE",
                "PREDICTOR=2",
                "BLOCKSIZE=512",
                "OVERVIEWS=IGNORE_EXISTING",
                "OVERVIEW_RESAMPLING=NEAREST",
                "NUM_THREADS=ALL_CPUS",
            ],
        )

        result = gdal.Translate(output_path, input_path, options=translate_options)

        if result is None:
            raise RuntimeError(f"GDAL Translate None qaytardı: {input_path}")

        # Dataset-i bağla
        result = None

        output_size_mb = os.path.getsize(output_path) / (1024 * 1024)
        ratio = (output_size_mb / input_size_mb * 100) if input_size_mb > 0 else 0

        logger.info(
            f"COG hazırdır: {output_path} "
            f"({output_size_mb:.1f} MB, {ratio:.0f}% orijinaldan)"
        )

        return output_path

    except Exception as e:
        # Yarımçıq çıxış faylını sil
        if os.path.exists(output_path):
            os.remove(output_path)
        raise RuntimeError(f"COG çevirmə xətası: {e}") from e
