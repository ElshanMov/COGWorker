"""
Statistika Hesablayıcı — rasterio ilə band statistikaları.
"""
import logging


logger = logging.getLogger(__name__)


def calculate_statistics(cog_path: str) -> dict:

    
    """
    COG faylından statistika hesablayır.

    """
    import numpy as np
    import rasterio
    from rasterio.warp import transform_bounds
    from osgeo import gdal
    gdal.DontUseExceptions()
    logger.info(f"Statistika hesablanır: {cog_path}")

    with rasterio.open(cog_path) as ds:
        crs = ds.crs
        bounds = ds.bounds
        transform = ds.transform

        # ─── Əsas metadata ────────────────────────────
        res_x = abs(transform.a)
        res_y = abs(transform.e)

        # WGS84 bbox
        if crs and not crs.is_geographic:
            wgs84_bounds = transform_bounds(crs, "EPSG:4326", *bounds)
        else:
            wgs84_bounds = (bounds.left, bounds.bottom, bounds.right, bounds.top)

        # ─── Band statistikaları ──────────────────────
        band_stats = []
        for band_idx in range(1, ds.count + 1):
            logger.debug(f"Band {band_idx}/{ds.count} hesablanır...")

            data = ds.read(band_idx).astype(np.float64)
            nodata = ds.nodata

            # Nodata mask
            if nodata is not None:
                valid = data[data != nodata]
            else:
                valid = data[~np.isnan(data)]

            if valid.size == 0:
                band_stats.append({
                    "band": band_idx,
                    "min": 0, "max": 0, "mean": 0,
                    "median": 0, "stdDev": 0,
                    "nodata": nodata,
                    "histogram": [],
                })
                continue

            # Histogram — 256 bin
            hist_values, _ = np.histogram(valid, bins=256)

            band_stats.append({
                "band": band_idx,
                "min": float(np.min(valid)),
                "max": float(np.max(valid)),
                "mean": float(np.mean(valid)),
                "median": float(np.median(valid)),
                "stdDev": float(np.std(valid)),
                "nodata": nodata,
                "histogram": hist_values.tolist(),
            })

        result = {
            "bbox": list(wgs84_bounds),
            "crs": str(crs),
            "resolution": f"{res_x:.2f}x{res_y:.2f}",
            "width": ds.width,
            "height": ds.height,
            "bands": ds.count,
            "bandStatistics": band_stats,
        }

        logger.info(
            f"Statistika hazırdır: {ds.width}x{ds.height}, "
            f"{ds.count} band, CRS={crs}"
        )

        return result
