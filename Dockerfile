FROM ghcr.io/osgeo/gdal:ubuntu-small-3.10.1

WORKDIR /app

# Python dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    python3-pip \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir --break-system-packages -r requirements.txt

COPY . .

# Temp directory
RUN mkdir -p /tmp/raster-worker

# KEDA uyğunluğu: graceful shutdown üçün SIGTERM handle olunur
STOPSIGNAL SIGTERM

CMD ["python3", "main.py"]
