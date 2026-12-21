# DiCRA ETL pipelines, geospatial batch image.
# Base gives us system GDAL 3.9 + the `osgeo` Python bindings (smap_pipeline.py
# uses gdal.Warp/FillNodata directly) and the gdalwarp CLI (COG creation).
# ponytail: rasterio/fiona come from wheels that bundle their own GDAL. Two GDALs
# in one process works today; if PROJ ever misbehaves, rebuild those two with
# --no-binary against the system GDAL instead.
FROM ghcr.io/osgeo/gdal:ubuntu-small-3.9.2

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_ROOT_USER_ACTION=ignore \
    BASE_DIR=/data \
    PATH=/opt/venv/bin:$PATH

# tippecanoe builds the .pmtiles archives. Not packaged for Ubuntu, so build it.
RUN apt-get update && apt-get install -y --no-install-recommends \
        python3-venv python3-dev build-essential git ca-certificates \
        libsqlite3-dev zlib1g-dev \
    && git clone --depth 1 https://github.com/felt/tippecanoe.git /tmp/tippecanoe \
    && make -C /tmp/tippecanoe -j"$(nproc)" \
    && make -C /tmp/tippecanoe install \
    && rm -rf /tmp/tippecanoe /var/lib/apt/lists/*

# --system-site-packages keeps the base image's osgeo bindings importable while
# letting pip install into a venv (Ubuntu 24.04 is PEP-668 externally-managed).
RUN python3 -m venv --system-site-packages /opt/venv \
    && pip install --upgrade pip setuptools wheel

WORKDIR /app
COPY requirements.txt .
# GDAL comes from the base image; the pip package would try to compile against it.
RUN grep -viE '^gdal' requirements.txt > /tmp/requirements.txt \
    && pip install -r /tmp/requirements.txt

COPY . /app

RUN chmod +x /app/docker/entrypoint.sh \
    && mkdir -p /data \
    && ln -sfn /app/geojsons /data/geojsons

ENTRYPOINT ["/app/docker/entrypoint.sh"]
