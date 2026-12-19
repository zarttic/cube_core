# Isolated Ray 2.55.1 runtime for cube-ray-next.
# Build from the tracked-source snapshot plus explicitly listed patched files;
# never copy untracked .env files or the whole working tree.
#   IMAGE=<required> EXPAT_SOURCE_IMAGE=<image containing libexpat.so.1> \
#     SOURCE_ARCHIVE=<tracked-snapshot.tar.gz> PATCH_FILES=... build_image.sh
ARG EXPAT_SOURCE_IMAGE
FROM ${EXPAT_SOURCE_IMAGE} AS expat_libs

FROM docker.io/library/python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONPATH=/app:/app/cube_encoder:/app/cube_split:/app/cube_web

WORKDIR /app

COPY deploy/ray-next/requirements.txt /app/requirements-ray-next.txt
RUN pip install --no-cache-dir -i https://pypi.tuna.tsinghua.edu.cn/simple \
        -r /app/requirements-ray-next.txt

COPY cube_encoder /app/cube_encoder
COPY cube_split /app/cube_split
COPY cube_web /app/cube_web

RUN pip install --no-cache-dir --no-deps --no-build-isolation \
        /app/cube_encoder /app/cube_split /app/cube_web \
    && mkdir -p /data/cube_split_source_cache /tmp/cube_split_source_cache

# rasterio's manylinux wheel links libexpat.so.1, which python:slim no longer ships.
# Copy the standard Debian library from the configured local base image instead
# of depending on apt network availability during builds.
COPY --from=expat_libs /usr/lib/x86_64-linux-gnu/libexpat.so.1.13.0 /usr/lib/x86_64-linux-gnu/libexpat.so.1.13.0
RUN ln -s libexpat.so.1.13.0 /usr/lib/x86_64-linux-gnu/libexpat.so.1

# Copy only the selected deploy/ray-next runtime helper files staged by build_image.sh.
COPY deploy/ray-next /app/deploy/ray-next

CMD ["/bin/bash"]
