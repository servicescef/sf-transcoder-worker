# Stream Factory — On-Demand Serverless GPU Transcoder Container (Phase 6d / Runpod Serverless)
# NVIDIA CUDA 12.4 + FFmpeg 8.1 GPL (NVENC + libx264 + -fps_mode) + Node 22 LTS — scales to 0 ($0/hr idle).
FROM nvidia/cuda:12.4.1-runtime-ubuntu22.04

ENV DEBIAN_FRONTEND=noninteractive \
    NVIDIA_DRIVER_CAPABILITIES=compute,utility,video \
    USE_GPU=1 \
    NVENC_PRESET=p4 \
    MAX_CONCURRENT_JOBS=3 \
    POLL_MS=2000 \
    IDLE_EXIT_SEC=15 \
    SCRATCH_DIR=/tmp/sf-transcoder

RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates curl xz-utils python3 python3-pip \
    && curl -fsSL https://github.com/FFmpeg-Builds/FFmpeg-Builds/releases/download/latest/ffmpeg-n8.1-latest-linux64-gpl-8.1.tar.xz -o /tmp/ffmpeg.tar.xz \
    && tar -xJf /tmp/ffmpeg.tar.xz -C /tmp \
    && install -m 0755 /tmp/ffmpeg-n8.1-latest-linux64-gpl-8.1/bin/ffmpeg /usr/local/bin/ffmpeg \
    && install -m 0755 /tmp/ffmpeg-n8.1-latest-linux64-gpl-8.1/bin/ffprobe /usr/local/bin/ffprobe \
    && rm -rf /tmp/ffmpeg.tar.xz /tmp/ffmpeg-n8.1-latest-linux64-gpl-8.1 \
    && curl -fsSL https://deb.nodesource.com/setup_22.x | bash - \
    && apt-get install -y --no-install-recommends nodejs \
    && pip3 install --no-cache-dir runpod \
    && rm -rf /var/lib/apt/lists/* \
    && ffmpeg -version | head -n 1

WORKDIR /app
COPY agent.mjs /app/agent.mjs
COPY runpod_worker.py /app/runpod_worker.py

CMD ["python3", "-u", "/app/runpod_worker.py"]
