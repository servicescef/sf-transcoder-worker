# Stream Factory — On-Demand Serverless GPU Transcoder Container (Phase 6d / Runpod Serverless)
# NVIDIA CUDA 12.4 + Ubuntu 24.04 (FFmpeg 6.1 w/ -fps_mode & NVENC) + Node 22 LTS — scales to 0 ($0/hr idle).
FROM nvidia/cuda:12.4.1-runtime-ubuntu24.04

ENV DEBIAN_FRONTEND=noninteractive \
    NVIDIA_DRIVER_CAPABILITIES=compute,utility,video \
    USE_GPU=1 \
    NVENC_PRESET=p4 \
    MAX_CONCURRENT_JOBS=3 \
    POLL_MS=2000 \
    IDLE_EXIT_SEC=15 \
    SCRATCH_DIR=/tmp/sf-transcoder

RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates curl ffmpeg python3 python3-pip \
    && curl -fsSL https://deb.nodesource.com/setup_22.x | bash - \
    && apt-get install -y --no-install-recommends nodejs \
    && pip3 install --no-cache-dir --break-system-packages runpod \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY agent.mjs /app/agent.mjs
COPY runpod_worker.py /app/runpod_worker.py

CMD ["python3", "-u", "/app/runpod_worker.py"]
