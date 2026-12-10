#!/usr/bin/env python3
"""
Stream Factory — RunPod Serverless Worker Bridge
Receives wake triggers from Control Plane (POST /v2/<endpoint>/run), spawns agent.mjs
with USE_GPU=1 + IDLE_EXIT_SEC=15 to drain all queued transcode jobs concurrently,
and returns cleanly so RunPod scales workers back to 0 ($0/hr idle).
"""
import os
import subprocess
import time
import runpod


def handler(job):
    inp = job.get("input") or {}
    reason = inp.get("reason", "manual")
    started = time.time()

    env = os.environ.copy()
    env.setdefault("USE_GPU", "1")
    env.setdefault("MAX_CONCURRENT_JOBS", "3")
    env.setdefault("POLL_MS", "2000")
    env.setdefault("IDLE_EXIT_SEC", "15")

    proc = subprocess.run(
        ["node", "/app/agent.mjs"],
        env=env,
        capture_output=True,
        text=True,
    )
    elapsed = round(time.time() - started, 1)
    return {
        "ok": proc.returncode == 0,
        "reason": reason,
        "elapsed_sec": elapsed,
        "exit_code": proc.returncode,
        "tail": (proc.stdout + "\n" + proc.stderr)[-2000:],
    }


runpod.serverless.start({"handler": handler})
