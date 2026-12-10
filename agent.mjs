#!/usr/bin/env node
/**
 * Stream Factory — Stateless Transcoder Node Agent (Plane 2, Task #734)
 *
 * Zero-dependency Node.js 22+ worker daemon (CPU fallback or Serverless GPU):
 * - Polls Control Plane (/api/agent/transcode/claim) with atomic leases
 * - 4-parallel Direct-to-R2 raw downloads via presigned GET URLs (fallback to /raw stream)
 * - Smart Compliance Fast-Path (-c:v copy in ~15-30s) when source is already broadcast-compliant 1080p H.264
 * - Single-pass broadcast mezzanine normalization (1080p29.97 CFR, 5 Mbps CBR,
 *   GOP 60, High@4.1, BT.709 TV, AAC 128k 48kHz, +faststart, EBU R128 loudnorm -24 LUFS)
 * - GPU (h264_nvenc -preset p4 -multipass qres) with automatic CPU (libx264) fallback
 * - Supports MAX_CONCURRENT_JOBS (1 on CPU, 3 on GPU) and IDLE_EXIT_SEC for serverless scale-to-zero
 */
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';

const CONTROL_URL = (process.env.CONTROL_URL || 'https://example.invalid').replace(/\/+$/, '');
const AGENT_TOKEN = (process.env.AGENT_TOKEN || '').trim();
const FFMPEG_BIN = process.env.FFMPEG_BIN || 'ffmpeg';
const FFPROBE_BIN = process.env.FFPROBE_BIN || 'ffprobe';
const SCRATCH_DIR = process.env.SCRATCH_DIR || '/var/lib/sf-transcoder/scratch';
const POLL_MS = Number(process.env.POLL_MS || 5000);
const USE_GPU = process.env.USE_GPU === '1';
const FFMPEG_THREADS = Number(process.env.FFMPEG_THREADS || 0);
const CPU_PRESET = (process.env.CPU_PRESET || 'superfast').trim();
const NVENC_PRESET = (process.env.NVENC_PRESET || 'p4').trim();
const MAX_CONCURRENT_JOBS = Math.max(1, Number(process.env.MAX_CONCURRENT_JOBS || (USE_GPU ? 3 : 1)));
const IDLE_EXIT_SEC = Math.max(0, Number(process.env.IDLE_EXIT_SEC || 0));
const FORCE_REENCODE = process.env.FORCE_REENCODE === '1';

if (!AGENT_TOKEN) {
  console.error('Missing AGENT_TOKEN environment variable.');
  process.exit(1);
}

fs.mkdirSync(SCRATCH_DIR, { recursive: true });

// True Linux CPU % via /proc/stat jiffies delta
const cpuStats = { lastIdle: 0, lastTotal: 0, cpuPct: 0, ready: false };
function sampleCpu() {
  try {
    const firstLine = fs.readFileSync('/proc/stat', 'utf8').split('\n')[0] || '';
    const parts = firstLine.trim().split(/\s+/).slice(1).map(Number);
    if (parts.length >= 4 && parts.every((n) => Number.isFinite(n))) {
      const idle = parts[3] + (parts[4] || 0);
      const total = parts.reduce((a, b) => a + b, 0);
      if (cpuStats.lastTotal > 0 && total > cpuStats.lastTotal) {
        const dTotal = total - cpuStats.lastTotal;
        const dIdle = Math.max(0, idle - cpuStats.lastIdle);
        cpuStats.cpuPct = Number((((dTotal - dIdle) / dTotal) * 100).toFixed(1));
        cpuStats.ready = true;
      }
      cpuStats.lastIdle = idle;
      cpuStats.lastTotal = total;
    }
  } catch { /* non-linux */ }
}
sampleCpu();
setInterval(sampleCpu, 5_000).unref();

function collectHostMetrics() {
  const cpus = os.cpus().length || 1;
  const load1 = os.loadavg()[0] || 0;
  const totalMemMb = Math.round(os.totalmem() / 1024 / 1024);
  const freeMemMb = Math.round(os.freemem() / 1024 / 1024);
  const ramPct = totalMemMb > 0 ? Number((((totalMemMb - freeMemMb) / totalMemMb) * 100).toFixed(1)) : 0;
  const cpuPct = cpuStats.ready ? cpuStats.cpuPct : Number(Math.min(100, (load1 / cpus) * 100).toFixed(1));
  return {
    cpus,
    gpu: USE_GPU,
    load1: Number(load1.toFixed(2)),
    cpu_pct: cpuPct,
    cpu_source: cpuStats.ready ? 'proc_stat' : 'loadavg',
    total_mem_mb: totalMemMb,
    free_mem_mb: freeMemMb,
    ram_pct: ramPct,
  };
}

async function apiJson(route, method = 'POST', body = undefined) {
  const res = await fetch(`${CONTROL_URL}${route}`, {
    method,
    headers: {
      'X-Agent-Token': AGENT_TOKEN,
      ...(body !== undefined ? { 'Content-Type': 'application/json' } : {}),
    },
    ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
  return data;
}

function runCmd(bin, args, onStdoutLine = null) {
  return new Promise((resolve) => {
    const proc = spawn(bin, args, { stdio: ['ignore', 'pipe', 'pipe'] });
    let stdout = '';
    let stderr = '';
    let lineBuf = '';
    proc.stdout.on('data', (d) => {
      const s = d.toString();
      if (onStdoutLine) {
        lineBuf += s;
        const lines = lineBuf.split('\n');
        lineBuf = lines.pop() || '';
        for (const l of lines) onStdoutLine(l.trim());
      } else {
        stdout += s;
      }
    });
    proc.stderr.on('data', (d) => { stderr += d.toString(); });
    proc.on('close', (code, signal) => resolve({ code: code ?? 1, signal, stdout, stderr }));
  });
}

function parseFrameRate(rateStr) {
  const s = String(rateStr || '').trim();
  if (!s) return 0;
  if (s.includes('/')) {
    const [n, d] = s.split('/').map(Number);
    return d > 0 && Number.isFinite(n / d) ? n / d : 0;
  }
  const v = Number(s);
  return Number.isFinite(v) ? v : 0;
}

async function probeMedia(filePath) {
  const r = await runCmd(FFPROBE_BIN, [
    '-v', 'error',
    '-show_entries',
    'format=duration,size,bit_rate:stream=codec_type,codec_name,profile,level,pix_fmt,width,height,r_frame_rate,avg_frame_rate,bit_rate,field_order',
    '-of', 'json',
    filePath,
  ]);
  if (r.code !== 0) throw new Error(`ffprobe failed: ${r.stderr.slice(-400)}`);
  const info = JSON.parse(r.stdout);
  const streams = info.streams || [];
  const v = streams.find((s) => s.codec_type === 'video');
  const a = streams.find((s) => s.codec_type === 'audio');
  const fo = String(v?.field_order || '').toLowerCase();
  const rFps = parseFrameRate(v?.r_frame_rate);
  const avgFps = parseFrameRate(v?.avg_frame_rate);
  const vBitrate = Number(v?.bit_rate || info.format?.bit_rate || 0);
  return {
    durationMs: Math.max(1, Math.round(Number(info.format?.duration || 0) * 1000)),
    sizeBytes: Number(info.format?.size || fs.statSync(filePath).size),
    codecName: String(v?.codec_name || '').toLowerCase(),
    profile: String(v?.profile || '').toLowerCase(),
    level: Number(v?.level || 0),
    pixFmt: String(v?.pix_fmt || '').toLowerCase(),
    width: Number(v?.width || 1920),
    height: Number(v?.height || 1080),
    fps: String(v?.r_frame_rate || '29.97'),
    rFps,
    avgFps,
    videoBitrateBps: Number.isFinite(vBitrate) ? vBitrate : 0,
    interlaced: ['tt', 'bb', 'tb', 'bt'].includes(fo),
    hasAudio: Boolean(a),
  };
}

/**
 * Smart Compliance Fast-Path: when an uploaded video is already progressive 1080p 29.97/30fps CFR
 * H.264 yuv420p (Level <= 4.1, <= 6.5 Mbps), remux video with -c:v copy (~15-30s per 1h file)
 * while still normalizing audio (EBU R128 loudnorm) and writing +faststart.
 */
function isVideoCompliant(src) {
  if (FORCE_REENCODE) return false;
  if (src.codecName !== 'h264') return false;
  if (src.width !== 1920 || src.height !== 1080) return false;
  if (src.interlaced) return false;
  if (src.pixFmt !== 'yuv420p') return false;
  if (src.level > 41 && src.level !== 0) return false;
  if (src.profile && !['high', 'main', 'constrained baseline', 'baseline'].includes(src.profile)) return false;
  const fpsOk = src.rFps >= 29.9 && src.rFps <= 30.1 && (src.avgFps === 0 || Math.abs(src.rFps - src.avgFps) < 0.15);
  if (!fpsOk) return false;
  if (src.videoBitrateBps > 6_500_000) return false;
  return true;
}

function buildNormalizeArgs(inputPath, outputPath, src, useCpu, fastCopy) {
  const isCpu = !USE_GPU || useCpu;
  const args = [
    '-y', '-nostdin', '-hide_banner', '-loglevel', 'error',
    '-fflags', '+genpts+discardcorrupt+igndts',
    '-err_detect', 'ignore_err',
    '-analyzeduration', '100M', '-probesize', '100M',
    '-i', inputPath,
  ];
  if (!src.hasAudio) {
    args.push('-f', 'lavfi', '-i', 'anullsrc=channel_layout=stereo:sample_rate=48000');
  }

  if (fastCopy) {
    args.push(
      '-c:v', 'copy',
      '-bsf:v', 'h264_metadata=colour_primaries=1:transfer_characteristics=1:matrix_coefficients=1:video_full_range_flag=0',
    );
  } else {
    const filters = [];
    if (src.interlaced) filters.push('yadif=0:-1:0');
    if (src.width !== 1920 || src.height !== 1080) {
      const scaler = isCpu ? 'fast_bilinear' : 'lanczos';
      filters.push(`scale=w=1920:h=1080:force_original_aspect_ratio=decrease:flags=${scaler}`);
      filters.push('pad=w=1920:h=1080:x=(ow-iw)/2:y=(oh-ih)/2:color=black');
    }
    filters.push('setsar=1');
    args.push('-vf', filters.join(','), '-r', '29.97', '-fps_mode', 'cfr');

    if (!isCpu) {
      args.push(
        '-c:v', 'h264_nvenc', '-preset', NVENC_PRESET, '-tune', 'hq', '-profile:v', 'high', '-level', '4.1',
        '-rc', 'cbr', '-multipass', 'qres', '-b:v', '5000k', '-minrate', '5000k', '-maxrate', '5000k', '-bufsize', '10000k',
        '-g', '60', '-keyint_min', '60', '-no-scenecut', '1', '-bf', '3',
      );
    } else {
      args.push(
        ...(FFMPEG_THREADS > 0 ? ['-threads', String(FFMPEG_THREADS)] : []),
        '-c:v', 'libx264', '-preset', CPU_PRESET, '-profile:v', 'high', '-level', '4.1',
        '-x264-params', 'nal-hrd=cbr:keyint=60:min-keyint=60:no-scenecut=1:bframes=3',
        '-b:v', '5000k', '-minrate', '5000k', '-maxrate', '5000k', '-bufsize', '10000k',
      );
    }

    args.push(
      '-pix_fmt', 'yuv420p',
      '-color_primaries', 'bt709', '-color_trc', 'bt709', '-colorspace', 'bt709', '-color_range', 'tv',
      '-bsf:v', 'h264_metadata=colour_primaries=1:transfer_characteristics=1:matrix_coefficients=1:video_full_range_flag=0',
    );
  }

  if (src.hasAudio) {
    args.push('-map', '0:v:0', '-map', '0:a:0', '-af', 'loudnorm=I=-24:LRA=7:TP=-2', '-c:a', 'aac', '-b:a', '128k', '-ar', '48000', '-ac', '2');
  } else {
    args.push('-map', '0:v:0', '-map', '1:a:0', '-shortest', '-c:a', 'aac', '-b:a', '128k', '-ar', '48000', '-ac', '2');
  }

  args.push('-movflags', '+faststart+write_colr', outputPath);
  return args;
}

async function downloadRawFile(jobId, rawPath) {
  try {
    const info = await apiJson(`/api/agent/transcode/${jobId}/raw-url`, 'GET');
    if (info.direct && info.url && Number(info.size_bytes) > 10 * 1024 * 1024) {
      const totalSize = Number(info.size_bytes);
      const chunkSize = 10 * 1024 * 1024;
      const chunks = [];
      for (let start = 0; start < totalSize; start += chunkSize) {
        chunks.push({ start, end: Math.min(totalSize - 1, start + chunkSize - 1) });
      }
      const fh = fs.openSync(rawPath, 'w');
      let cursor = 0;
      try {
        const worker = async () => {
          while (cursor < chunks.length) {
            const { start, end } = chunks[cursor++];
            let ok = false;
            let lastErr = null;
            for (let attempt = 1; attempt <= 3; attempt++) {
              try {
                const r = await fetch(info.url, { headers: { Range: `bytes=${start}-${end}` } });
                if (!r.ok && r.status !== 206) throw new Error(`R2 range HTTP ${r.status}`);
                const buf = Buffer.from(await r.arrayBuffer());
                fs.writeSync(fh, buf, 0, buf.length, start);
                ok = true;
                break;
              } catch (err) {
                lastErr = err;
                if (attempt < 3) await new Promise((res) => setTimeout(res, 600 * attempt));
              }
            }
            if (!ok) throw lastErr;
          }
        };
        await Promise.all(Array.from({ length: Math.min(4, chunks.length) }, () => worker()));
        return;
      } finally {
        fs.closeSync(fh);
      }
    }
  } catch (err) {
    console.warn(`[job ${jobId}] direct R2 raw download fallback (${err.message})`);
  }

  const rawRes = await fetch(`${CONTROL_URL}/api/agent/transcode/${jobId}/raw`, {
    headers: { 'X-Agent-Token': AGENT_TOKEN },
  });
  if (!rawRes.ok || !rawRes.body) throw new Error(`Raw download failed (${rawRes.status})`);
  await pipeline(Readable.fromWeb(rawRes.body), fs.createWriteStream(rawPath));
}

async function uploadFile(jobId, kind, filePath, onProgress = null) {
  const stat = fs.statSync(filePath);
  if (stat.size <= 5 * 1024 * 1024) {
    const buf = fs.readFileSync(filePath);
    const res = await fetch(`${CONTROL_URL}/api/agent/transcode/${jobId}/output/${kind}`, {
      method: 'PUT',
      headers: { 'X-Agent-Token': AGENT_TOKEN },
      body: buf,
    });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(data.error || `Upload ${kind} failed (${res.status})`);
    return data.key;
  }

  const init = await apiJson(`/api/agent/transcode/${jobId}/output/${kind}/init`, 'POST');
  if (!init.direct) throw new Error('Direct-to-R2 S3 credentials are required for outputs > 5 MB.');
  const chunkSize = init.chunk_size || 10 * 1024 * 1024;
  const totalParts = Math.max(1, Math.ceil(stat.size / chunkSize));
  const pending = Array.from({ length: totalParts }, (_, i) => i + 1);
  const urlCache = new Map();
  const parts = [];
  let doneCount = 0;

  const getUrl = async (pn) => {
    if (urlCache.has(pn)) return urlCache.get(pn);
    const batch = pending.filter((n) => !urlCache.has(n)).slice(0, 30);
    if (!batch.includes(pn)) batch.unshift(pn);
    const res = await apiJson(`/api/agent/transcode/${jobId}/output/${kind}/sign-parts`, 'POST', {
      key: init.key,
      upload_id: init.upload_id,
      partNumbers: batch,
    });
    for (const [k, u] of Object.entries(res.urls || {})) urlCache.set(Number(k), u);
    return urlCache.get(pn);
  };

  const fh = fs.openSync(filePath, 'r');
  let cursor = 0;
  try {
    const worker = async () => {
      while (cursor < pending.length) {
        const pn = pending[cursor++];
        const offset = (pn - 1) * chunkSize;
        const len = Math.min(chunkSize, stat.size - offset);
        const buf = Buffer.allocUnsafe(len);
        fs.readSync(fh, buf, 0, len, offset);

        let ok = false;
        let lastErr = null;
        for (let attempt = 1; attempt <= 3; attempt++) {
          try {
            const url = await getUrl(pn);
            const r = await fetch(url, { method: 'PUT', body: buf });
            if (!r.ok) throw new Error(`R2 part ${pn} HTTP ${r.status}`);
            const etag = (r.headers.get('etag') || '').replace(/^"+|"+$/g, '');
            if (!etag) throw new Error(`R2 part ${pn} missing ETag`);
            parts.push({ partNumber: pn, etag });
            doneCount++;
            onProgress?.(Math.round((doneCount / totalParts) * 100));
            ok = true;
            break;
          } catch (err) {
            urlCache.delete(pn);
            lastErr = err;
            if (attempt < 3) await new Promise((r) => setTimeout(r, 800 * attempt));
          }
        }
        if (!ok) throw lastErr;
      }
    };
    await Promise.all(Array.from({ length: Math.min(4, totalParts) }, () => worker()));
  } finally {
    fs.closeSync(fh);
  }

  const done = await apiJson(`/api/agent/transcode/${jobId}/output/${kind}/complete`, 'POST', {
    key: init.key,
    upload_id: init.upload_id,
    parts,
  });
  return done.key;
}

async function processJob(job) {
  const workDir = path.join(SCRATCH_DIR, `job-${job.id}`);
  fs.mkdirSync(workDir, { recursive: true });
  const rawPath = path.join(workDir, 'raw.bin');
  const normPath = path.join(workDir, 'normalized.mp4');
  const posterPath = path.join(workDir, 'poster.jpg');
  let progressPct = 1;

  const sendHb = () => apiJson(`/api/agent/transcode/${job.id}/heartbeat`, 'POST', {
    progress_pct: progressPct,
    metrics: collectHostMetrics(),
  }).catch(() => {});

  const hb = setInterval(sendHb, 5_000);
  sendHb();

  try {
    // 1. Download raw file (4-parallel Direct-to-R2 when available)
    await downloadRawFile(job.id, rawPath);
    progressPct = 5;

    // 2. Probe source & check Smart Compliance Fast-Path
    const src = await probeMedia(rawPath);
    const fastCopy = isVideoCompliant(src);
    console.log(`[job ${job.id}] asset=${job.asset_id} ${src.width}x${src.height} ${src.codecName} fastCopy=${fastCopy} gpu=${USE_GPU && !job.use_cpu_fallback}`);

    // 3. Single-pass mezzanine normalize (or -c:v copy fast-path) + EBU R128 loudnorm
    const normArgs = ['-progress', 'pipe:1', ...buildNormalizeArgs(rawPath, normPath, src, job.use_cpu_fallback, fastCopy)];
    const normRes = await runCmd(FFMPEG_BIN, normArgs, (line) => {
      if (line.startsWith('out_time_us=')) {
        const us = Number(line.slice(12));
        if (Number.isFinite(us) && us > 0 && src.durationMs > 0) {
          const ratio = Math.min(1, (us / 1000) / src.durationMs);
          progressPct = Math.max(progressPct, Math.min(92, Math.round(5 + ratio * 87)));
        }
      }
    });
    if (normRes.code !== 0) {
      const gpuCrash = normRes.code === 135 || normRes.code === 139 || normRes.signal === 'SIGBUS' || normRes.signal === 'SIGSEGV';
      await apiJson(`/api/agent/transcode/${job.id}/fail`, 'POST', {
        error_message: `FFmpeg normalize failed (exit ${normRes.code})`,
        log_excerpt: normRes.stderr.slice(-3000),
        gpu_crash: gpuCrash,
      });
      return;
    }

    // 4. Generate lightweight poster frame
    progressPct = 93;
    await runCmd(FFMPEG_BIN, [
      '-y', '-nostdin', '-hide_banner', '-loglevel', 'error', '-ss', '00:00:02', '-i', normPath,
      '-frames:v', '1', '-vf', 'scale=480:-2', '-q:v', '4', posterPath,
    ]);

    const outMeta = await probeMedia(normPath);
    const normalizedKey = await uploadFile(job.id, 'normalized', normPath, (upPct) => {
      progressPct = Math.min(99, Math.round(93 + (upPct / 100) * 6));
    });
    const posterKey = fs.existsSync(posterPath) ? await uploadFile(job.id, 'poster', posterPath) : undefined;

    await apiJson(`/api/agent/transcode/${job.id}/complete`, 'POST', {
      duration_ms: outMeta.durationMs,
      file_size_bytes: outMeta.sizeBytes,
      width: outMeta.width,
      height: outMeta.height,
      fps: '29.97',
      video_bitrate_kbps: Math.max(100, Math.round((outMeta.videoBitrateBps || 5_000_000) / 1000)),
      audio_lufs: -24,
      normalized_r2_key: normalizedKey,
      poster_r2_key: posterKey,
      delete_raw: true,
      log_excerpt: fastCopy ? 'fast-path:-c:v copy' : (USE_GPU && !job.use_cpu_fallback ? `nvenc:${NVENC_PRESET}` : `cpu:${CPU_PRESET}`),
    });
    console.log(`[job ${job.id}] completed asset ${job.asset_id} (${outMeta.durationMs} ms, fastCopy=${fastCopy})`);
  } catch (err) {
    console.error(`[job ${job.id}] error:`, err.message);
    await apiJson(`/api/agent/transcode/${job.id}/fail`, 'POST', {
      error_message: String(err.message || err).slice(0, 900),
      gpu_crash: false,
    }).catch(() => {});
  } finally {
    clearInterval(hb);
    fs.rmSync(workDir, { recursive: true, force: true });
  }
}

async function main() {
  console.log(`sf-transcoder-agent started -> ${CONTROL_URL} (gpu=${USE_GPU}, concurrency=${MAX_CONCURRENT_JOBS}, idleExit=${IDLE_EXIT_SEC}s)`);
  const active = new Set();
  let lastBusyAt = Date.now();

  while (true) {
    while (active.size < MAX_CONCURRENT_JOBS) {
      let claimed = null;
      try {
        const res = await apiJson('/api/agent/transcode/claim', 'POST');
        claimed = res.job || null;
      } catch (err) {
        console.error('poll error:', err.message);
        break;
      }
      if (!claimed) break;
      lastBusyAt = Date.now();
      const p = processJob(claimed).finally(() => {
        active.delete(p);
        lastBusyAt = Date.now();
      });
      active.add(p);
    }

    if (active.size === 0 && IDLE_EXIT_SEC > 0 && Date.now() - lastBusyAt >= IDLE_EXIT_SEC * 1000) {
      console.log(`Queue empty for ${IDLE_EXIT_SEC}s; exiting cleanly for scale-to-zero.`);
      process.exit(0);
    }

    await new Promise((r) => setTimeout(r, POLL_MS));
  }
}

main();
