require('dotenv').config();

const http = require('http');
const fs = require('fs');
const path = require('path');
const { exec } = require('child_process');
const { Pool } = require('pg');

const CONFIG = {
  port: parseInt(process.env.PORT, 10) || 8095,
  llamaHost: process.env.LLAMA_HOST || '127.0.0.1',
  llamaPort: parseInt(process.env.LLAMA_PORT, 10) || 9931,
  pollIntervalMs: parseInt(process.env.POLL_INTERVAL_MS, 10) || 1000,
  retentionDays: parseInt(process.env.RETENTION_DAYS, 10) || 30,
  pg: {
    host: process.env.PG_HOST || 'localhost',
    port: parseInt(process.env.PG_PORT, 10) || 5432,
    database: process.env.PG_DATABASE || 'postgres',
    user: process.env.PG_USER || 'postgres',
    password: process.env.PG_PASSWORD || ''
  }
};

const pool = new Pool(CONFIG.pg);

pool.on('connect', (client) => {
  client.query('SET search_path TO stat, public');
});

async function initDb() {
  await pool.query('CREATE SCHEMA IF NOT EXISTS stat;');
  await pool.query(`
    CREATE TABLE IF NOT EXISTS stat.llama_metrics (
      id BIGSERIAL PRIMARY KEY,
      recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      online BOOLEAN NOT NULL,
      decode NUMERIC(8, 2) NOT NULL DEFAULT 0,
      prefill NUMERIC(8, 1) NOT NULL DEFAULT 0,
      kv_ratio NUMERIC(5, 1) NOT NULL DEFAULT 0,
      kv_tokens INTEGER NOT NULL DEFAULT 0,
      busy INTEGER NOT NULL DEFAULT 0,
      queued INTEGER NOT NULL DEFAULT 0,
      total_gen BIGINT NOT NULL DEFAULT 0,
      total_prompt BIGINT NOT NULL DEFAULT 0,
      vram_used INTEGER NOT NULL DEFAULT 0,
      vram_total INTEGER NOT NULL DEFAULT 8192,
      gpu_util INTEGER NOT NULL DEFAULT 0,
      temp INTEGER NOT NULL DEFAULT 0,
      power NUMERIC(6, 1) NOT NULL DEFAULT 0
    );
    CREATE INDEX IF NOT EXISTS idx_stat_llama_metrics_time ON stat.llama_metrics (recorded_at DESC);

    CREATE TABLE IF NOT EXISTS stat.llama_requests (
      id BIGSERIAL PRIMARY KEY,
      started_at TIMESTAMPTZ NOT NULL,
      finished_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      duration_sec NUMERIC(8, 2) NOT NULL DEFAULT 0,
      prompt_tokens INTEGER NOT NULL DEFAULT 0,
      generated_tokens INTEGER NOT NULL DEFAULT 0,
      decode_tok_s NUMERIC(8, 2) NOT NULL DEFAULT 0,
      prefill_tok_s NUMERIC(8, 1) NOT NULL DEFAULT 0,
      peak_vram_mib INTEGER NOT NULL DEFAULT 0
    );
    CREATE INDEX IF NOT EXISTS idx_stat_llama_requests_time ON stat.llama_requests (finished_at DESC);
  `);
  console.log('[DB] Подключено к PostgreSQL 15 (схема stat), таблицы готовы');
}

setInterval(async () => {
  try {
    await pool.query(`DELETE FROM stat.llama_metrics WHERE recorded_at < NOW() - INTERVAL '${CONFIG.retentionDays} days'`);
    await pool.query(`DELETE FROM stat.llama_requests WHERE finished_at < NOW() - INTERVAL '${CONFIG.retentionDays} days'`);
  } catch (e) {}
}, 3600 * 1000);

function httpGetText(host, port, urlPath) {
  return new Promise((resolve, reject) => {
    const req = http.get({ host, port, path: urlPath, family: 4, timeout: 1000 }, (res) => {
      if (res.statusCode !== 200) {
        res.resume();
        return reject(new Error(`HTTP ${res.statusCode}`));
      }
      let data = '';
      res.setEncoding('utf8');
      res.on('data', chunk => { data += chunk; });
      res.on('end', () => resolve(data));
    });
    req.on('error', reject);
    req.on('timeout', () => { req.destroy(); reject(new Error('Timeout')); });
  });
}

function parsePrometheus(text) {
  const res = {};
  for (const line of text.split('\n')) {
    if (!line || line.startsWith('#')) continue;
    const parts = line.trim().split(/\s+/);
    if (parts.length >= 2) {
      const key = parts[0].split('{')[0];
      res[key] = parseFloat(parts[1]);
    }
  }
  return res;
}

function getGpuStats() {
  return new Promise((resolve) => {
    const cmd = 'nvidia-smi --query-gpu=memory.used,memory.total,utilization.gpu,temperature.gpu,power.draw --format=csv,noheader,nounits';
    exec(cmd, { timeout: 1200 }, (err, stdout) => {
      if (err || !stdout) {
        return resolve({ vramUsed: 0, vramTotal: 8192, gpuUtil: 0, temp: 0, power: 0 });
      }
      const [vramUsed, vramTotal, gpuUtil, temp, power] = stdout.trim().split(',').map(v => parseFloat(v.trim()) || 0);
      resolve({ vramUsed, vramTotal, gpuUtil, temp, power });
    });
  });
}

let activeReq = null;
let prevMetrics = null;
let lastErrorLogged = false;

async function trackRequest(llama, gpu) {
  if (!llama.online) {
    activeReq = null;
    prevMetrics = null;
    return;
  }

  if (!prevMetrics) {
    prevMetrics = { ...llama };
  }

  const isWorking = llama.busy > 0 || llama.totalGen > prevMetrics.totalGen || llama.totalPrompt > prevMetrics.totalPrompt;

  if (isWorking && !activeReq) {
    activeReq = {
      startedAt: new Date(),
      startGen: prevMetrics.totalGen,
      startGenSec: prevMetrics.genSecTotal,
      startPrompt: prevMetrics.totalPrompt,
      startPromptSec: prevMetrics.promptSecTotal,
      peakVram: gpu.vramUsed,
      lastDecode: llama.decode,
      lastPrefill: llama.prefill
    };
  }

  if (activeReq) {
    if (gpu.vramUsed > activeReq.peakVram) activeReq.peakVram = gpu.vramUsed;
    if (llama.decode > 0) activeReq.lastDecode = llama.decode;
    if (llama.prefill > 0) activeReq.lastPrefill = llama.prefill;

    if (llama.busy === 0) {
      const genDiff = Math.max(0, llama.totalGen - activeReq.startGen);
      const genSecDiff = Math.max(0, llama.genSecTotal - activeReq.startGenSec);
      const promptDiff = Math.max(0, llama.totalPrompt - activeReq.startPrompt);
      const promptSecDiff = Math.max(0, llama.promptSecTotal - activeReq.startPromptSec);

      const finishedAt = new Date();
      const durationSec = Math.max(0.1, +((finishedAt - activeReq.startedAt) / 1000).toFixed(2));

      const reqDecodeSpeed = genSecDiff > 0.05 ? +(genDiff / genSecDiff).toFixed(2) : activeReq.lastDecode;
      const reqPrefillSpeed = promptSecDiff > 0.05 ? +(promptDiff / promptSecDiff).toFixed(1) : activeReq.lastPrefill;

      if (genDiff > 0 || promptDiff > 0) {
        try {
          await pool.query(
            `INSERT INTO stat.llama_requests
             (started_at, finished_at, duration_sec, prompt_tokens, generated_tokens, decode_tok_s, prefill_tok_s, peak_vram_mib)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
            [
              activeReq.startedAt, finishedAt, durationSec,
              promptDiff, genDiff, reqDecodeSpeed, reqPrefillSpeed,
              Math.round(activeReq.peakVram)
            ]
          );
        } catch (e) {
          console.error('[DB] Ошибка записи запроса:', e.message);
        }
      }
      activeReq = null;
    }
  }
}

let tickCounter = 0;

async function collectMetrics() {
  let llama = {
    online: false, decode: 0, prefill: 0, kvRatio: 0,
    kvTokens: 0, busy: 0, queued: 0, totalGen: 0, totalPrompt: 0,
    genSecTotal: 0, promptSecTotal: 0
  };

  try {
    const text = await httpGetText(CONFIG.llamaHost, CONFIG.llamaPort, '/metrics');
    if (lastErrorLogged) {
      console.log('[Monitor] Связь с llama-server восстановлена!');
      lastErrorLogged = false;
    }
    const m = parsePrometheus(text);

    const totalGen = Math.round(m['llamacpp:tokens_predicted_total'] || 0);
    const genSecTotal = m['llamacpp:tokens_predicted_seconds_total'] || 0;
    const totalPrompt = Math.round(m['llamacpp:prompt_tokens_total'] || 0);
    const promptSecTotal = m['llamacpp:prompt_seconds_total'] || 0;

    let instDecode = +(m['llamacpp:predicted_tokens_seconds'] || 0).toFixed(2);
    let instPrefill = +(m['llamacpp:prompt_tokens_seconds'] || 0).toFixed(1);

    if (prevMetrics && prevMetrics.online) {
      const dGen = totalGen - prevMetrics.totalGen;
      const dGenSec = genSecTotal - prevMetrics.genSecTotal;
      if (dGen > 0 && dGenSec > 0.05) {
        instDecode = +(dGen / dGenSec).toFixed(2);
      }

      const dPrompt = totalPrompt - prevMetrics.totalPrompt;
      const dPromptSec = promptSecTotal - prevMetrics.promptSecTotal;
      if (dPrompt > 0 && dPromptSec > 0.05) {
        instPrefill = +(dPrompt / dPromptSec).toFixed(1);
      }
    }

    const maxSeq = Math.round(m['llamacpp:n_tokens_max'] || 0);
    const kvRatio = m['llamacpp:kv_cache_usage_ratio'] !== undefined
      ? +((m['llamacpp:kv_cache_usage_ratio'] || 0) * 100).toFixed(1)
      : +Math.min(100, (maxSeq / 32768) * 100).toFixed(1);

    llama = {
      online: true,
      decode: instDecode,
      prefill: instPrefill,
      kvRatio,
      kvTokens: m['llamacpp:kv_cache_tokens'] ? Math.round(m['llamacpp:kv_cache_tokens']) : maxSeq,
      busy: Math.round(m['llamacpp:requests_processing'] || 0),
      queued: Math.round(m['llamacpp:requests_deferred'] || 0),
      totalGen,
      totalPrompt,
      genSecTotal,
      promptSecTotal
    };
  } catch (e) {
    if (!lastErrorLogged) {
      console.error(`[Monitor] Ошибка опроса ${CONFIG.llamaHost}:${CONFIG.llamaPort}/metrics -> ${e.message}`);
      lastErrorLogged = true;
    }
  }

  const gpu = await getGpuStats();
  await trackRequest(llama, gpu);
  if (llama.online) prevMetrics = { ...llama };

  tickCounter++;
  if (tickCounter % 2 === 0) {
    try {
      await pool.query(
        `INSERT INTO stat.llama_metrics
         (online, decode, prefill, kv_ratio, kv_tokens, busy, queued, total_gen, total_prompt, vram_used, vram_total, gpu_util, temp, power)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)`,
        [
          llama.online, llama.decode, llama.prefill, llama.kvRatio,
          llama.kvTokens, llama.busy, llama.queued, llama.totalGen, llama.totalPrompt,
          Math.round(gpu.vramUsed), Math.round(gpu.vramTotal),
          Math.round(gpu.gpuUtil), Math.round(gpu.temp), gpu.power
        ]
      );
    } catch (e) {
      console.error('[DB] Ошибка записи метрик:', e.message);
    }
  }
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://localhost:${CONFIG.port}`);

  if (url.pathname === '/api/history') {
    const minutes = Math.max(1, parseInt(url.searchParams.get('minutes') || '60', 10));
    try {
      const statsRes = await pool.query(`
        SELECT
          ROUND(COALESCE(MIN(NULLIF(decode, 0)), 0), 1) AS min_decode,
          ROUND(COALESCE(AVG(NULLIF(decode, 0)), 0), 1) AS avg_decode,
          ROUND(COALESCE(MAX(decode), 0), 1) AS max_decode,
          ROUND(COALESCE(MIN(NULLIF(prefill, 0)), 0), 1) AS min_prefill,
          ROUND(COALESCE(AVG(NULLIF(prefill, 0)), 0), 1) AS avg_prefill,
          ROUND(COALESCE(MAX(prefill), 0), 1) AS max_prefill,
          COALESCE(MIN(vram_used), 0) AS min_vram,
          ROUND(COALESCE(AVG(vram_used), 0), 0) AS avg_vram,
          COALESCE(MAX(vram_used), 0) AS max_vram,
          ROUND(COALESCE(AVG(gpu_util), 0), 0) AS avg_gpu,
          COALESCE(MAX(gpu_util), 0) AS max_gpu,
          COALESCE(MAX(temp), 0) AS max_temp
        FROM stat.llama_metrics
        WHERE recorded_at >= NOW() - ($1 || ' minutes')::INTERVAL
      `, [minutes]);

      const s = statsRes.rows[0];

      const rowsRes = await pool.query(`
        WITH numbered AS (
          SELECT
            EXTRACT(EPOCH FROM recorded_at) * 1000 AS t,
            online, decode::float, prefill::float, kv_ratio::float AS "kvRatio",
            kv_tokens AS "kvTokens", busy, queued, total_gen AS "totalGen",
            vram_used AS "vramUsed", vram_total AS "vramTotal",
            gpu_util AS "gpuUtil", temp, power::float,
            ROW_NUMBER() OVER (ORDER BY recorded_at ASC) AS rn,
            COUNT(*) OVER () AS cnt
          FROM stat.llama_metrics
          WHERE recorded_at >= NOW() - ($1 || ' minutes')::INTERVAL
        )
        SELECT t, online, decode, prefill, "kvRatio", "kvTokens", busy, queued, "totalGen", "vramUsed", "vramTotal", "gpuUtil", temp, power
        FROM numbered
        WHERE cnt <= 400 OR MOD(rn, GREATEST(1, cnt / 400)) = 0
        ORDER BY t ASC
      `, [minutes]);

      const latestRes = await pool.query(`
        SELECT
          online, decode::float, prefill::float, kv_ratio::float AS "kvRatio",
          kv_tokens AS "kvTokens", busy, queued, total_gen AS "totalGen",
          vram_used AS "vramUsed", vram_total AS "vramTotal",
          gpu_util AS "gpuUtil", temp, power::float
        FROM stat.llama_metrics
        ORDER BY id DESC LIMIT 1
      `);

      const reqsRes = await pool.query(`
        SELECT
          id,
          EXTRACT(EPOCH FROM finished_at) * 1000 AS t,
          duration_sec::float AS duration,
          prompt_tokens AS prompt,
          generated_tokens AS output,
          decode_tok_s::float AS decode,
          prefill_tok_s::float AS prefill,
          peak_vram_mib AS vram
        FROM stat.llama_requests
        ORDER BY id DESC
        LIMIT 20
      `);

      const payload = {
        latest: latestRes.rows[0] || {},
        summary: {
          decode: { min: +s.min_decode, avg: +s.avg_decode, max: +s.max_decode },
          prefill: { min: +s.min_prefill, avg: +s.avg_prefill, max: +s.max_prefill },
          vram: { min: +s.min_vram, avg: +s.avg_vram, max: +s.max_vram },
          gpuUtil: { avg: +s.avg_gpu, max: +s.max_gpu },
          temp: { max: +s.max_temp }
        },
        series: rowsRes.rows,
        requests: reqsRes.rows
      };

      res.writeHead(200, { 'Content-Type': 'application/json' });
      return res.end(JSON.stringify(payload));
    } catch (e) {
      res.writeHead(500, { 'Content-Type': 'application/json' });
      return res.end(JSON.stringify({ error: e.message }));
    }
  }

  if (url.pathname === '/api/clear' && req.method === 'POST') {
    await pool.query('TRUNCATE TABLE stat.llama_metrics, stat.llama_requests RESTART IDENTITY');
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify({ ok: true }));
  }

  const htmlPath = path.join(__dirname, 'public', 'index.html');
  fs.readFile(htmlPath, (err, content) => {
    if (err) {
      res.writeHead(500);
      return res.end('index.html not found');
    }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    res.end(content);
  });
});

initDb()
  .then(() => {
    setInterval(collectMetrics, CONFIG.pollIntervalMs);
    collectMetrics();
    server.listen(CONFIG.port, '0.0.0.0', () => {
      console.log(`[Monitor] Веб-интерфейс запущен: http://localhost:${CONFIG.port}`);
    });
  })
  .catch((err) => {
    console.error('[DB] Не удалось подключиться к PostgreSQL:', err.message);
    process.exit(1);
  });
