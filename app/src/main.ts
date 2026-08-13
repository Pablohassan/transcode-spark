/**
 * transcode-service — Hono+Bun app dans le container Docker.
 * Expose:
 *   GET  /             descripteur
 *   GET  /health       healthcheck (waker + Docker HEALTHCHECK)
 *   GET  /codecs       liste NVENC encoders (introspection ffmpeg)
 *   POST /jobs         upload + lance transcode -> {job_id, status, input, params}
 *   GET  /jobs         liste jobs (queued/running/done/failed)
 *   GET  /jobs/{id}    status + progress d'un job
 *   GET  /jobs/{id}/output  streaming download du fichier transcode
 *   DELETE /jobs/{id}  cleanup (kill ffmpeg, delete files)
 */
import { Hono, type Context } from 'hono'
import { logger } from 'hono/logger'
import busboy from 'busboy'
import { randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { createWriteStream } from 'node:fs'
import { unlink, stat } from 'node:fs/promises'
import { pipeline } from 'node:stream/promises'
import {
  createJob,
  deleteJob,
  getJob,
  listJobs,
  exportJobForApi,
  config,
  activeStagingPaths,
  memoryStatus,
  retryJob,
  type TargetCodec,
  type JobParams,
} from './jobs.ts'

const VERSION = '0.5.0'
// 24 GB (2026-08-12): possible depuis l'upload streaming (memoire constante).
// Doit rester aligne avec nginx client_max_body_size et waker maxRequestBodySize.
const MAX_UPLOAD_BYTES = 24 * 1024 * 1024 * 1024
const app = new Hono()
app.use('*', logger())

const VALID_CODECS: TargetCodec[] = ['h264_nvenc', 'hevc_nvenc', 'av1_nvenc']
const VALID_PRESETS = ['p1', 'p2', 'p3', 'p4', 'p5', 'p6', 'p7']
const VALID_AUDIO_MODES = ['auto', 'copy', 'aac']

// -----------------------------------------------------------------------------
// Endpoints simples (health, codecs, racine)
// -----------------------------------------------------------------------------

app.get('/', (c) =>
  c.json({
    service: 'transcode-service',
    version: VERSION,
    description: 'ffmpeg + NVENC transcode API (h264/hevc/av1)',
    // Doc publique (sans auth) servie via nginx - cf. agents.md a la racine du domaine
    docs_url: 'https://transcode.agi-so.fr/agents.md',
    llms_txt: 'https://transcode.agi-so.fr/llms.txt',
    auth: {
      type: 'http_basic',
      realm: 'transcode-service',
      doc: 'Set HTTP header: Authorization: Basic <base64(user:password)>',
    },
    endpoints: [
      'GET    /health',
      'GET    /codecs',
      'POST   /jobs',
      'GET    /jobs',
      'GET    /jobs/{id}',
      'GET    /jobs/{id}/output',
      'POST   /jobs/{id}/retry',
      'DELETE /jobs/{id}',
    ],
    config: {
      max_concurrent_jobs: config.MAX_CONCURRENT_JOBS,
      job_ttl_minutes: config.JOB_TTL_MINUTES,
    },
  }),
)

app.get('/health', async (c) =>
  c.json({
    status: 'ok',
    version: VERSION,
    runtime: 'bun',
    framework: 'hono',
    // Memoire de la MACHINE (unifiee CPU/GPU sur GB10), pas celle du container:
    // c'est elle qui decide si un transcode peut demarrer. canStartTranscode a
    // false => les nouveaux jobs attendent en 'queued' au lieu d'echouer.
    memory: await memoryStatus(),
  }),
)

app.get('/codecs', async (c) => {
  try {
    const proc = Bun.spawn(['ffmpeg', '-hide_banner', '-encoders'], {
      stdout: 'pipe',
      stderr: 'pipe',
    })
    const stdout = await new Response(proc.stdout).text()
    await proc.exited
    const nvencEncoders = stdout
      .split('\n')
      .filter((l) => l.toLowerCase().includes('nvenc'))
      .map((l) => l.trim())
    return c.json({
      ffmpeg_ok: proc.exitCode === 0,
      nvenc_encoders: nvencEncoders,
      supported_target_codecs: VALID_CODECS,
      supported_presets: VALID_PRESETS,
      supported_audio_modes: VALID_AUDIO_MODES,
      supported_target_heights: [0, 360, 480, 576, 720, 1080, 1440, 2160],
    })
  } catch (err) {
    return c.json(
      {
        error: 'ffmpeg execution failed',
        detail: err instanceof Error ? err.message : String(err),
      },
      500,
    )
  }
})

// -----------------------------------------------------------------------------
// Jobs API
// -----------------------------------------------------------------------------

/**
 * POST /jobs  multipart upload:
 *   file               required, la video
 *   target_codec       h264_nvenc | hevc_nvenc | av1_nvenc       (defaut: h264_nvenc)
 *   target_height      0|480|720|1080|...                        (defaut: 720, 0=source)
 *   preset             p1..p7                                     (defaut: p4)
 *   cq                 0..51 NVENC constant quality              (defaut: 23)
 *   target_bitrate     bitrate cible (ex: '1500k', '2M')         (optionnel, prend le pas sur cq si fourni)
 *   audio_mode         auto|copy|aac                              (defaut: auto)
 *   audio_bitrate      ex: 128k                                   (defaut: 128k)
 *   audio_stream       'auto' ou index numerique                  (defaut: auto)
 */
app.post('/jobs', async (c) => {
  const contentType = c.req.header('content-type') ?? ''
  if (!contentType.toLowerCase().includes('multipart/form-data')) {
    return c.json({ error: 'invalid_multipart', detail: 'expected multipart/form-data' }, 400)
  }
  if (!c.req.raw.body) {
    return c.json({ error: 'invalid_multipart', detail: 'empty request body' }, 400)
  }

  const stagedPath = `${config.DATA_DIR}/incoming/upload-${randomUUID()}.part`
  // Le staging n'appartient encore a aucun job (celui-ci n'est cree qu'une fois le
  // fichier entierement recu): sans ce marqueur, cleanupOrphanFiles pourrait
  // l'effacer en plein upload — un transfert de 24 GB dure plusieurs heures.
  activeStagingPaths.add(stagedPath)
  try {
    return await ingestUpload(c, contentType, stagedPath)
  } finally {
    activeStagingPaths.delete(stagedPath)
  }
})

/**
 * Corps de POST /jobs: parse multipart en STREAMING (busboy) -> validation -> job.
 *
 * Le fichier est ecrit sur disque au fil de l'eau, chunk par chunk -> RSS constant
 * (~50 MB) quelle que soit sa taille. L'ancien `await c.req.formData()` bufferisait
 * tout l'upload en RAM: un film de 10-12 GB depassait la mem_limit du container ->
 * oom-kill cgroup du process bun en plein upload -> 502 proxy_error
 * ConnectionRefused (incident 2026-08-12).
 */
async function ingestUpload(c: Context, contentType: string, stagedPath: string): Promise<Response> {
  const fields: Record<string, string> = {}
  let originalFilename: string | undefined
  let truncated = false

  try {
    await new Promise<void>((resolve, reject) => {
      const bb = busboy({
        headers: { 'content-type': contentType },
        limits: { files: 1, fileSize: MAX_UPLOAD_BYTES, fields: 32, fieldSize: 4096 },
      })
      let filePipeline: Promise<void> | null = null

      bb.on('field', (name, value) => {
        fields[name] = value
      })
      bb.on('file', (name, stream, info) => {
        if (name !== 'file' || filePipeline) {
          stream.resume() // drain les parts inattendues sans les stocker
          return
        }
        originalFilename = info.filename || 'input.bin'
        stream.on('limit', () => {
          truncated = true
        })
        filePipeline = pipeline(stream, createWriteStream(stagedPath))
      })
      bb.on('error', reject)
      bb.on('close', () => {
        ;(filePipeline ?? Promise.resolve()).then(resolve, reject)
      })
      // Consommation PULL explicite du body: on ne lit le chunk suivant qu'apres
      // que busboy a accepte le precedent (write() false -> attendre 'drain').
      // Ne PAS remplacer par Readable.fromWeb(...).pipe(bb): la backpressure ne
      // se propage pas a travers le pont web->node de Bun et le body entier
      // s'accumule en RAM (mesure: RSS 12.2 GB pour un upload de 11.5 GB).
      ;(async () => {
        const reader = (c.req.raw.body as ReadableStream<Uint8Array>).getReader()
        try {
          while (true) {
            const { done, value } = await reader.read()
            if (done) break
            if (value && value.length > 0 && !bb.write(value)) {
              await once(bb, 'drain')
            }
          }
          bb.end()
        } catch (err) {
          bb.destroy(err instanceof Error ? err : new Error(String(err)))
          reject(err)
        }
      })()
    })
  } catch (err) {
    await unlink(stagedPath).catch(() => {})
    return c.json({ error: 'invalid_multipart', detail: String(err) }, 400)
  }

  if (truncated) {
    await unlink(stagedPath).catch(() => {})
    return c.json({ error: 'payload_too_large', max_bytes: MAX_UPLOAD_BYTES }, 413)
  }
  const stagedSize = originalFilename
    ? await stat(stagedPath).then((s) => s.size).catch(() => 0)
    : 0
  if (!originalFilename || stagedSize === 0) {
    await unlink(stagedPath).catch(() => {})
    return c.json({ error: 'missing_file', detail: 'multipart field "file" required' }, 400)
  }

  // Parse params
  const targetCodec = fields.target_codec ?? 'h264_nvenc'
  const targetHeightRaw = fields.target_height ?? '720'
  const preset = fields.preset ?? 'p4'
  const cqRaw = fields.cq ?? '23'
  const targetBitrate = fields.target_bitrate || undefined
  const audioMode = fields.audio_mode ?? 'auto'
  const audioBitrate = fields.audio_bitrate ?? '128k'
  const audioStream = fields.audio_stream ?? 'auto'

  // Validation (le fichier est deja stage sur disque -> unlink sur chaque rejet)
  const rejectStaged = async (body: Record<string, unknown>) => {
    await unlink(stagedPath).catch(() => {})
    return c.json(body, 400)
  }
  if (!VALID_CODECS.includes(targetCodec as TargetCodec)) {
    return rejectStaged({ error: 'invalid_target_codec', allowed: VALID_CODECS, got: targetCodec })
  }
  if (!VALID_PRESETS.includes(preset)) {
    return rejectStaged({ error: 'invalid_preset', allowed: VALID_PRESETS, got: preset })
  }
  if (!VALID_AUDIO_MODES.includes(audioMode)) {
    return rejectStaged({ error: 'invalid_audio_mode', allowed: VALID_AUDIO_MODES, got: audioMode })
  }
  const targetHeight = Number(targetHeightRaw)
  if (!Number.isFinite(targetHeight) || targetHeight < 0) {
    return rejectStaged({ error: 'invalid_target_height', got: targetHeightRaw })
  }
  const cq = Number(cqRaw)
  if (!Number.isInteger(cq) || cq < 0 || cq > 51) {
    return rejectStaged({ error: 'invalid_cq', allowed: '0..51', got: cqRaw })
  }
  if (targetBitrate && !/^\d+[kKmM]?$/.test(targetBitrate)) {
    return rejectStaged({ error: 'invalid_target_bitrate', allowed: 'ex: 1500k, 2M, 8000000', got: targetBitrate })
  }

  const params: JobParams = {
    targetCodec: targetCodec as TargetCodec,
    targetHeight,
    preset,
    cq,
    targetBitrate,
    audioMode: audioMode as JobParams['audioMode'],
    audioBitrate,
    audioStream,
  }

  try {
    const job = await createJob({ stagedPath, filename: originalFilename, params })
    return c.json(exportJobForApi(job), 201)
  } catch (err) {
    await unlink(stagedPath).catch(() => {})
    return c.json(
      { error: 'job_creation_failed', detail: err instanceof Error ? err.message : String(err) },
      500,
    )
  }
}

app.get('/jobs', (c) => {
  return c.json({
    count: listJobs().length,
    jobs: listJobs().map(exportJobForApi),
  })
})

app.get('/jobs/:id', (c) => {
  const id = c.req.param('id')
  const job = getJob(id)
  if (!job) return c.json({ error: 'not_found', job_id: id }, 404)
  return c.json(exportJobForApi(job))
})

app.get('/jobs/:id/output', async (c) => {
  const id = c.req.param('id')
  const job = getJob(id)
  if (!job) return c.json({ error: 'not_found', job_id: id }, 404)
  if (job.status !== 'done' || !job.output?.ready) {
    return c.json(
      {
        error: 'output_not_ready',
        status: job.status,
        progress: job.progress,
      },
      409,
    )
  }
  const fileBun = Bun.file(job.output.path)
  if (!(await fileBun.exists())) {
    return c.json({ error: 'output_file_missing', path: job.output.path }, 500)
  }

  // Streaming download (le browser/client telecharge le fichier)
  // RFC 5987: fallback ASCII + filename* UTF-8 percent-encoded.
  // Bun rejette tout char > 0x7F dans une valeur de header (RFC 7230 strict).
  const downloadName = job.input.filename.replace(/\.[^.]+$/, '') + '.mp4'
  const asciiSafe = downloadName.replace(/[^\x20-\x7E]/g, '_').replace(/"/g, "'")
  const utf8Encoded = encodeURIComponent(downloadName)
  return new Response(fileBun.stream(), {
    headers: {
      'Content-Type': 'video/mp4',
      'Content-Length': String(job.output.sizeBytes),
      'Content-Disposition': `attachment; filename="${asciiSafe}"; filename*=UTF-8''${utf8Encoded}`,
      'Cache-Control': 'no-store',
    },
  })
})

/**
 * POST /jobs/{id}/retry — relance un job termine depuis le fichier deja uploade.
 * Evite de re-televerser plusieurs GB apres un echec transitoire (CUDA OOM,
 * redemarrage du service en pleine operation).
 */
app.post('/jobs/:id/retry', (c) => {
  const id = c.req.param('id')
  const { ok, reason } = retryJob(id)
  if (ok) return c.json(exportJobForApi(getJob(id)!))
  if (reason === 'not_found') return c.json({ error: 'not_found', job_id: id }, 404)
  if (reason === 'source_missing') {
    return c.json(
      { error: 'source_missing', detail: 'fichier source absent, re-upload necessaire', job_id: id },
      409,
    )
  }
  return c.json({ error: 'already_active', detail: 'job deja en queue ou en cours', job_id: id }, 409)
})

app.delete('/jobs/:id', async (c) => {
  const id = c.req.param('id')
  const ok = await deleteJob(id)
  if (!ok) return c.json({ error: 'not_found', job_id: id }, 404)
  return c.json({ deleted: true, job_id: id })
})

// -----------------------------------------------------------------------------
// Server
// -----------------------------------------------------------------------------

export default {
  // 8001 en prod (le container publie ce port); surchargeable pour lancer une
  // instance de test a cote sans entrer en conflit avec le service en place.
  port: Number(process.env.PORT ?? '8001'),
  fetch: app.fetch,
  // Disable Bun idle timeout for long uploads/downloads
  idleTimeout: 0,
  // 24 GB max body (mirror nginx config client_max_body_size)
  maxRequestBodySize: 24 * 1024 * 1024 * 1024,
}

console.log(`[transcode-service v${VERSION}] listening on :8001 (Bun ${Bun.version})`)
console.log(`  max concurrent jobs: ${config.MAX_CONCURRENT_JOBS}`)
console.log(`  job ttl (minutes):   ${config.JOB_TTL_MINUTES}`)
console.log(`  data dir:            ${config.DATA_DIR}`)
