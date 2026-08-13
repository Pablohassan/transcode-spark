/**
 * Jobs lifecycle: state in-memory + spawn ffmpeg + progress tracking + queue.
 *
 * Pattern: async jobs avec polling (cf. reencode-tui.sh qui lance N transcodes en parallele
 * et doit pouvoir tracker chacun individuellement).
 *
 * State stocke en RAM (Map). Acceptable car:
 *   - le scale-to-zero stoppera le container apres 30 min d'idle (waker)
 *   - les fichiers /data/{incoming,output}/ persistent sur le volume Docker
 *   - au re-wake, le state est neuf - les vieux jobs disparaissent (acceptable pour notre cas,
 *     les clients sont supposes finir leurs polls dans une session active)
 * Pour persistance vraie (jobs qui survivent les restarts): basculer vers Bun.SQLite ou Redis.
 */
import { spawn, type Subprocess } from 'bun'
import { randomUUID } from 'node:crypto'
import { mkdir, unlink, stat, rename, readdir } from 'node:fs/promises'
import { existsSync } from 'node:fs'

export type JobStatus = 'queued' | 'running' | 'done' | 'failed'

export type TargetCodec = 'h264_nvenc' | 'hevc_nvenc' | 'av1_nvenc'

export interface JobInput {
  filename: string
  sizeBytes: number
  codec?: string
  height?: number
  width?: number
  audioCodec?: string
  durationSeconds?: number
}

export interface JobParams {
  targetCodec: TargetCodec
  targetHeight: number // 0 = no rescale
  preset: string       // p1..p7
  /** Constant Quality (utilise si targetBitrate non fourni). 0..51, ~equivalent CRF libx264. */
  cq: number
  /** Bitrate cible alternatif au cq (ex: '1500k', '2M'). Prend le pas sur cq si defini. */
  targetBitrate?: string
  audioMode: 'auto' | 'copy' | 'aac'
  audioBitrate: string
  audioStream: string  // 'auto' or numeric index
}

export interface JobProgress {
  percent: number
  outTimeSeconds: number
  fps: number
  speed: string
  frame: number
}

export interface JobOutput {
  path: string
  sizeBytes: number
  ready: boolean
}

export interface Job {
  id: string
  status: JobStatus
  createdAt: number
  startedAt?: number
  finishedAt?: number
  input: JobInput
  inputPath: string
  params: JobParams
  output?: JobOutput
  progress: JobProgress
  error?: string
  /** Pourquoi un job 'queued' n'a pas encore demarre (memoire, relance CUDA). */
  queueReason?: string
  /** Relances deja consommees apres un CUDA OOM. */
  cudaRetries?: number
  /** Backoff: instant avant lequel ce job ne doit pas etre relance. */
  nextAttemptAt?: number
  /** Depuis quand ce job patiente faute de memoire (cf. MAX_QUEUE_HOLD_MIN). */
  queuedSince?: number
  proc?: Subprocess
}

const DATA_DIR = process.env.DATA_DIR ?? '/data'
const MAX_CONCURRENT_JOBS = Number(process.env.MAX_CONCURRENT_JOBS ?? '4')
/**
 * Retention d'un job termine. 12 h et non 1 h: le TTL court la duree du DOWNLOAD,
 * pas celle du transcode. Un output de 24 GB tire a ~1.4 MB/s (debit observe chez
 * un client) demande ~5 h, et l'utilisateur ne lance pas forcement son download
 * dans la minute. Le 2026-08-12, JOB_TTL_MINUTES=60 a supprime l'output du job
 * e12963ff (4.25 GB) pendant que le client essayait encore de le recuperer.
 */
const JOB_TTL_MINUTES = Number(process.env.JOB_TTL_MINUTES ?? '720')
/**
 * Age minimum avant qu'un fichier sans job associe soit considere orphelin.
 * Large exprès: la mtime d'un upload en cours d'ecriture bouge en permanence,
 * donc ce seuil ne peut viser qu'un transfert totalement stale.
 */
const ORPHAN_MIN_AGE_MINUTES = Number(process.env.ORPHAN_MIN_AGE_MINUTES ?? '120')

/**
 * Memoire libre exigee avant de lancer un ffmpeg.
 *
 * Le GB10 a une memoire UNIFIEE: ffmpeg et les vLLM puisent dans le meme pot de
 * 121 GiB, dont ~98 GiB sont deja pris par les LLM (84 GiB cote GPU + ~14 GiB de
 * RSS). Sous un certain seuil, `cuCtxCreate` ne peut plus creer de contexte CUDA
 * et ffmpeg meurt en exit 187 APRES que le client a televerse son fichier.
 *
 * Mesures du 2026-08-13 (Prometheus, dgx-spark-31):
 *   echecs a 11,1 / 11,4 / 11,5 / 11,6 GiB ... et encore a 14,8 GiB
 *   succes  a 16,6 GiB
 * Le seuil reel est donc entre 14,8 et 16,6: on prend 16. Une valeur plus basse
 * (13 essaye un temps) laisse partir des transcodes qui echouent quand meme.
 * Le blocage n'est jamais definitif: cf. MAX_QUEUE_HOLD_MIN.
 */
const MEM_MIN_AVAILABLE_GIB = Number(process.env.MEM_MIN_AVAILABLE_GIB ?? '16')
/**
 * Au-dela de cette attente, on lance le transcode meme sous le seuil.
 * Sans ce garde-fou inverse, une machine durablement basse (12 GiB pendant 7 h le
 * 2026-08-13) ne transcoderait plus jamais rien: mieux vaut tenter et echouer en
 * une seconde que de refuser indefiniment.
 */
const MAX_QUEUE_HOLD_MIN = Number(process.env.MAX_QUEUE_HOLD_MIN ?? '20')
/** Nombre de relances d'un job tue par un CUDA OOM avant abandon definitif. */
const MAX_CUDA_RETRIES = Number(process.env.MAX_CUDA_RETRIES ?? '10')

/**
 * Memoire disponible de la MACHINE, en GiB. Le container partage le /proc de
 * l'host (verifie: valeurs identiques a 64 kB pres), donc c'est bien la memoire
 * reelle que l'on lit, pas celle du cgroup.
 * En cas de lecture impossible, renvoie Infinity: le garde-fou s'efface plutot
 * que de bloquer tous les transcodes.
 */
async function memAvailableGiB(): Promise<number> {
  try {
    const text = await Bun.file('/proc/meminfo').text()
    const m = text.match(/^MemAvailable:\s+(\d+) kB/m)
    return m ? Number(m[1]) / 1048576 : Infinity
  } catch {
    return Infinity
  }
}

const incomingDir = `${DATA_DIR}/incoming`
const outputDir = `${DATA_DIR}/output`

await mkdir(incomingDir, { recursive: true }).catch(() => {})
await mkdir(outputDir, { recursive: true }).catch(() => {})

const jobs = new Map<string, Job>()

/**
 * Chemins de staging d'uploads en cours. Un upload de 24 GB peut durer des heures
 * sans qu'aucun job n'existe encore (le job n'est cree qu'une fois le fichier
 * recu), donc le nettoyage des orphelins doit les epargner explicitement.
 */
export const activeStagingPaths = new Set<string>()

// -----------------------------------------------------------------------------
// Persistance du state
//
// La Map vit en RAM, et le waker arrete le container apres 30 min d'inactivite.
// Sans persistance, l'enchainement normal "je lance un transcode, je reviens plus
// tard chercher le fichier" perd le job: l'output existe toujours sur le disque
// mais plus rien ne le référence, et il finit en orphelin. Un JSON atomique sur le
// bind mount suffit — le volume de donnees est minuscule et la verite reste les
// fichiers eux-memes, que l'on revalide a la restauration.
// -----------------------------------------------------------------------------

const stateDir = `${DATA_DIR}/state`
const stateFile = `${stateDir}/jobs.json`

let persisting = false
let persistRequested = false

/** Persiste le state, en serialisant les appels (le rename ne tolere pas de course). */
function schedulePersist(): void {
  if (persisting) {
    persistRequested = true
    return
  }
  persisting = true
  void persistJobs().finally(() => {
    persisting = false
    if (persistRequested) {
      persistRequested = false
      schedulePersist()
    }
  })
}

async function persistJobs(): Promise<void> {
  try {
    const snapshot = [...jobs.values()].map(exportJobForApi)
    // Ecriture atomique: un container tue en plein write ne doit pas laisser un
    // JSON tronque qui ferait perdre TOUS les jobs au demarrage suivant.
    await Bun.write(`${stateFile}.tmp`, JSON.stringify({ version: 1, savedAt: Date.now(), jobs: snapshot }))
    await rename(`${stateFile}.tmp`, stateFile)
  } catch (err) {
    console.error('[state] persist failed:', err)
  }
}

/**
 * Recharge les jobs du process precedent, en revalidant chacun contre le disque:
 * un job ne survit que si ses fichiers sont encore la.
 */
async function restoreJobs(): Promise<void> {
  let parsed: { jobs?: Array<Omit<Job, 'proc'>> }
  try {
    const f = Bun.file(stateFile)
    if (!(await f.exists())) return
    parsed = (await f.json()) as typeof parsed
  } catch (err) {
    console.error('[state] fichier de state illisible, on repart a vide:', err)
    return
  }

  let restored = 0
  let requeued = 0
  let failed = 0
  for (const saved of parsed.jobs ?? []) {
    const job = saved as Job
    if (job.status === 'running' || job.status === 'queued') {
      // Le ffmpeg est mort avec le container precedent. Si l'input est encore la,
      // on peut relancer; sinon le job est definitivement perdu.
      if (existsSync(job.inputPath)) {
        job.status = 'queued'
        job.progress = { percent: 0, outTimeSeconds: 0, fps: 0, speed: '0x', frame: 0 }
        requeued++
      } else {
        job.status = 'failed'
        job.error = 'interrompu par un redemarrage (fichier source absent)'
        failed++
      }
    } else if (job.status === 'done' && !(job.output?.path && existsSync(job.output.path))) {
      job.status = 'failed'
      job.error = 'output absent du disque (TTL ou nettoyage passe par la)'
      failed++
    }
    jobs.set(job.id, job)
    restored++
  }

  if (restored > 0) {
    console.log(
      `[state] ${restored} job(s) restaure(s) depuis ${stateFile} ` +
        `(${requeued} remis en queue, ${failed} marques failed)`,
    )
  }
  if (requeued > 0) processQueue()
}

/**
 * Supprime les fichiers de /data qui n'appartiennent a aucun job connu.
 *
 * Necessaire parce que le state des jobs vit en RAM: chaque redemarrage du
 * container vide la Map et abandonne definitivement les fichiers correspondants,
 * que le TTL ne peut plus voir. Constat du 2026-08-12: 19 GB accumules dans
 * /data/incoming. Un job actif est protege par `known`, un upload en cours par
 * activeStagingPaths ET par sa mtime (elle bouge a chaque chunk ecrit).
 */
export async function cleanupOrphanFiles(reason: string): Promise<{ removed: number; bytes: number }> {
  const known = new Set<string>(activeStagingPaths)
  for (const job of jobs.values()) {
    known.add(job.inputPath)
    if (job.output?.path) known.add(job.output.path)
    known.add(`${outputDir}/${job.id}.progress`)
  }

  const now = Date.now()
  let removed = 0
  let bytes = 0
  for (const dir of [incomingDir, outputDir]) {
    let entries: string[]
    try {
      entries = await readdir(dir)
    } catch {
      continue
    }
    for (const name of entries) {
      const full = `${dir}/${name}`
      if (known.has(full)) continue
      try {
        const s = await stat(full)
        if (!s.isFile()) continue
        if (now - s.mtimeMs < ORPHAN_MIN_AGE_MINUTES * 60_000) continue
        await unlink(full)
        removed++
        bytes += s.size
      } catch {
        // course avec un autre nettoyage ou fichier deja parti: sans consequence
      }
    }
  }
  if (removed > 0) {
    console.log(
      `[cleanup:${reason}] ${removed} fichier(s) orphelin(s) supprime(s), ` +
        `${(bytes / 1e9).toFixed(2)} GB liberes`,
    )
  }
  return { removed, bytes }
}

export function listJobs(): Job[] {
  return [...jobs.values()].sort((a, b) => b.createdAt - a.createdAt)
}

export function getJob(id: string): Job | undefined {
  return jobs.get(id)
}

export function countRunning(): number {
  let n = 0
  for (const j of jobs.values()) if (j.status === 'running') n++
  return n
}

/**
 * Probe input file via ffprobe. Renvoie codec, dimensions, duree, audio codec.
 */
export async function probeInput(filepath: string): Promise<Partial<JobInput>> {
  const proc = spawn(
    [
      'ffprobe',
      '-v', 'error',
      '-show_entries', 'stream=codec_name,codec_type,height,width:format=duration',
      '-of', 'json',
      filepath,
    ],
    { stdout: 'pipe', stderr: 'pipe' },
  )
  const out = await new Response(proc.stdout).text()
  await proc.exited
  if (proc.exitCode !== 0) {
    throw new Error(`ffprobe failed: ${await new Response(proc.stderr).text()}`)
  }
  try {
    const data = JSON.parse(out) as {
      streams?: Array<{
        codec_name: string
        codec_type: 'video' | 'audio'
        height?: number
        width?: number
      }>
      format?: { duration?: string }
    }
    const video = data.streams?.find((s) => s.codec_type === 'video')
    const audio = data.streams?.find((s) => s.codec_type === 'audio')
    return {
      codec: video?.codec_name,
      height: video?.height,
      width: video?.width,
      audioCodec: audio?.codec_name,
      durationSeconds: data.format?.duration ? Math.floor(Number(data.format.duration)) : undefined,
    }
  } catch (err) {
    throw new Error(`ffprobe parse error: ${err}`)
  }
}

/**
 * Build ffmpeg args from job params.
 * Aligne sur la logique de reencode-tui.sh (target_height, audio copy si compatible, etc.)
 * mais avec h264_nvenc au lieu de libx264.
 */
function buildFfmpegArgs(job: Job, outPath: string, progressPath: string): string[] {
  const args: string[] = ['-y', '-nostdin', '-hide_banner', '-loglevel', 'warning']

  // Input avec hardware decode si possible (NVENC peut aussi decoder via cuvid)
  // On laisse ffmpeg auto-detect le decodeur pour rester compatible (h264_cuvid, hevc_cuvid...)
  args.push('-hwaccel', 'cuda', '-hwaccel_output_format', 'cuda')
  args.push('-i', job.inputPath)

  // Audio mapping
  if (job.params.audioStream !== 'auto') {
    args.push('-map', '0:v:0', '-map', `0:${job.params.audioStream}`)
  } else {
    args.push('-map', '0:v:0', '-map', '0:a:0?')
  }

  // Video: rescale + encode NVENC
  // Avec hwaccel cuda, le frame est sur GPU - utiliser scale_npp ou scale_cuda pour rester GPU-side
  const vfilters: string[] = []
  if (job.params.targetHeight > 0 && (job.input.height ?? 0) > job.params.targetHeight) {
    // scale_cuda preserve aspect ratio (-2:H = round to even, keep aspect)
    vfilters.push(`scale_cuda=-2:${job.params.targetHeight}`)
  }
  if (vfilters.length > 0) {
    args.push('-vf', vfilters.join(','))
  }

  // Codec video NVENC
  args.push('-c:v', job.params.targetCodec)
  args.push('-preset', job.params.preset)

  // Rate control: bitrate cible (CBR) ou Constant Quality (VBR)
  // - targetBitrate fourni -> rate control par bitrate (predictible, plus rapide)
  // - sinon -> -cq <N> + -b:v 0 (Constant Quality, qualite cible, varie en taille)
  if (job.params.targetBitrate) {
    args.push('-b:v', job.params.targetBitrate)
    args.push('-maxrate', job.params.targetBitrate)
    args.push('-bufsize', job.params.targetBitrate)
  } else {
    args.push('-cq', String(job.params.cq))
    args.push('-b:v', '0')
  }

  // Audio
  const audioMode = job.params.audioMode === 'auto'
    ? (job.input.audioCodec === 'aac' ? 'copy' : 'aac')
    : job.params.audioMode
  if (audioMode === 'copy') {
    args.push('-c:a', 'copy')
  } else {
    args.push('-c:a', 'aac', '-b:a', job.params.audioBitrate)
  }

  // Flags MP4
  args.push('-movflags', '+faststart')

  // Progress vers fichier (parsable par worker)
  args.push('-progress', progressPath)

  args.push(outPath)
  return args
}

/**
 * Demarre ffmpeg pour un job (passe en status running).
 * Lance un loop de progress tracking en parallele (non bloquant).
 */
async function startFfmpeg(job: Job): Promise<void> {
  // CRITIQUE: reserver le slot avant tout await. Sinon processQueue itere sur les
  // jobs queued, lance startFfmpeg(job1), await Bun.write rend la main au caller,
  // job1.status est encore 'queued' -> countRunning() = 0 -> lance job2, job3...
  // Resultat: MAX_CONCURRENT_JOBS=1 contourne, 4 ffmpeg parallels -> OOM/SIGKILL 137.
  job.status = 'running'
  job.startedAt = Date.now()

  const outPath = `${outputDir}/${job.id}.mp4`
  const progressPath = `${outputDir}/${job.id}.progress`

  await Bun.write(progressPath, '')

  job.output = { path: outPath, sizeBytes: 0, ready: false }

  schedulePersist()

  const args = buildFfmpegArgs(job, outPath, progressPath)
  console.log(`[job ${job.id}] spawn: ffmpeg ${args.join(' ')}`)

  const proc = spawn(['ffmpeg', ...args], {
    stdout: 'pipe',
    stderr: 'pipe',
  })
  job.proc = proc

  // Parse progress file periodiquement
  const progressInterval = setInterval(async () => {
    try {
      const text = await Bun.file(progressPath).text()
      const lines = text.trim().split('\n')
      const parsed: Record<string, string> = {}
      for (const line of lines) {
        const eq = line.indexOf('=')
        if (eq < 0) continue
        parsed[line.slice(0, eq)] = line.slice(eq + 1)
      }
      const outTimeUs = Number(parsed.out_time_us || '0')
      const outTimeS = outTimeUs / 1_000_000
      const duration = job.input.durationSeconds || 1
      job.progress = {
        percent: Math.min(100, Math.round((outTimeS / duration) * 100)),
        outTimeSeconds: Math.round(outTimeS),
        fps: Number(parsed.fps || '0'),
        speed: parsed.speed || '0x',
        frame: Number(parsed.frame || '0'),
      }
    } catch {
      // file pas encore ecrit ou disparu
    }
  }, 1000)

  // Capture stderr en arriere-plan (pour rapport erreur)
  const stderrChunks: string[] = []
  ;(async () => {
    const reader = proc.stderr.getReader()
    const decoder = new TextDecoder()
    while (true) {
      const { done, value } = await reader.read()
      if (done) break
      stderrChunks.push(decoder.decode(value))
    }
  })()

  // Attendre la fin du proc
  ;(async () => {
    const exitCode = await proc.exited
    clearInterval(progressInterval)
    job.finishedAt = Date.now()

    if (exitCode === 0) {
      // Verifier que le fichier output existe
      try {
        const s = await stat(outPath)
        job.output = { path: outPath, sizeBytes: s.size, ready: true }
        job.progress.percent = 100
        job.status = 'done'
        console.log(`[job ${job.id}] done (${s.size} bytes)`)
      } catch {
        job.status = 'failed'
        job.error = 'output file missing after ffmpeg exit 0'
      }
    } else {
      const stderr = stderrChunks.join('')
      // CUDA OOM: la memoire unifiee etait saturee au moment de cuCtxCreate, le
      // job lui-meme n'a rien d'invalide. Il echoue en < 1 s, sans toucher au
      // fichier source -> on le remet en queue, ou il attendra que la memoire
      // revienne (cf. processQueueAsync). Sans ca, un CUDA OOM transitoire perd
      // definitivement un upload de plusieurs GB.
      const isCudaOom = /CUDA_ERROR_OUT_OF_MEMORY|out of memory/i.test(stderr)
      const retries = job.cudaRetries ?? 0
      if (isCudaOom && retries < MAX_CUDA_RETRIES && existsSync(job.inputPath)) {
        job.cudaRetries = retries + 1
        job.status = 'queued'
        job.progress = { percent: 0, outTimeSeconds: 0, fps: 0, speed: '0x', frame: 0 }
        // Backoff croissant, plafonne a 5 min: un CUDA OOM echoue en moins d'une
        // seconde, donc sans attente les 10 relances seraient brulees en 10 s
        // alors que la memoire met des heures a revenir.
        const backoffMs = Math.min(30_000 * job.cudaRetries, 300_000)
        job.nextAttemptAt = Date.now() + backoffMs
        job.queueReason =
          `CUDA OOM, relance ${job.cudaRetries}/${MAX_CUDA_RETRIES} dans ${Math.round(backoffMs / 1000)}s`
        job.startedAt = undefined
        job.finishedAt = undefined
        job.output = undefined
        console.warn(`[job ${job.id}] CUDA OOM -> remis en queue (${job.cudaRetries}/${MAX_CUDA_RETRIES})`)
      } else {
        job.status = 'failed'
        job.error = `ffmpeg exit code ${exitCode}\n${stderr.slice(-2000)}`
        if (isCudaOom) {
          job.error =
            `abandon apres ${retries} relances sur CUDA OOM (memoire unifiee saturee ` +
            `par les autres charges GPU)\n${job.error}`
        }
        console.error(`[job ${job.id}] failed:`, job.error.slice(0, 500))
      }
    }

    // Cleanup progress file
    await unlink(progressPath).catch(() => {})
    schedulePersist()

    // Lance le job suivant en queue
    processQueue()
  })()
}

/** Evite de repeter la meme ligne de log a chaque tick tant que rien ne change. */
let lastHoldLogged = false

/**
 * Cherche un job queued et le demarre si capacite dispo ET memoire suffisante.
 *
 * Le controle memoire est ici plutot que dans startFfmpeg pour que le job reste
 * simplement 'queued': un transcode qui ne peut pas demarrer maintenant n'est pas
 * un echec, c'est une attente. Le fichier source est deja sur le disque, il ne
 * coute rien de patienter — alors que marquer 'failed' oblige le client a
 * re-televerser plusieurs GB (12 GB perdus le 2026-08-13).
 */
function processQueue(): void {
  void processQueueAsync().catch((err) => console.error('[queue] error:', err))
}

async function processQueueAsync(): Promise<void> {
  if (countRunning() >= MAX_CONCURRENT_JOBS) return
  const now = Date.now()
  const queued = [...jobs.values()].filter(
    (j) => j.status === 'queued' && (j.nextAttemptAt ?? 0) <= now,
  )
  if (queued.length === 0) {
    lastHoldLogged = false
    return
  }

  const availGiB = await memAvailableGiB()
  if (availGiB < MEM_MIN_AVAILABLE_GIB) {
    // Un job qui patiente depuis trop longtemps passe outre le seuil: on prefere
    // un essai qui echoue en 1 s a une attente sans fin.
    const holdMs = MAX_QUEUE_HOLD_MIN * 60_000
    const forced = queued.filter((j) => now - (j.queuedSince ?? now) >= holdMs)
    if (forced.length === 0) {
      const reason =
        `en attente de memoire: ${availGiB.toFixed(1)} GiB disponibles, ` +
        `${MEM_MIN_AVAILABLE_GIB} GiB requis`
      for (const job of queued) {
        job.queuedSince ??= now
        job.queueReason = reason
      }
      if (!lastHoldLogged) {
        console.log(`[queue] ${queued.length} job(s) en attente — ${reason}`)
        lastHoldLogged = true
      }
      return
    }
    console.warn(
      `[queue] ${forced.length} job(s) en attente depuis > ${MAX_QUEUE_HOLD_MIN} min ` +
        `(${availGiB.toFixed(1)} GiB dispo) — tentative malgre le seuil`,
    )
    queued.length = 0
    queued.push(...forced)
  }
  if (lastHoldLogged) {
    console.log(`[queue] memoire revenue (${availGiB.toFixed(1)} GiB) — reprise des jobs`)
    lastHoldLogged = false
  }

  for (const job of queued) {
    job.queueReason = undefined
    job.queuedSince = undefined
    startFfmpeg(job).catch((err) => {
      job.status = 'failed'
      job.error = `failed to start ffmpeg: ${err}`
    })
    if (countRunning() >= MAX_CONCURRENT_JOBS) break
  }
}

/**
 * Cree un job depuis un fichier deja ecrit sur disque par le handler HTTP
 * (parse multipart en streaming -> staging file). Le fichier est rename
 * (atomique, meme volume /data) vers /data/incoming/<id>.<ext>.
 */
export async function createJob(opts: {
  stagedPath: string
  filename: string
  params: JobParams
}): Promise<Job> {
  const id = randomUUID()
  const ext = opts.filename.includes('.') ? opts.filename.split('.').pop() : 'bin'
  const inputPath = `${incomingDir}/${id}.${ext}`

  await rename(opts.stagedPath, inputPath)

  const sizeBytes = (await stat(inputPath)).size

  // Probe
  let probed: Partial<JobInput> = {}
  try {
    probed = await probeInput(inputPath)
  } catch (err) {
    await unlink(inputPath).catch(() => {})
    throw new Error(`input probe failed: ${err}`)
  }

  const job: Job = {
    id,
    status: 'queued',
    createdAt: Date.now(),
    input: {
      filename: opts.filename,
      sizeBytes,
      ...probed,
    },
    inputPath,
    params: opts.params,
    progress: { percent: 0, outTimeSeconds: 0, fps: 0, speed: '0x', frame: 0 },
  }
  jobs.set(id, job)
  schedulePersist()

  processQueue()

  return job
}

/**
 * Remet un job termine (failed ou done) dans la queue, sans re-televersement.
 *
 * Le fichier source reste sur le disque tant que le job existe: un transcode tue
 * par un CUDA OOM, ou par un redemarrage du container en pleine operation, n'a
 * aucune raison de couter au client un nouvel upload de plusieurs GB. Le
 * 2026-08-13, 34 GB deja transferes etaient irrecuperables faute de ce bouton.
 */
export function retryJob(id: string): { ok: boolean; reason?: string } {
  const job = jobs.get(id)
  if (!job) return { ok: false, reason: 'not_found' }
  if (job.status === 'running' || job.status === 'queued') {
    return { ok: false, reason: 'already_active' }
  }
  if (!existsSync(job.inputPath)) return { ok: false, reason: 'source_missing' }

  job.status = 'queued'
  job.error = undefined
  job.cudaRetries = 0
  job.nextAttemptAt = undefined
  job.queuedSince = undefined
  job.queueReason = 'relance demandee'
  job.progress = { percent: 0, outTimeSeconds: 0, fps: 0, speed: '0x', frame: 0 }
  job.output = undefined
  job.startedAt = undefined
  job.finishedAt = undefined
  console.log(`[job ${id}] relance manuelle depuis ${job.inputPath}`)
  schedulePersist()
  processQueue()
  return { ok: true }
}

/**
 * Cleanup d'un job: kill ffmpeg si running, delete input + output, retire de la Map.
 */
export async function deleteJob(id: string): Promise<boolean> {
  const job = jobs.get(id)
  if (!job) return false

  if (job.proc && job.status === 'running') {
    try {
      job.proc.kill('SIGKILL')
    } catch {}
  }
  await unlink(job.inputPath).catch(() => {})
  if (job.output?.path) await unlink(job.output.path).catch(() => {})
  await unlink(`${outputDir}/${id}.progress`).catch(() => {})
  jobs.delete(id)
  schedulePersist()
  return true
}

/**
 * Background: nettoie les jobs terminés depuis > JOB_TTL_MINUTES, puis les
 * fichiers orphelins (jobs perdus par un redemarrage precedent).
 * Tick toutes les 5 min.
 */
setInterval(async () => {
  const now = Date.now()
  const ttlMs = JOB_TTL_MINUTES * 60 * 1000
  for (const job of jobs.values()) {
    if (
      (job.status === 'done' || job.status === 'failed') &&
      job.finishedAt &&
      now - job.finishedAt > ttlMs
    ) {
      console.log(`[cleanup] removing old job ${job.id} (age: ${Math.round((now - job.finishedAt) / 60000)} min)`)
      await deleteJob(job.id).catch(() => {})
    }
  }
  await cleanupOrphanFiles('periodic').catch(() => {})
  schedulePersist()
}, 5 * 60 * 1000)

// Relance periodique de la queue: un job mis en attente faute de memoire doit
// repartir de lui-meme quand elle revient, sans attendre un evenement exterieur
// (la memoire se libere seule, cf. incident du 2026-08-13 debloque a 13:28).
setInterval(() => processQueue(), 60_000)

// Sequence de demarrage: restaurer AVANT de nettoyer. Dans l'autre sens, le
// nettoyage prendrait les fichiers des jobs restaures pour des orphelins.
void (async () => {
  await mkdir(stateDir, { recursive: true }).catch(() => {})
  await restoreJobs()
  await cleanupOrphanFiles('boot').catch((err) => console.error('[cleanup:boot] failed:', err))
})()

export function exportJobForApi(job: Job): Omit<Job, 'proc'> {
  const { proc, ...safe } = job
  return safe
}

export const config = {
  DATA_DIR,
  MAX_CONCURRENT_JOBS,
  JOB_TTL_MINUTES,
  MEM_MIN_AVAILABLE_GIB,
  MAX_CUDA_RETRIES,
}

/** Etat memoire de la machine, pour /health et le diagnostic client. */
export async function memoryStatus(): Promise<{
  availableGiB: number
  requiredGiB: number
  canStartTranscode: boolean
}> {
  const availableGiB = await memAvailableGiB()
  return {
    availableGiB: Math.round(availableGiB * 10) / 10,
    requiredGiB: MEM_MIN_AVAILABLE_GIB,
    canStartTranscode: availableGiB >= MEM_MIN_AVAILABLE_GIB,
  }
}
