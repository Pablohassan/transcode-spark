/**
 * Que faire d'un job quand son ffmpeg se termine.
 *
 * Fonction pure, sortie de jobs.ts le 2026-12-04 pour etre testee (bun test) :
 * jobs.ts cree des dossiers et des minuteurs des son import.
 *
 * Code 75 = refus de nvenc-guard (plafond NVENC global a un encodage, verrou
 * noyau partage avec le pipe SSH) : le GPU est pris, le job n'a rien d'invalide
 * et son fichier source est intact. Il revient en file, sans consommer les
 * relances CUDA : il peut attendre des heures derriere un long pipe SSH.
 */
export const GUARD_BUSY_EXIT = 75
export const GUARD_BUSY_DELAY_MS = 60_000
export const GUARD_BUSY_REASON = 'GPU occupé par un autre encodage'

export type ExitDecision =
  | { kind: 'done' }
  | { kind: 'requeue'; delayMs: number; reason: string; consumesCudaRetry: boolean }
  | { kind: 'failed'; error: string }

export function decideExit(o: {
  exitCode: number
  stderr: string
  cudaRetries: number
  maxCudaRetries: number
  inputExists: boolean
}): ExitDecision {
  if (o.exitCode === 0) return { kind: 'done' }

  if (o.exitCode === GUARD_BUSY_EXIT && o.inputExists) {
    return { kind: 'requeue', delayMs: GUARD_BUSY_DELAY_MS, reason: GUARD_BUSY_REASON, consumesCudaRetry: false }
  }

  // CUDA OOM: la memoire unifiee etait saturee au moment de cuCtxCreate, le job
  // lui-meme n'a rien d'invalide. Il echoue en < 1 s, sans toucher au fichier
  // source -> on le remet en queue. Backoff croissant, plafonne a 5 min.
  const isCudaOom = /CUDA_ERROR_OUT_OF_MEMORY|out of memory/i.test(o.stderr)
  if (isCudaOom && o.cudaRetries < o.maxCudaRetries && o.inputExists) {
    const n = o.cudaRetries + 1
    const delayMs = Math.min(30_000 * n, 300_000)
    return {
      kind: 'requeue',
      delayMs,
      reason: `CUDA OOM, relance ${n}/${o.maxCudaRetries} dans ${Math.round(delayMs / 1000)}s`,
      consumesCudaRetry: true,
    }
  }

  let error = `ffmpeg exit code ${o.exitCode}\n${o.stderr.slice(-2000)}`
  if (isCudaOom) {
    error =
      `abandon apres ${o.cudaRetries} relances sur CUDA OOM (memoire unifiee saturee ` +
      `par les autres charges GPU)\n${error}`
  }
  return { kind: 'failed', error }
}
