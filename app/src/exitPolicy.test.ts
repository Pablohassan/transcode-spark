import { describe, expect, test } from 'bun:test'
import { decideExit, GUARD_BUSY_REASON } from './exitPolicy'

const base = { stderr: '', cudaRetries: 0, maxCudaRetries: 10, inputExists: true }

describe('decideExit', () => {
  test('exit 0 -> done', () => {
    expect(decideExit({ ...base, exitCode: 0 })).toEqual({ kind: 'done' })
  })

  test('exit 75 du garde (GPU occupe), source presente -> retour en file 60 s sans consommer de relance CUDA', () => {
    expect(decideExit({ ...base, exitCode: 75 })).toEqual({
      kind: 'requeue',
      delayMs: 60_000,
      reason: GUARD_BUSY_REASON,
      consumesCudaRetry: false,
    })
    expect(GUARD_BUSY_REASON).toBe('GPU occupé par un autre encodage')
  })

  test('exit 75 avec toutes les relances CUDA deja consommees -> toujours en file', () => {
    const d = decideExit({ ...base, exitCode: 75, cudaRetries: 10 })
    expect(d.kind).toBe('requeue')
  })

  test('exit 75, source absente -> failed (rien a relancer)', () => {
    const d = decideExit({ ...base, exitCode: 75, inputExists: false })
    expect(d.kind).toBe('failed')
  })

  test('CUDA OOM, relances 2/10 -> en file 90 s, une relance consommee', () => {
    expect(
      decideExit({ ...base, exitCode: 1, stderr: 'cuCtxCreate: CUDA_ERROR_OUT_OF_MEMORY', cudaRetries: 2 }),
    ).toEqual({
      kind: 'requeue',
      delayMs: 90_000,
      reason: 'CUDA OOM, relance 3/10 dans 90s',
      consumesCudaRetry: true,
    })
  })

  test('CUDA OOM, relances 10/10 -> abandon', () => {
    const d = decideExit({ ...base, exitCode: 1, stderr: 'out of memory', cudaRetries: 10 })
    expect(d.kind).toBe('failed')
    if (d.kind === 'failed') expect(d.error.startsWith('abandon apres 10 relances sur CUDA OOM')).toBe(true)
  })

  test('vrai echec ffmpeg (exit 1) -> failed avec le code et le stderr', () => {
    const d = decideExit({ ...base, exitCode: 1, stderr: 'boom' })
    expect(d.kind).toBe('failed')
    if (d.kind === 'failed') {
      expect(d.error).toContain('ffmpeg exit code 1')
      expect(d.error).toContain('boom')
    }
  })
})
