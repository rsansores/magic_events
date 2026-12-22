import { describe, expect, it } from 'vitest'
import status from './contract/fixtures/status.js'
import redacted from './contract/fixtures/redacted.js'
import {
  bannerOf,
  describeLastPublished,
  describeReason,
  describeParked,
  describeSince,
  describeUntil,
  mismatchOf,
  type DescribeReason,
  type Speech,
} from './describe.js'
import { healthOf, type Health, type Reason } from './derive.js'
import { translator, type Translate } from './i18n.js'
import { parseTimestamp } from './time.js'

const now = parseTimestamp(status.at)!
const speech = { t: translator('en'), locale: 'en', now }
const MINUTE = 60_000

describe('the sentences', () => {
  it('say in one line that all is well', () => {
    expect(bannerOf({ mood: 'ok', reasons: [] }, speech)).toEqual({
      mood: 'ok',
      title: 'Events are flowing',
      lines: ['Every event that committed is published, and nothing waits.'],
    })
  })

  it('say each reason the events are not well', () => {
    const later = { ...speech, now: now + 2 * MINUTE }
    const banner = bannerOf(healthOf(status, { now: later.now }), later)
    expect(banner.title).toBe('Events are not leaving')
    expect(banner.lines).toEqual([
      'No process runs the relay: committed events wait in the outbox until one does.',
      '1 event was refused by the broker, and is set aside until it is sent again.',
      '1 event waits to be published; it was emitted 2 min. ago.',
    ])
  })

  it('say when the relay tries the broker again, only while it is to come', () => {
    const failing = {
      kind: 'broker_failing',
      failures: 2,
      error: 'timed out',
      retryAt: now + 30_000,
    } as const
    expect(describeReason(failing, speech)).toEqual([
      'The broker failed the last 2 passes: timed out',
      'Next attempt: in 30 sec.',
    ])
    expect(describeReason({ ...failing, failures: 1, retryAt: now - 1 }, speech)).toEqual([
      'The broker failed the last pass: timed out',
    ])
    expect(describeReason({ kind: 'consumer_behind', name: 'billing', n: 1200 }, speech)).toEqual([
      'billing is 1,200 messages behind.',
    ])
    expect(describeReason({ kind: 'stream_undeclared', key: 'live', n: 1 }, speech)).toEqual([
      'The leading relay does not publish the stream “live”: 1 event waits for it.',
    ])
  })

  it('say when the last event left, or that none has', () => {
    expect(describeLastPublished(now - 3 * MINUTE, speech)).toBe('Last published 3 min. ago.')
    expect(describeLastPublished(null, speech)).toBe('Nothing published yet.')
    expect(describeSince(null, speech, 'Never')).toBe('Never')
  })

  it('say that the broker failed, and not why, over an answer redacted for its viewer', () => {
    expect(
      describeReason({ kind: 'broker_failing', failures: 3, error: '', retryAt: now + 30_000 }, speech),
    ).toEqual(['The broker failed the last 3 passes.', 'Next attempt: in 30 sec.'])
    expect(describeReason({ kind: 'broker_failing', failures: 1, error: '', retryAt: null }, speech)).toEqual(
      ['The broker failed the last pass.'],
    )
    expect(describeReason({ kind: 'broker_unreachable', error: '' }, speech)).toEqual([
      'The stream could not be read.',
    ])
    const parked = redacted.outbox.first_parked[0]!
    expect(parked.last_error).toBeNull()
    expect(describeParked(parked, speech)).toBe('Refused 3 times.')
    expect(describeParked(status.outbox.first_parked[0]!, speech)).toMatch(/^Refused 3 times: ./)
    const later = { ...speech, now: now + 2 * MINUTE }
    // What `redacted` makes of a broker that fails and a stream it cannot read.
    const failing = { ...redacted, relay: { ...redacted.relay, failures: 2 }, broker_error: '' }
    const lines = bannerOf(healthOf(failing, { now: later.now }), later).lines
    expect(lines).toEqual(
      expect.arrayContaining(['The broker failed the last 2 passes.', 'The stream could not be read.']),
    )
    for (const line of lines) expect(line).not.toMatch(/:\s*$/)
  })

  it('say how long until a time, the host’s way or the locale’s', () => {
    expect(describeUntil(now + 30_000, speech)).toBe('in 30 sec.')
    expect(describeUntil(now + 30_000, { ...speech, until: () => 'pronto' })).toBe('pronto')
  })

  it('refuse an answer of another contract, saying both versions', () => {
    expect(mismatchOf(status, speech.t)).toBeNull()
    expect(mismatchOf({ contract: 9 }, speech.t)).toMatch(/version 2, and the server answered version 9/)
  })
})

// A host that says everything its own way: its own message tree (here
// Spanish, its plurals two forms split by `|`, as vue-i18n writes them), its
// own number formatting, and its own relative times — whole units floored,
// where the built-in ones round.
describe('the sentences, in a host’s own words', () => {
  const tree: Record<string, string> = {
    'mood.ok': 'Los eventos se están publicando',
    'mood.ok.detail': 'Cada cambio sale hacia los sistemas que lo esperan en cuanto se guarda.',
    'mood.down': 'Los eventos no se están publicando',
    'reason.not_running':
      'Ningún servidor está publicando los eventos; esperan en la bandeja y salen en cuanto uno vuelva.',
    // Its answers are redacted: the broker's failures come without their
    // words, and are said in sentences of their own.
    'reason.broker_failing.unworded':
      'El broker de mensajería falló {n} vez seguida. | El broker de mensajería falló {n} veces seguidas.',
    'reason.broker_failing_retry':
      'El broker de mensajería falló {n} vez seguida; se reintenta {until}. | El broker de mensajería falló {n} veces seguidas; se reintenta {until}.',
    'reason.broker_unreachable.unworded': 'No se pudo consultar el broker de mensajería.',
    'reason.parked':
      'El broker de mensajería rechazó {n} evento; espera en la bandeja a que se reenvíe. | El broker de mensajería rechazó {n} eventos; esperan en la bandeja a que se reenvíen.',
    'reason.backlog':
      '{n} evento espera en la bandeja desde {since}. | {n} eventos esperan en la bandeja desde {since}.',
    'reason.consumer_behind': '{name} lleva {n} evento sin leer. | {name} lleva {n} eventos sin leer.',
    'reason.stream_undeclared':
      'Ningún servidor publica el stream {key}; {n} evento espera en la bandeja. | Ningún servidor publica el stream {key}; {n} eventos esperan en la bandeja.',
    'contract.mismatch':
      'Esta pantalla lee las respuestas de eventos de la versión {ours} y el servidor respondió con la versión {theirs}.',
  }
  const number = new Intl.NumberFormat('es-MX')
  /** The host's translator as it bridges the dashboard's keys to its own:
   * each number written its way, the plural picked by `n`. */
  const t: Translate = (key, params = {}) => {
    const forms = (tree[key] ?? key).split(' | ')
    const n = params.n
    const form = forms.length === 2 && typeof n === 'number' ? forms[n === 1 ? 0 : 1]! : forms[0]!
    return form.replace(/\{(\w+)\}/g, (_, name: string) => {
      const value = params[name]
      return typeof value === 'number' ? number.format(value) : String(value)
    })
  }
  const floored = (ms: number) => `${Math.trunc(ms / MINUTE)} min`
  const host: Speech = {
    t,
    locale: 'es-MX',
    now,
    since: (at, now) => `hace ${floored(now - Math.min(at, now))}`,
    until: (at, now) => `en ${floored(Math.max(at, now) - now)}`,
  }
  /** The host's one sentence for a failing broker, the retry in it whenever
   * one is set; every other reason the dashboard's. */
  const describe: DescribeReason = (r, speech) =>
    r.kind === 'broker_failing' && r.retryAt != null
      ? [
          speech.t('reason.broker_failing_retry', {
            n: r.failures,
            until: describeUntil(r.retryAt, speech),
          }),
        ]
      : describeReason(r, speech)

  it('say every reason as the host does, its times and numbers its own', () => {
    const lines = (r: Reason) => describeReason(r, host)
    expect(lines({ kind: 'not_running' })).toEqual([tree['reason.not_running']])
    expect(lines({ kind: 'broker_failing', failures: 1, error: '', retryAt: null })).toEqual([
      'El broker de mensajería falló 1 vez seguida.',
    ])
    expect(lines({ kind: 'broker_unreachable', error: '' })).toEqual([
      'No se pudo consultar el broker de mensajería.',
    ])
    expect(lines({ kind: 'parked', n: 1200 })).toEqual([
      'El broker de mensajería rechazó 1,200 eventos; esperan en la bandeja a que se reenvíen.',
    ])
    expect(lines({ kind: 'backlog', n: 1, since: now - 119_000, mood: 'lagging' })).toEqual([
      '1 evento espera en la bandeja desde hace 1 min.',
    ])
    expect(lines({ kind: 'consumer_behind', name: 'billing', n: 2 })).toEqual([
      'billing lleva 2 eventos sin leer.',
    ])
    expect(lines({ kind: 'stream_undeclared', key: 'live', n: 1 })).toEqual([
      'Ningún servidor publica el stream live; 1 evento espera en la bandeja.',
    ])
    expect(mismatchOf({ contract: 9 }, t)).toBe(
      'Esta pantalla lee las respuestas de eventos de la versión 2 y el servidor respondió con la versión 9.',
    )
  })

  it('make the banner with the host’s own words for a reason, and the dashboard’s for the rest', () => {
    const health: Health = {
      mood: 'down',
      reasons: [
        { kind: 'broker_failing', failures: 3, error: '', retryAt: now + 150_000 },
        { kind: 'broker_failing', failures: 2, error: '', retryAt: now - 1 },
        { kind: 'not_running' },
      ],
    }
    expect(bannerOf(health, host, describe)).toEqual({
      mood: 'down',
      title: 'Los eventos no se están publicando',
      lines: [
        'El broker de mensajería falló 3 veces seguidas; se reintenta en 2 min.',
        'El broker de mensajería falló 2 veces seguidas; se reintenta en 0 min.',
        tree['reason.not_running'],
      ],
    })
    expect(bannerOf({ mood: 'ok', reasons: [] }, host, describe).lines).toEqual([tree['mood.ok.detail']])
  })

  it('format times the built-in way when the host gives no way of its own', () => {
    expect(describeLastPublished(now - 3 * MINUTE, { ...speech, since: undefined })).toBe(
      'Last published 3 min. ago.',
    )
    expect(describeLastPublished(now - 3 * MINUTE - 50_000, { ...speech, since: host.since })).toBe(
      'Last published hace 3 min.',
    )
    expect(describeSince(now - 90_000, { ...speech, since: host.since }, 'Never')).toBe('hace 1 min')
  })
})
