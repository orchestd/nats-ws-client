import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest'
import type { MsgHdrs } from '@nats-io/nats-core'

// Minimal fake connection: records what request/publish were called with.
function makeConn() {
  let closeResolve!: () => void
  const closed = new Promise<void>(r => { closeResolve = r })
  const conn = {
    request: vi.fn(async () => ({ json: () => ({ success: true }) })),
    publish: vi.fn(),
    subscribe: vi.fn(),
    closed: () => closed,
    close: vi.fn(async () => { closeResolve() }),
    drain: vi.fn(async () => { closeResolve() }),
    isClosed: () => false,
    isDraining: () => false,
    status: () => ({ async *[Symbol.asyncIterator]() { await closed } }),
  }
  return conn
}

const h = vi.hoisted(() => ({ conns: [] as ReturnType<typeof makeConn>[] }))

vi.mock('@nats-io/nats-core', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@nats-io/nats-core')>()
  return {
    ...actual,
    wsconnect: vi.fn(async () => {
      const c = makeConn()
      h.conns.push(c)
      return c
    }),
  }
})

const hdrsOf = (call: unknown[], optIndex = 2): MsgHdrs | undefined =>
  (call[optIndex] as { headers?: MsgHdrs } | undefined)?.headers

let mod: typeof import('./index')

beforeEach(async () => {
  vi.resetModules()
  h.conns.length = 0
  mod = await import('./index')
})

afterEach(async () => {
  await mod.messagingService.disconnect()
})

const msg = { action: 'ping', data: {} }

describe('headers', () => {
  it('sends no headers when none are configured', async () => {
    await mod.messagingService.connect({ servers: 'ws://x' })
    await mod.request('a', msg)
    await mod.publish('b', msg)
    const conn = h.conns[0]
    expect(hdrsOf(conn.request.mock.calls[0])).toBeUndefined()
    expect(conn.publish.mock.calls[0][2]).toBeUndefined()
  })

  it('sends config headers on request and publish (Handshake as JSON)', async () => {
    const hs = { sessionId: 's1', clientVersion: '1.2.3' }
    await mod.connectMessagingService({
      authType: 'userpass',
      servers: ['ws://x'],
      credentials: { username: 'u', password: 'p' },
      headers: { Handshake: JSON.stringify(hs) },
    })
    await mod.request('a', msg)
    await mod.publish('b', msg)
    const conn = h.conns[0]
    expect(JSON.parse(hdrsOf(conn.request.mock.calls[0])!.get('Handshake'))).toEqual(hs)
    expect(JSON.parse(hdrsOf(conn.publish.mock.calls[0])!.get('Handshake'))).toEqual(hs)
  })

  it('merges per-call headers over defaults, and undefined drops a default', async () => {
    await mod.messagingService.connect({ servers: 'ws://x', headers: { Handshake: 'd', A: '1' } })
    await mod.request('a', msg, { headers: { Handshake: 'override', B: ['x', 'y'] } })
    await mod.publish('b', msg, { headers: { A: undefined } })
    const conn = h.conns[0]
    const rh = hdrsOf(conn.request.mock.calls[0])!
    expect(rh.get('Handshake')).toBe('override')
    expect(rh.get('A')).toBe('1')
    expect(rh.values('B')).toEqual(['x', 'y'])
    const ph = hdrsOf(conn.publish.mock.calls[0])!
    expect(ph.has('A')).toBe(false)
    expect(ph.get('Handshake')).toBe('d')
  })

  it('calls a header function at send time, after waiting for the connection', async () => {
    let token = 'before'
    const fn = vi.fn(() => ({ Handshake: token }))
    const p = mod.request('a', msg) // queued before connect
    mod.setHeaders(fn)
    token = 'after'
    await mod.messagingService.connect({ servers: 'ws://x' })
    await p
    expect(hdrsOf(h.conns[0].request.mock.calls[0])!.get('Handshake')).toBe('after')
    expect(fn).toHaveBeenCalledTimes(1)
  })

  it('setHeaders survives reconnect() and replaces config headers', async () => {
    await mod.messagingService.connect({ servers: 'ws://x', headers: { Handshake: 'old' } })
    mod.setHeaders({ Handshake: 'new' })
    await mod.messagingService.reconnect()
    await mod.request('a', msg)
    expect(h.conns).toHaveLength(2)
    expect(hdrsOf(h.conns[1].request.mock.calls[0])!.get('Handshake')).toBe('new')
  })

  it('setHeaders(undefined) clears defaults', async () => {
    await mod.messagingService.connect({ servers: 'ws://x', headers: { Handshake: 'old' } })
    mod.setHeaders(undefined)
    await mod.request('a', msg)
    expect(hdrsOf(h.conns[0].request.mock.calls[0])).toBeUndefined()
  })

  it('rejects the call if the header function throws', async () => {
    await mod.messagingService.connect({ servers: 'ws://x', headers: () => { throw new Error('no session') } })
    await expect(mod.request('a', msg)).rejects.toThrow('no session')
    await expect(mod.publish('b', msg)).rejects.toThrow('no session')
    expect(h.conns[0].request).not.toHaveBeenCalled()
  })

  it('rejects invalid header names from nats-core', async () => {
    await mod.messagingService.connect({ servers: 'ws://x' })
    await expect(mod.request('a', msg, { headers: { 'bad name': 'v' } })).rejects.toThrow()
  })
})