import {
  wsconnect,
  NatsConnection,
  ConnectionOptions,
  Subscription,
  Stats, ServerInfo,
  Msg, Authenticator, jwtAuthenticator, DisconnectStatus, ReconnectStatus, ReconnectingStatus, ServerErrorStatus,
  ClientPingStatus, StaleConnectionStatus, SlowConsumerStatus, CloseStatus, MsgCallback,
  MsgHdrs, headers as createHeaders
} from '@nats-io/nats-core';

/**
 * Header name → value. A string array sends the header several times.
 * `undefined` skips the header (use it in a per-call override to drop a default).
 */
export type HeaderValues = Record<string, string | string[] | undefined>;

/**
 * Headers sent with every `request` and `publish`. Pass a function to compute them
 * at send time (e.g. a handshake that changes after login); it is called once per message.
 */
export type HeadersInput = HeaderValues | (() => HeaderValues | undefined);

export interface MessagingConfig {
  servers: string | string[];
  user?: string;
  pass?: string;
  authenticator?: Authenticator;
  timeoutMs?: number;
  maxReconnectAttempts?: number;
  reconnectTimeWaitMs?: number;
  pingIntervalMs?: number;
  headers?: HeadersInput;
}

export interface BaseConnectionConfig {
  authType: string;
  servers: string[];
  credentials: unknown;
  headers?: HeadersInput;
}

export interface UserPassConnectionConfig extends BaseConnectionConfig {
  authType: 'userpass';
  credentials: { username: string; password: string }
}

export interface JwtConnectionConfig extends BaseConnectionConfig {
  authType: 'jwt';
  credentials: { jwt: string }
}

export type ConnectionConfig = UserPassConnectionConfig | JwtConnectionConfig;

export interface Options extends ConnectionOptions {
  onDisconnect?: (e: DisconnectStatus) => void;
  onReconnect?: (e: ReconnectStatus) => void;
  onReconnecting?: (e: ReconnectingStatus) => void;
  onServerError?: (e: ServerErrorStatus) => void;
  onPing?: (e: ClientPingStatus) => void;
  onStaleConnection?: (e: StaleConnectionStatus) => void;
  onSlowConsumer?: (e: SlowConsumerStatus) => void;
  onClose?: (e: CloseStatus) => void;
}

export interface RequestOptions {
  timeout?: number;
  /** Merged over the default headers; per-call values win per key. */
  headers?: HeaderValues;
}

export interface PublishOptions {
  /** Merged over the default headers; per-call values win per key. */
  headers?: HeaderValues;
}

export interface StandardResponse<T = unknown> {
  success?: boolean;
  status?: 'success' | 'error' | 'invalid'; // sometimes we use success bool and sometimes status
  data?: T;
  message?: string; // some services use message instead of error
  error?: string;
  [key: string]: unknown;
}

export interface Message<T = unknown> {
  action: string;
  data: T
}

export type ConnectionState =
  | 'disconnected' | 'connecting' | 'connected' | 'reconnecting' | 'draining' | 'closed';

export interface ConnectionStatus {
  state: ConnectionState;
  server: string | null;        // current server URL
  stats: Stats | null;          // inBytes / outBytes / inMsgs / outMsgs
  info: ServerInfo | null;      // server_id, version, max_payload, …
}

export type ActionHandler<T = unknown> = (channel: string, data: T) => void;

/**
 * Where the library's log messages go. Console-style signatures, so `console`
 * itself fits: `setLogger(console)`. Every level is optional; a missing level
 * is skipped. Messages have no prefix: add one in your logger if you want it.
 *
 *   error  something failed (a handler threw, a drain failed, ...)
 *   warn   something unexpected the library handled (drain timed out, health
 *          check failed and a reconnect was forced)
 *   info   connection lifecycle (connected, socket lost, reconnected, closed, ...)
 *   debug  every status event, subscribe/unsubscribe per channel
 */
export interface Logger {
  error?: (message: string, ...args: unknown[]) => void;
  warn?: (message: string, ...args: unknown[]) => void;
  info?: (message: string, ...args: unknown[]) => void;
  debug?: (message: string, ...args: unknown[]) => void;
}

/** Used until setLogger() is called: errors only, to console.error, as before loggers existed. */
const defaultLogger: Logger = {
  error: (message, ...args) => console.error('[NATS]', message, ...args),
}

const DEFAULT_TIMEOUT = 10000;

/** How long disconnect() lets a drain run before closing the connection anyway. */
const DRAIN_TIMEOUT_MS = 3000;

/**
 * One shared NATS connection over WebSockets, plus the subscriptions the app wants.
 *
 * HOW IT FITS TOGETHER
 *
 * Connection
 *   `ready` is a promise of a usable connection. request/publish/subscribe wait
 *   on it, so the app can call them before connect() finishes or while nats.js is
 *   reconnecting. When the connection goes away, reset() swaps in a new pending
 *   `ready` (never one that callers are still waiting on).
 *
 * Subscriptions
 *   nats.js remembers subscriptions only inside one live connection object, and
 *   gives no public way to look them up. A new connection (after a close,
 *   reconnect() or reconnectIfNeeded()) starts with none. So we keep our own
 *   records, per channel:
 *
 *   handlers       channel → message callback.
 *                  "The app wants this channel." Outlives any single connection
 *                  and is used to subscribe again on the next one.
 *                  Removed only by unsubscribe() and disconnect().
 *
 *   subscriptions  channel → promise of the NATS Subscription.
 *                  "This channel is subscribed on the current connection, or will
 *                  be as soon as one is ready." Gives one subscription per channel,
 *                  and holds the Subscription that unsubscribe() drains.
 *                  Cleared whenever the connection dies; handlers then
 *                  re-registers the channels.
 *
 *   A subscription promise can wait a long time for `ready`. While it waits, its
 *   channel can be unsubscribed, or re-registered with a new promise. So when the
 *   connection finally arrives, each promise first checks that it is still the
 *   channel's current one before calling NATS (see subscribeInner).
 */
class MessagingService {
  // ── Connection ──────────────────────────────────────────────────────────

  /** The current connection, or null when there is none. */
  private conn: NatsConnection | null = null;

  /** The wsconnect() in progress, so concurrent connect() calls share one socket. */
  private connecting: Promise<NatsConnection | null> | null = null;

  /**
   * Increased by every connect() and disconnect(). When a wsconnect() finishes,
   * a changed id means disconnect() ran in the meantime: that connection is
   * unwanted, so it is closed and dropped.
   */
  private connectId = 0

  /** Resolves with the connection once it is usable. Everything that needs the connection waits on this. */
  private ready!: Promise<NatsConnection>;
  /** Resolves `ready`. */
  private resolveReady!: (conn: NatsConnection) => void;
  /** Whether `ready` has resolved (a promise's state can't be read directly). False while connecting or while nats.js reconnects. */
  private readyResolved = false

  /** The reconnectIfNeeded() run in progress, so concurrent calls share it. */
  private recovering: Promise<void> | null = null

  /** The last connect() arguments, reused by reconnect() and reconnectIfNeeded(). Also holds the default headers and timeout. */
  private connectionOptions: Options = {} as Options
  private config: MessagingConfig = {} as MessagingConfig

  /** Where log messages go. See setLogger(). */
  private logger: Logger = defaultLogger

  // ── Subscriptions (see the class comment) ───────────────────────────────

  /** channel → NATS Subscription (live, or waiting for a connection). One per channel. */
  private subscriptions: Map<string, Promise<Subscription>> = new Map();

  /** channel → message callback. The channels the app wants; used to subscribe again on a new connection. */
  private handlers = new Map<string, MsgCallback<Msg>>()

  /**
   * Subscription promises that unsubscribe() removed while they were still
   * waiting for a connection. Lets subscribeInner tell "removed" apart from
   * "replaced by a newer promise for the same channel". A WeakSet, so entries
   * are freed together with their promises.
   */
  private cancelled = new WeakSet<Promise<Subscription>>()

  constructor() {
    this.reset()
  }

  /**
   * Makes `ready` a pending promise again, after the connection went away.
   * If `ready` is already pending, it is kept as is: callers may be waiting on
   * it, and replacing it would leave them waiting forever.
   */
  private reset() {
    const isPending = this.ready !== undefined && !this.readyResolved

    if (isPending) return

    // First call (from the constructor), or the old promise already handed
    // out a connection that's now gone. Create a new pending promise.
    this.readyResolved = false
    this.ready = new Promise(resolve => {
      // Wrap `resolve` so we record that it happened.
      this.resolveReady = (conn) => {
        this.readyResolved = true
        resolve(conn)
      }
    })
  }

  async connect(config: MessagingConfig, connectionOptions?: Options): Promise<NatsConnection | null> {
    // Already connected, or connecting: share that instead of opening another socket.
    if (this.conn) return Promise.resolve(this.conn)
    if (this.connecting) return this.connecting

    const {
      servers,
      user,
      pass,
      authenticator,
      maxReconnectAttempts = -1,
      reconnectTimeWaitMs = 2000,
      pingIntervalMs = 2000,
    } = config;

    // Keep headers set by setHeaders() before connect() if this config has none.
    this.config = { ...config, headers: config.headers !== undefined ? config.headers : this.config.headers }
    this.connectionOptions = connectionOptions ?? {} as Options

    const options: ConnectionOptions = {
      servers,
      user,
      pass,
      authenticator,
      maxReconnectAttempts,
      reconnectTimeWait: reconnectTimeWaitMs,
      pingInterval: pingIntervalMs,
      ...connectionOptions
    };

    const id = ++this.connectId
    const attempt = wsconnect(options)
      .then(conn => {
        // disconnect() ran while we were connecting: nobody wants this connection.
        if (id !== this.connectId) {
          conn.close()
          return null
        }
        this.conn = conn
        this.log('info', () => `Connected to ${conn.getServer()}`)
        this.monitorStatus(conn, this.connectionOptions)
        conn.closed().then(() => this.onClosed(conn))
        // Releases everything waiting on `ready`: queued requests/publishes
        // and pending subscriptions.
        this.resolveReady(conn)
        return conn
      })
    this.connecting = attempt

    const attemptEnded = () => {
      if (this.connecting === attempt) this.connecting = null
    }

    // the new promise always resolves
    attempt.then(attemptEnded, attemptEnded)
    return attempt
  }

  private get defaultTimeout(): number {
    return this.config.timeoutMs ?? DEFAULT_TIMEOUT
  }

  /** Waits for a usable connection, up to `timeout` ms. */
  private async getConn(timeout: number): Promise<NatsConnection> {
    let t
    const timer = new Promise<never>((_, reject) => {
      t = setTimeout(() => reject(new Error('[NATS] not connected')), timeout)
    })
    try { return await Promise.race([this.ready, timer]) }
    finally { clearTimeout(t) }
  }

  async request<TResponse extends StandardResponse = StandardResponse>(
    channel: string,
    msg: Message,
    opt?: RequestOptions
  ): Promise<TResponse> {
    const timeout = opt?.timeout ?? this.defaultTimeout;
    const conn = await this.getConn(timeout)
    const headers = this.buildHeaders(opt?.headers)
    const res = await conn.request(channel, JSON.stringify(msg), headers ? { timeout, headers } : { timeout });
    return res.json<TResponse>();
  }

  async publish(channel: string, msg: Message, opt?: PublishOptions): Promise<void> {
    const conn = await this.getConn(this.defaultTimeout)
    const headers = this.buildHeaders(opt?.headers)
    const data = JSON.stringify(msg)
    if (headers) conn.publish(channel, data, { headers })
    else conn.publish(channel, data)
  }

  /**
   * Replaces the default headers sent with every `request` and `publish`.
   * Takes effect for messages sent after the call, including ones already
   * waiting for the connection. Pass `undefined` to clear them.
   */
  setHeaders(headers: HeadersInput | undefined): void {
    this.config = { ...this.config, headers }
  }

  /**
   * Sets where log messages go. Can be called at any time, before or after
   * connect(). Pass `undefined` to go back to the default (errors only, to
   * console.error), or `{}` to log nothing.
   */
  setLogger(logger: Logger | undefined): void {
    this.logger = logger ?? defaultLogger
  }

  // All logging goes through here, and a log line must never break the
  // library: errors from the logger are swallowed (it is called from the
  // status loop and from message callbacks). A message that has to read
  // something to be built can be passed as a function; it is built in here,
  // so a failure while building it is swallowed too.
  private log(level: keyof Logger, message: string | (() => string), ...args: unknown[]): void {
    try {
      const write = this.logger[level]
      if (!write) return
      write.call(this.logger, typeof message === 'function' ? message() : message, ...args)
    } catch {
      // ignore: logging is best effort
    }
  }

  // Built at send time (after the connection is ready), so a function input
  // and setHeaders() always see the latest values.
  private buildHeaders(perCall?: HeaderValues): MsgHdrs | undefined {
    const input = this.config.headers
    const defaults = typeof input === 'function' ? input() : input
    const merged: HeaderValues = { ...defaults, ...perCall }

    const pairs = Object.entries(merged).flatMap(([key, value]) =>
      value === undefined ? [] : (Array.isArray(value) ? value : [value]).map(v => [key, v] as const)
    )
    if (pairs.length === 0) return undefined

    const hdrs = createHeaders()
    for (const [key, v] of pairs) hdrs.append(key, v)
    return hdrs
  }

  /**
   * Public subscribe: wraps the app's handler so it gets decoded messages and
   * can't break the subscription.
   *
   * Resolves once the NATS subscription is live, so `await subscribe(...)` (or
   * `.then`) before a request/publish whose reply should arrive on it. While
   * there is no connection it keeps waiting, with no timeout: don't await it to
   * drive the UI; use the connection status callbacks for that.
   */
  subscribe(
    channel: string,
    msgHandler: (channel: string, data: Message) => void
  ): Promise<Subscription> {
    return this.subscribeInner(channel, (err: Error | null, msg: Msg) => {
      if (err) {
        this.log('error', `Subscription error on ${channel}`, err)
        return;
      }
      try {
        const data = msg.json<Message>();
        msgHandler(channel, data);
      } catch (e) {
        // no payload in the log: it may hold private data
        this.log('error', `Failed to decode or handle a message on ${channel}`, e)
      }
    })
  }

  /**
   * Makes sure `channel` is subscribed, now or as soon as a connection is
   * ready, and returns the promise of its NATS Subscription.
   *
   * One subscription per channel: if the channel already has one (live or
   * waiting), that one is returned and `callback` is ignored.
   *
   * Called by subscribe(), and by onClosed()/reconnect() to put the app's
   * channels back on a new connection.
   */
  private subscribeInner(channel: string, callback: MsgCallback<Msg>): Promise<Subscription> {
    // 1. Already subscribed, or waiting to be: reuse it.
    const existingSub = this.subscriptions.get(channel)
    if (existingSub) return Promise.resolve(existingSub)

    // 2. Remember the callback, so the channel can be subscribed again on a
    //    future connection.
    this.handlers.set(channel, callback)

    // 3. Wait for a connection, then subscribe.
    const subPromise: Promise<Subscription> = this.ready.then(conn => {
      // The wait can be long. Meanwhile this channel's entry in
      // `subscriptions` may have changed. Subscribing anyway would create a
      // NATS subscription that nothing tracks: a duplicate, or one nobody can
      // unsubscribe. So first check this promise is still the current one.
      const current = this.subscriptions.get(channel)

      if (current !== subPromise) {
        // Not current anymore. Two possible reasons:
        //
        //  Replaced: reconnect() or onClosed() registered a new promise for
        //    this channel. The channel is still wanted, so hand the caller
        //    that one: they still end up with a live subscription.
        //
        //  Removed: unsubscribe() or disconnect() dropped it. The caller's
        //    subscription is gone, so reject. If someone subscribed to the
        //    channel again afterwards, `current` exists and this looks like
        //    "replaced"; the `cancelled` mark set by unsubscribe() is what
        //    tells the two apart.
        const wasCancelled = this.cancelled.delete(subPromise)
        if (current && !wasCancelled) return current
        throw new Error(`[NATS] subscription to ${channel} was cancelled`)
      }

      // Still current: create the real NATS subscription.
      const sub = conn.subscribe(channel, { callback })
      this.log('debug', `Subscribed to ${channel}`)
      return sub
    })

    // 4. Register it as the channel's current subscription. The callback in
    //    step 3 always runs later (asynchronously), so this entry exists by
    //    the time it compares against it.
    this.subscriptions.set(channel, subPromise)

    // 5. If it fails while still current (conn.subscribe() threw: invalid
    //    subject, connection closed...), forget the channel. Otherwise every
    //    later subscribe() would get this same rejected promise back from
    //    step 1, and onClosed()/reconnect() would keep retrying it.
    //    Removed or replaced promises aren't current, so this skips them.
    //
    //    This handler also counts as "handling" the rejection: onClosed() and
    //    reconnect() ignore the promise they get back, and without a handler
    //    a rejection would be reported as unhandled.
    subPromise.catch(() => {
      if (this.subscriptions.get(channel) === subPromise) {
        this.subscriptions.delete(channel)
        this.handlers.delete(channel)
      }
    })

    return subPromise
  }

  /**
   * Stops the subscription to `channel` and forgets it, so it isn't
   * subscribed again on a future connection.
   *
   * Never waits for a connection: a subscription that is still waiting for
   * one is just cancelled. A live one is drained.
   */
  async unsubscribe(channel: string) {
    const p = this.subscriptions.get(channel)
    // If p is still waiting for a connection, the mark makes it reject
    // instead of subscribing (see subscribeInner, step 3).
    if (p) this.cancelled.add(p)
    this.subscriptions.delete(channel)
    this.handlers.delete(channel)

    if (!p) return

    try {
      // null if p is still waiting for a connection (when p has already
      // settled, it wins the race because it's listed first)
      const sub = await Promise.race([p, null])

      // Still waiting: no NATS subscription exists yet, and the cancelled
      // mark above makes sure none will be created. Nothing to drain.
      if (!sub) return

      // Live: drain it (lets messages already received be handled, then stops).
      await sub.drain()
      this.log('debug', `Unsubscribed from ${channel}`)
    } catch (err) {
      this.log('error', `Error draining ${channel}`, err)
    }
  }

  /**
   * The connection closed for good (nats.js gave up, or the server closed it).
   * Its subscriptions are gone with it. Register the app's channels again, so
   * they are subscribed as soon as the next connect() succeeds.
   */
  private onClosed(conn: NatsConnection) {
    // Not the current connection: disconnect() already cleaned up, or it's an
    // old connection that was replaced.
    if (this.conn !== conn) return
    this.conn = null
    this.reset()
    this.subscriptions.clear()
    for (const [channel, cb] of this.handlers) this.subscribeInner(channel, cb)
  }

  /**
   * Closes the connection on purpose and forgets all subscriptions.
   * Calls waiting for a connection keep waiting (until their timeout) and
   * go out if connect() is called again in time.
   */
  async disconnect(): Promise<void> {
    this.log('info', 'Disconnecting')
    // Makes a wsconnect() in progress drop its connection when it finishes.
    this.connectId++
    this.connecting = null
    const conn = this.conn
    this.conn = null

    this.reset()
    // Subscriptions still waiting for a connection see they are no longer
    // current and reject (see subscribeInner, step 3).
    this.subscriptions.clear()
    this.handlers.clear()

    // Already draining or closed, for example while nats.js is reconnecting
    // or has given up: nothing to do.
    if (conn && !(conn.isDraining() || conn.isClosed())) {
      let t: ReturnType<typeof setTimeout> | undefined
      try {
        // A drain can hang while the socket is down, so give up after a while.
        const timedOut = await Promise.race([
          conn.drain().then(() => false),
          new Promise<boolean>(resolve => { t = setTimeout(() => resolve(true), DRAIN_TIMEOUT_MS) }),
        ])
        if (timedOut) this.log('warn', `Drain did not finish within ${DRAIN_TIMEOUT_MS} ms, closing the connection`)
      } catch (e) {
        this.log('error', 'Drain error', e)
      } finally {
        clearTimeout(t)
      }
      if (!conn.isClosed()) await conn.close().catch(() => {})
    }
  }

  /**
   * Replaces the connection with a new one, keeping the app's subscriptions:
   * disconnect() forgets them, so they are saved first and registered again
   * before connecting.
   */
  async reconnect(): Promise<void> {
    this.log('info', 'Replacing the connection (forced reconnect)')
    const handlers = [...this.handlers]
    await this.disconnect()
    for (const [channel, cb] of handlers) this.subscribeInner(channel, cb);
    await this.connect(this.config, this.connectionOptions)
  }

  /**
   * Checks that the connection really works, and fixes it if not. Meant for
   * when the app comes back from the background. Concurrent calls share one run.
   */
  reconnectIfNeeded(): Promise<void> {
    if (!this.recovering) {
      this.recovering = this.doReconnectIfNeeded().finally(() => { this.recovering = null })
    }
    return this.recovering
  }

  getStatus(): ConnectionStatus {
    const conn = this.conn
    if (!conn) {
      return { state: this.connecting ? 'connecting' : 'disconnected', server: null, stats: null, info: null }
    }
    const state: ConnectionState =
      conn.isClosed() ? 'closed'
        : conn.isDraining() ? 'draining'
          : this.readyResolved ? 'connected'
            : 'reconnecting'
    return { state, server: conn.getServer(), stats: conn.stats(), info: conn.info ?? null }
  }

  /**
   * Measures the round-trip time (RTT) to the NATS server: sends a PING and
   * times how long the PONG takes to come back.
   *
   * Resolves to the RTT in milliseconds, or `null` if there is no usable
   * connection (not connected, nats.js is reconnecting, or the ping failed).
   * Never rejects.
   *
   * Rough guide for a browser client over WebSockets:
   *   < 100 ms    good   (same region, healthy network)
   *   100–300 ms  ok     (cross-region or mobile; noticeable but usable)
   *   300–1000 ms bad    (congested or weak network; requests will feel slow)
   *   > 1000 ms   very bad (the connection may be about to drop)
   *   null        no connection
   *
   * Each call makes a real network round trip, so poll it every few seconds
   * at most, not in a tight loop. A single sample can spike; average a few
   * before showing a "bad connection" warning.
   */
  async rtt(): Promise<number | null> {
    const conn = this.conn
    if (!conn || !this.readyResolved) return null
    try { return await conn.rtt() } catch { return null }
  }

  private async doReconnectIfNeeded(): Promise<void> {
    // Connecting already, or never configured: nothing to fix.
    if (this.connecting || !this.config.servers) return;

    // No connection: it closed for good (or was never made). Connect again;
    // onClosed() already registered the subscriptions to restore.
    if (!this.conn) {
      await this.connect(this.config, this.connectionOptions)
      return
    }

    // A connection exists, but is it actually working?
    if (!(await this.isAlive(this.conn))) {
      this.log('warn', 'Health check failed (no reply to ping, or nats.js still reconnecting), forcing a reconnect')
      await this.reconnect()
    }
  }

  private async isAlive(conn: NatsConnection, timeout = 2000): Promise<boolean> {
    // Between a 'disconnect' and a 'reconnect' event: nats.js is still retrying.
    if (!this.readyResolved) return false

    // Looks connected, but the socket may have died silently while the app
    // was in the background: send a ping and wait for the reply.
    let t: ReturnType<typeof setTimeout> | undefined
    try {
      await Promise.race([
        conn.flush(),
        new Promise((_, reject) => { t = setTimeout(() => reject(new Error('ping timeout')), timeout) }),
      ])
      return true
    } catch {
      return false
    } finally {
      clearTimeout(t)
    }
  }

  /**
   * Follows the connection's status events: keeps `ready` in step with
   * nats.js's own disconnects/reconnects, and calls the app's callbacks.
   */
  private async monitorStatus(conn: NatsConnection, eventHandlers: Options): Promise<void> {
    if (conn) {
      try {
        for await (const s of conn.status()) {
          // Ignore events from an old connection that was replaced, except
          // 'close': by the time it arrives, this.conn is usually already null
          // (disconnect() clears it first, onClosed() may run first), and the
          // app should still hear about it.
          if (s.type !== 'close' && conn !== this.conn) continue;

          // pings and updates are too frequent even for debug
          if (s.type !== 'ping' && s.type !== 'update') this.log('debug', `Status event: ${s.type}`, s)

          switch (s.type) {
            case "close":
              this.log('info', 'Connection closed')
              eventHandlers.onClose?.(s)
              break
            case "disconnect":
              // Socket lost; nats.js starts retrying. New calls wait on a
              // pending `ready` until it reconnects.
              this.log('info', 'Socket lost, nats.js is reconnecting')
              this.reset()
              eventHandlers.onDisconnect?.(s)
              break
            case "slowConsumer":
              eventHandlers.onSlowConsumer?.(s)
              break
            case "error":
              eventHandlers.onServerError?.(s)
              break
            case "staleConnection":
              eventHandlers.onStaleConnection?.(s)
              break
            case "reconnect":
              // nats.js reconnected the same connection object (and kept its
              // subscriptions): release the waiting calls.
              this.log('info', 'Reconnected')
              this.resolveReady(conn)
              eventHandlers.onReconnect?.(s)
              break
            case "reconnecting":
              this.log('info', 'Trying to reconnect')
              eventHandlers.onReconnecting?.(s)
              break
            case "ping":
              eventHandlers.onPing?.(s)
              break
          }
        }
      } catch (err) {
        this.log('error', 'Status monitor error', err)
      }
    }
  }
}

export const messagingService = new MessagingService();

// Standalone function exports
export const connectMessagingService = (config: ConnectionConfig, options?: Options) => {
  switch (config.authType) {
    case 'userpass':
      return messagingService.connect({
        servers: config.servers,
        user: config.credentials.username,
        pass: config.credentials.password,
        headers: config.headers,
      }, options);

    case 'jwt':
      return messagingService.connect({
        servers: config.servers,
        authenticator: jwtAuthenticator(config.credentials.jwt),
        headers: config.headers,
      }, options);

    default: {
      throw new Error(`Auth type not supported: ${JSON.stringify(config)}`);
    }
  }
};

export const request = <R extends StandardResponse = StandardResponse>(
  channel: string,
  msg: Message,
  opt?: RequestOptions
) => messagingService.request<R>(channel, msg, opt);

export const publish = (channel: string, msg: Message, opt?: PublishOptions) =>
  messagingService.publish(channel, msg, opt);

export const setHeaders = (headers: HeadersInput | undefined) =>
  messagingService.setHeaders(headers);

export const setLogger = (logger: Logger | undefined) =>
  messagingService.setLogger(logger);

export const subscribeWithMsgHandler = (
  channel: string,
  msgHandler: (channel: string, data: Message) => void
) => messagingService.subscribe(channel, msgHandler);

export const unsubscribe = (
  channel: string,
) => messagingService.unsubscribe(channel);

export const getConnectionStatus = () => messagingService.getStatus()

export const getRtt = () => messagingService.rtt()

export class RequestError<T extends StandardResponse = StandardResponse> extends Error {
  constructor(public channel: string, public response: T) {
    super(response.error ?? response.message ?? `[NATS] request to ${channel} failed`)
    this.name = 'RequestError'
  }
  get code() { return this.response.code as string | undefined }
}