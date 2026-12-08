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

class MessagingService {
  private connectId = 0
  private conn: NatsConnection | null = null;

  private connecting: Promise<NatsConnection | null> | null = null;
  private ready!: Promise<NatsConnection>;
  private resolveReady!: (conn: NatsConnection) => void;
  private readyResolved = false
  private recovering: Promise<void> | null = null

  private connectionOptions: Options = {} as Options
  private config: MessagingConfig = {} as MessagingConfig
  private defaultTimeout = 10000;
  private defaultHeaders: HeadersInput | undefined = undefined;

  private subscriptions: Map<string, Promise<Subscription>> = new Map();
  private handlers = new Map<string, MsgCallback<Msg>>()
  private cancelled = new WeakSet<Promise<Subscription>>()

  constructor() {
    this.reset()
  }

  private reset() {
    const isPending = this.ready !== undefined && !this.readyResolved

    if (isPending) {
      // Nobody has received a connection from this promise yet,
      // and callers may be waiting on it. Replacing it would
      // strand them, so keep it.
      return
    }

    // Either this is the first call (from the constructor), or the old
    // promise already handed out a connection that's now gone.
    // Create a new pending promise.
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
    if (this.conn) return Promise.resolve(this.conn)
    if (this.connecting) return this.connecting

    const {
      servers,
      user,
      pass,
      authenticator,
      timeoutMs = this.defaultTimeout,
      maxReconnectAttempts = -1,
      reconnectTimeWaitMs = 2000,
      pingIntervalMs = 2000,
    } = config;

    this.config = config
    if (config.headers !== undefined) this.defaultHeaders = config.headers
    this.connectionOptions = connectionOptions ?? {} as Options
    this.defaultTimeout = timeoutMs;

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
    this.connecting = wsconnect(options)
      .then(conn => {
        // disconnect() was called while connecting
        if (id !== this.connectId) {
          conn.close()
          return null
        }
        this.conn = conn
        this.monitorStatus(conn, this.connectionOptions)
        conn.closed().then(() => this.onClosed(conn))
        this.resolveReady(conn)
        return conn
      })
      .finally(() => { if (id === this.connectId) this.connecting = null })

    return this.connecting
  }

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
    this.defaultHeaders = headers
    // keep the stored config in sync, so reconnect() doesn't restore old headers
    this.config = { ...this.config, headers }
  }

  // Built at send time (after the connection is ready), so a function input
  // and setHeaders() always see the latest values.
  private buildHeaders(perCall?: HeaderValues): MsgHdrs | undefined {
    const defaults = typeof this.defaultHeaders === 'function' ? this.defaultHeaders() : this.defaultHeaders
    const merged: HeaderValues = { ...defaults, ...perCall }
    let hdrs: MsgHdrs | undefined
    for (const [key, value] of Object.entries(merged)) {
      if (value === undefined) continue
      for (const v of Array.isArray(value) ? value : [value]) {
        hdrs ??= createHeaders()
        hdrs.append(key, v)
      }
    }
    return hdrs
  }

  subscribe(
    channel: string,
    msgHandler: (channel: string, data: Message) => void
  ): Promise<Subscription> {
    return this.subscribeInner(channel, (err: Error | null, msg: Msg) => {
      if (err) {
        console.error(`[NATS] Subscription error on channel ${channel}:`, err);
        return;
      }
      try {
        const data = msg.json<Message>();
        msgHandler(channel, data);
      } catch (e) {
        console.error(`[NATS] Failed to decode/handle message on ${channel}, msg: ${msg}`, e);
      }
    })
  }

  private subscribeInner(channel: string, callback: MsgCallback<Msg>): Promise<Subscription> {
    const existingSub = this.subscriptions.get(channel)
    if (existingSub) return Promise.resolve(existingSub)

    this.handlers.set(channel, callback)
    const subPromise: Promise<Subscription> = this.ready.then(conn => {
      const current = this.subscriptions.get(channel)
      if (current !== subPromise) {
        // replaced by a newer subscription to this channel: the channel
        // is still subscribed, so resolve with that one
        const wasCancelled = this.cancelled.delete(subPromise)
        if (current && !wasCancelled) return current
        // removed by disconnect()/unsubscribe(): really not subscribed
        throw new Error(`[NATS] subscription to ${channel} was cancelled`)
      }
      return conn.subscribe(channel, { callback })
    })

    this.subscriptions.set(channel, subPromise)

    subPromise.catch(() => {
      if (this.subscriptions.get(channel) === subPromise) {
        this.subscriptions.delete(channel)
        this.handlers.delete(channel)
      }
    })

    return subPromise
  }

  async unsubscribe(channel: string) {
    const p = this.subscriptions.get(channel)
    if (p) this.cancelled.add(p)
    this.subscriptions.delete(channel)
    this.handlers.delete(channel)

    if (p) {
      try {
        const sub = await p
        await sub.drain()
      } catch (err) {
        console.error(`[NATS] Error draining ${channel}:`, err);
      }
    }
  }

  private onClosed(conn: NatsConnection) {
    if (this.conn !== conn) return // intentional disconnect() or stale connection
    this.conn = null
    this.reset()
    // subscriptions died with the connection; re-register them so they
    // come back automatically on the next successful connect()
    this.subscriptions.clear()
    for (const [channel, cb] of this.handlers) this.subscribeInner(channel, cb)
  }

  async disconnect(): Promise<void> {
    this.connectId++
    this.connecting = null
    const conn = this.conn
    this.conn = null

    this.reset()
    this.subscriptions.clear()
    this.handlers.clear()

    if (conn && !(conn.isDraining() || conn.isClosed())) {
      // case of disconnect while NATS trying to reconnect
      try {
        await Promise.race([
          conn.drain(),
          new Promise(resolve => setTimeout(resolve, 3000)),
        ])
      } catch (e) {
        console.error('[NATS] drain error', e)
      }
      if (!conn.isClosed()) await conn.close().catch(() => {})
    }
  }

  async reconnect(): Promise<void> {
    if (this.conn && this.conn.isDraining()) return;
    const handlers = [...this.handlers]
    await this.disconnect()
    for (const [channel, cb] of handlers) this.subscribeInner(channel, cb);
    await this.connect(this.config, this.connectionOptions)
  }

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
    if (this.connecting || !this.config.servers) return;

    // fully closed (or never connected)
    if (!this.conn) {
      await this.connect(this.config, this.connectionOptions)
      return
    }

    // connection exists, but is it actually working?
    if (!(await this.isAlive(this.conn))) {
      await this.reconnect()
    }
  }

  private async isAlive(conn: NatsConnection, timeout = 2000): Promise<boolean> {
    // between a 'disconnect' and a 'reconnect' event: nats.js is still retrying
    if (!this.readyResolved) return false

    // looks connected, but the socket may have died silently while we were
    // in the background: send a ping and wait for the reply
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

  private async monitorStatus(conn: NatsConnection, eventHandlers: Options): Promise<void> {
    if (conn) {
      try {
        for await (const s of conn.status()) {
          if (s.type !== 'close' && conn !== this.conn) continue;
          switch (s.type) {
            case "close":
              eventHandlers.onClose?.(s)
              break
            case "disconnect":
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
              this.resolveReady(conn)
              eventHandlers.onReconnect?.(s)
              break
            case "reconnecting":
              eventHandlers.onReconnecting?.(s)
              break
            case "ping":
              eventHandlers.onPing?.(s)
              break
          }
          if (s.type !== 'ping' && s.type !== 'update') {
            // will log any event so keeping it as a comment for debugging
            // console.log(new Date().toISOString(), `[NATS] Event:`, s);
          }
        }
      } catch (err) {
        console.error('[NATS] Status monitor error:', err);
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