# nats-ws-client

A lightweight TypeScript wrapper around [`@nats-io/nats-core`](https://github.com/nats-io/nats.js) for talking to NATS over WebSockets from the browser (or any WebSocket-capable runtime).

It gives you one shared connection with a small API (`request`, `publish`, `subscribe`) and handles the connection-lifecycle problems that come up in real apps:

- **Calls before the connection is ready wait for it.** You can call `request`, `publish` or `subscribe` before `connect()` finishes, or while nats.js is reconnecting. The call goes out when the connection is available, or fails after a timeout.
- **Subscriptions come back by themselves.** They are re-created after a forced reconnect, or after the server closes the connection and you connect again.
- **Recovery after the app was in the background.** `reconnectIfNeeded()` checks a connection that looks alive by sending a ping. If the socket died silently, it reconnects.
- **No duplicate connections or subscriptions.** Concurrent `connect()` calls share one connection, and each channel has at most one NATS subscription.
- **Default headers.** Set headers (such as a `Handshake`) once and they go out with every `request` and `publish`.

## Installation

```bash
npm install nats-ws-client
# or
yarn add nats-ws-client
```

Requires Node.js 18 or later for tooling. `@nats-io/nats-core` is installed as a dependency.

## Quick start

```ts
import {
  connectMessagingService,
  request,
  publish,
  subscribeWithMsgHandler,
  unsubscribe,
} from 'nats-ws-client';

// 1. Connect (once, e.g. at app startup)
await connectMessagingService({
  authType: 'userpass',
  servers: ['wss://nats.example.com:443'],
  credentials: { username: 'alice', password: 's3cret' },
});

// 2. Request / reply
// Error replies resolve too, so check the outcome (or use a wrapper, see "Error replies")
const res = await request('users.get', { action: 'getUser', data: { id: 42 } });
if (res.success === true) console.log(res.data);

// 3. Fire-and-forget publish
await publish('events.audit', { action: 'login', data: { userId: 42 } });

// 4. Subscribe
await subscribeWithMsgHandler('notifications.42', (channel, msg) => {
  console.log(`[${channel}]`, msg.action, msg.data);
});

// 5. Unsubscribe
await unsubscribe('notifications.42');
```

## Authentication

`connectMessagingService(config, options?)` accepts a `ConnectionConfig`:

### Username / password

```ts
await connectMessagingService({
  authType: 'userpass',
  servers: ['wss://nats.example.com'],
  credentials: { username: 'alice', password: 's3cret' },
});
```

### JWT

```ts
await connectMessagingService({
  authType: 'jwt',
  servers: ['wss://nats.example.com'],
  credentials: { jwt: '<user-jwt>' },
});
```

The JWT is wrapped with nats.js's `jwtAuthenticator`.

Any other `authType` throws `Auth type not supported` synchronously.

Both auth types also accept an optional `headers` field (see [Headers](#headers)).

### Custom authenticators and advanced config

For anything else (NKeys, creds files, token auth, custom timeouts), call the service directly with a `MessagingConfig`:

```ts
import { messagingService } from 'nats-ws-client';
import { nkeyAuthenticator } from '@nats-io/nats-core';

await messagingService.connect({
  servers: ['wss://nats.example.com'],
  authenticator: nkeyAuthenticator(seed),
  timeoutMs: 5000,
  maxReconnectAttempts: 10,
  reconnectTimeWaitMs: 1000,
  pingIntervalMs: 10_000,
});
```

## Configuration

### `MessagingConfig`

| Field                  | Type                 | Default  | Description                                                                         |
| ---------------------- | -------------------- | -------- | ----------------------------------------------------------------------------------- |
| `servers`              | `string \| string[]` | required | WebSocket server URL(s).                                                            |
| `user`                 | `string`             | —        | Username.                                                                           |
| `pass`                 | `string`             | —        | Password.                                                                           |
| `authenticator`        | `Authenticator`      | —        | Any nats.js authenticator.                                                          |
| `timeoutMs`            | `number`             | `10000`  | Default timeout for `request` and `publish`, including waiting for the connection. |
| `maxReconnectAttempts` | `number`             | `-1`     | Reconnect attempts by nats.js. `-1` means retry forever.                            |
| `reconnectTimeWaitMs`  | `number`             | `2000`   | Delay between reconnect attempts.                                                   |
| `pingIntervalMs`       | `number`             | `2000`   | Interval between client pings to the server.                                        |
| `headers`              | `HeadersInput`       | —        | Default headers for every `request` and `publish`. See [Headers](#headers).         |

`connectMessagingService` only maps `servers`, the credentials and `headers`. Use `messagingService.connect()` to set the other fields.

### `Options` (second argument)

`Options` extends nats.js `ConnectionOptions`, so anything nats.js accepts can be passed here. These values are spread **last**, so they override the defaults above (for example, `{ pingInterval: 30_000 }`).

It also adds optional status-event callbacks:

| Callback            | Fired when                                                               |
| ------------------- | ------------------------------------------------------------------------ |
| `onDisconnect`      | The socket dropped. nats.js starts reconnecting.                         |
| `onReconnecting`    | nats.js is attempting to reconnect.                                      |
| `onReconnect`       | nats.js reconnected successfully.                                        |
| `onClose`           | The connection closed for good (gave up, auth error, or `disconnect()`). |
| `onServerError`     | The server sent an error.                                                |
| `onStaleConnection` | The server stopped answering pings.                                      |
| `onSlowConsumer`    | A subscription is not keeping up with incoming messages.                 |
| `onPing`            | A client ping was sent.                                                  |

```ts
await connectMessagingService(config, {
  onDisconnect: () => showBanner('Connection lost, retrying…'),
  onReconnect: () => hideBanner(),
  onClose: () => showBanner('Disconnected'),
});
```

Events from an old connection that has been replaced are ignored, except `close`.

## Message format

Every message is JSON-encoded and has this shape:

```ts
interface Message<T = unknown> {
  action: string;
  data: T;
}
```

Replies to `request` are expected to be JSON in the `StandardResponse` shape:

```ts
interface StandardResponse<T = unknown> {
  success?: boolean;
  status?: 'success' | 'error' | 'invalid'; // some services use `status` instead of `success`
  data?: T;
  message?: string;                          // some services use `message` instead of `error`
  error?: string;
  [key: string]: unknown;
}
```

Services report the outcome in different ways (`success`, or `status`), so every field is optional. See [Error replies](#error-replies) for how to tell success from failure.

You can narrow the response type with a generic:

```ts
type UserResponse = StandardResponse<{ id: number; name: string }>;
const res = await request<UserResponse>('users.get', { action: 'getUser', data: { id: 42 } });
```

## Headers

NATS headers are sent with every `request` and `publish` from two sources:

1. **Defaults**: `headers` in the connect config, or `setHeaders(...)` at any time.
2. **Per call**: `opt.headers` on `request` / `publish`. These are merged over the defaults; per-call values win per key.

```ts
type HeaderValues = Record<string, string | string[] | undefined>;
type HeadersInput = HeaderValues | (() => HeaderValues | undefined);
```

- Values are strings. A `string[]` sends the header once per value. `undefined` skips it, so a per-call `{ Name: undefined }` drops that default for one call.
- A function is called when each message is sent (after the connection is ready), so it always reads the current value.
- If the function throws, or a header name is invalid, the call rejects and nothing is sent.
- Header names are case-sensitive on the wire; use the exact name the backend reads.

### Example: a `Handshake` header

A backend that reads `msg.Header.Get("Handshake")` and JSON-decodes it:

```ts
import { connectMessagingService, setHeaders, request } from 'nats-ws-client';

// at connect time
await connectMessagingService({
  authType: 'jwt',
  servers: ['wss://nats.example.com'],
  credentials: { jwt },
  headers: () => ({ Handshake: JSON.stringify({ sessionId: session.id, clientVersion: APP_VERSION }) }),
});

// or later, e.g. after login
setHeaders({ Handshake: JSON.stringify({ sessionId: newId, clientVersion: APP_VERSION }) });

// one-off override for a single call
await request('users.get', { action: 'getUser', data: { id } }, {
  headers: { Handshake: JSON.stringify(otherHandshake) },
});
```

If the header is missing or invalid, the backend middleware replies with an error. That reply **resolves** the request, it doesn't reject it. See the next section.

## Error replies

`request` rejects only when **no reply** comes back:

| Rejects with                    | When                                                       |
| ------------------------------- | ---------------------------------------------------------- |
| `[NATS] not connected`          | No connection arrived within `timeout`.                    |
| nats.js timeout error           | Connected, but no reply within `timeout`.                  |
| nats.js no-responders error     | Nobody is subscribed to the channel.                       |
| nats.js error                   | Invalid header name, connection closed mid-request, etc.  |
| the header function's own error | The default-headers function threw.                        |

If the backend **replies with an error**, the promise **resolves** with that reply. To nats.js, any reply is a successful round trip. That includes replies from backend middleware, such as a missing `Handshake` header, which look like this and have no `success` or `status` field:

```json
{ "error": "missing header ..." }
```

So `request` never throws `RequestError` itself. Turn error replies into rejections in **one app-level wrapper**, so `.then` only sees real successes and `.catch` sees every failure:

```ts
import { messagingService, RequestError, type StandardResponse } from 'nats-ws-client';

// A reply counts as a success only if it says so explicitly.
// That also catches middleware errors, which have neither field.
const isSuccess = (r: StandardResponse) => r.success === true || r.status === 'success';

export async function call<T extends StandardResponse = StandardResponse>(
  channel: string, action: string, data: unknown, timeout?: number,
): Promise<T> {
  const res = await messagingService.request<T>(channel, { action, data }, { timeout });
  if (!isSuccess(res)) throw new RequestError(channel, res);
  return res;
}
```

```ts
call('users.get', 'getUser', { id })
  .then(res => handler(res))                 // only real successes
  .catch(e => {
    if (e instanceof RequestError) {
      // the backend replied with an error: e.message, e.response, e.code
      if (e.message.includes('Handshake')) { /* re-handshake / redirect to login */ }
    } else {
      // no reply: not connected, timeout, no responders
    }
  });
```

- Pass the **response** (`res`) to `RequestError`, not the request. Its message comes from `response.error`, then `response.message`.
- With `isSuccess` as above, **every handler must set `success: true` or `status: 'success'`** on success. A reply with neither is treated as a failure.
- Matching on the message text (`'Handshake'`) breaks if the backend rewords it. If the backend adds a `code` field to error replies, match on `e.code` instead.
- If you also check the handshake on the client before sending, throw after the check fails; don't send the request anyway.
- Don't wrap `request` in `new Promise(...)`; `async`/`await` and `throw` are enough.

## API

### `connectMessagingService(config, options?)`

Connects using a `ConnectionConfig` (see [Authentication](#authentication)). Returns `Promise<NatsConnection | null>`.

- If a connection already exists, it is returned (and the new config, including `headers`, is ignored; use `setHeaders` to change headers).
- If a connection is in progress, the same promise is returned, so only one socket is opened.
- Resolves to `null` if `disconnect()` was called while the connection was still being made.

### `request<R>(channel, msg, opt?)`

Sends a request and waits for one reply. Returns `Promise<R>`.

- `opt.timeout` (ms) defaults to `timeoutMs` (10 s).
- `opt.headers` (`HeaderValues`) is merged over the default headers.
- Resolves with **any** reply, including error replies from the backend. It rejects only when no reply comes back. See [Error replies](#error-replies).
- If there is no connection yet, or nats.js is reconnecting, the call waits for it. If no connection arrives within `timeout`, it rejects with `[NATS] not connected`.
- The same `timeout` then applies to the request itself. In the worst case a call can take about twice `timeout`.

### `publish(channel, msg, opt?)`

Publishes a message with no reply. Waits for the connection up to `timeoutMs`, then rejects with `[NATS] not connected`. `opt.headers` is merged over the default headers.

### `setHeaders(headers)`

Replaces the default headers (`HeadersInput`, or `undefined` to clear). Applies to every message sent afterwards, including calls already waiting for the connection, and is kept across `reconnect()`. Same as `messagingService.setHeaders`.

### `RequestError`

An `Error` subclass for a reply that reports failure. The library exports it but **does not throw it**; your request wrapper does (see [Error replies](#error-replies)).

```ts
new RequestError(channel, response)
```

| Member     | Description                                                                                  |
| ---------- | -------------------------------------------------------------------------------------------- |
| `message`  | `response.error`, else `response.message`, else `[NATS] request to <channel> failed`.        |
| `channel`  | The channel the request went to.                                                             |
| `response` | The full reply.                                                                              |
| `code`     | `response.code` if the backend sends one, else `undefined`.                                  |
| `name`     | `'RequestError'`.                                                                            |

### `getConnectionStatus()`

Returns a snapshot of the connection (`ConnectionStatus`), synchronously:

```ts
interface ConnectionStatus {
  state: 'disconnected' | 'connecting' | 'connected' | 'reconnecting' | 'draining' | 'closed';
  server: string | null;     // current server URL
  stats: Stats | null;       // inBytes / outBytes / inMsgs / outMsgs
  info: ServerInfo | null;   // server_id, version, max_payload, …
}
```

`reconnecting` means nats.js lost the socket and is retrying; calls made now wait for it. Same as `messagingService.getStatus()`.

### `getRtt()`

Measures the round trip to the server: sends a PING and times the PONG. Resolves to milliseconds, or `null` if there is no usable connection (not connected, reconnecting, or the ping failed). Never rejects. Same as `messagingService.rtt()`.

Rough guide for a browser over WebSockets:

| RTT          | Meaning                                         |
| ------------ | ----------------------------------------------- |
| < 100 ms     | Good                                            |
| 100–300 ms   | OK (cross-region or mobile)                     |
| 300–1000 ms  | Bad (requests will feel slow)                   |
| > 1000 ms    | Very bad (the connection may be about to drop)  |
| `null`       | No connection                                   |

Each call is a real network round trip, so poll every few seconds at most, and average a few samples before warning the user.

### `subscribeWithMsgHandler(channel, handler)`

Subscribes to a channel. `handler(channel, msg)` receives the decoded `Message`. Returns `Promise<Subscription>`, which resolves once the NATS subscription is active.

- You can subscribe before connecting. The subscription becomes active once connected.
- **One subscription per channel.** If the channel is already subscribed, the existing subscription is returned and **the new handler is ignored**. To replace a handler, `unsubscribe` first.
- Messages that fail to decode, and errors thrown by the handler, are logged with `console.error` and do not end the subscription.

### `unsubscribe(channel)`

Removes the subscription and drains it.

- If the subscription was still waiting for a connection, it is cancelled and its promise rejects with `[NATS] subscription to <channel> was cancelled`.
- The returned promise resolves only after a connection exists and the drain finishes. Don't `await` it before connecting if you don't need to.

### `messagingService`

The underlying singleton, for lifecycle control:

#### `messagingService.connect(config: MessagingConfig, options?: Options)`

Same as `connectMessagingService`, but takes the raw `MessagingConfig`.

#### `messagingService.disconnect()`

Closes the connection on purpose.

- Drains the connection, giving up after 3 seconds, then closes it.
- **Forgets all subscriptions.** They are not restored on the next `connect()`.
- Calls waiting for a connection (`request`, `publish`) keep waiting and succeed if you `connect()` again before their timeout.

#### `messagingService.reconnect()`

Forces a new connection: disconnects, then connects with the last config and options. Subscriptions move to the new connection, exactly once. A stuck drain on the old connection does not block this for more than 3 seconds.

#### `messagingService.reconnectIfNeeded()`

A lightweight health check, meant for when the app comes back to the foreground:

| State                                        | Action                                    |
| -------------------------------------------- | ----------------------------------------- |
| Never connected, or a connect is in progress | Nothing                                   |
| Connection closed (nats.js gave up)          | `connect()` and restore subscriptions     |
| nats.js is between disconnect and reconnect  | `reconnect()`                             |
| Looks connected                              | Ping. If no reply in 2 s, `reconnect()`   |
| Healthy                                      | Nothing                                   |

Concurrent calls share one run, so it is safe to call from several events at once.

#### `messagingService.setHeaders(headers)`

See [`setHeaders`](#setheadersheaders).

## Recipe: recover after the app was in the background

Browsers and mobile webviews often freeze timers and sockets in background tabs. When the app is visible again, the socket may be dead while nats.js still believes it is connected, or it may be stuck between reconnect attempts.

```ts
import { messagingService } from 'nats-ws-client';

const recover = () => {
  if (document.visibilityState === 'visible') {
    messagingService.reconnectIfNeeded().catch(console.error);
  }
};

document.addEventListener('visibilitychange', recover);
window.addEventListener('focus', recover);
window.addEventListener('online', recover);
```

Calls made while it recovers wait for the new connection, and subscriptions come back by themselves.

## Connection lifecycle at a glance

| Situation                                             | Pending calls                  | Subscriptions              |
| ----------------------------------------------------- | ------------------------------ | -------------------------- |
| Before `connect()`                                    | Wait (up to their timeout)     | Created on connect         |
| nats.js auto-reconnect (`disconnect` → `reconnect`)   | Wait, then go out on reconnect | Kept by nats.js            |
| Server closed the connection, then `reconnectIfNeeded` | Wait                           | Restored                   |
| `reconnect()`                                         | Wait                           | Moved to the new connection |
| `disconnect()`                                        | Wait until next `connect()`    | Forgotten                  |

## Exported types

`MessagingConfig`, `ConnectionConfig`, `UserPassConnectionConfig`, `JwtConnectionConfig`, `BaseConnectionConfig`, `Options`, `RequestOptions`, `PublishOptions`, `HeaderValues`, `HeadersInput`, `StandardResponse`, `Message`, `ActionHandler`, `ConnectionState`, `ConnectionStatus`.

Exported class: `RequestError`.

## Development

```bash
yarn install
yarn build       # tsup → dist/ (CJS + ESM + .d.ts)
yarn typecheck   # tsc --noEmit
yarn lint        # eslint
yarn test        # vitest
```

Tests use a fake `NatsConnection` (mocked `@nats-io/nats-core`) and fake timers. They cover queued calls, subscription deduplication and cancellation, disconnect during connect, forced reconnects, the `reconnectIfNeeded` health check, and default / per-call headers.

### Using a local copy in another project

When you change this library and want to try the changes in an app (call it **repo A**) before publishing, point repo A at your local checkout. Repo A imports the built files in `dist/`, not `src/`, so keep a build running while you work:

```bash
# in nats-ws-client
yarn build --watch   # rebuilds dist/ on every save
```

Then pick one of these in repo A. The paths assume both repos sit side by side (`~/code/nats-ws-client` and `~/code/repo-a`).

#### Option 1: link (fastest feedback)

A link is a symlink from repo A's `node_modules/nats-ws-client` to your checkout, so every rebuild shows up in repo A right away.

```bash
# npm
cd nats-ws-client && npm link
cd ../repo-a && npm link nats-ws-client

# Yarn 1 (classic)
cd nats-ws-client && yarn link
cd ../repo-a && yarn link nats-ws-client

# Yarn 2+ (berry): run only in repo A, it adds a `portal:` resolution to package.json
cd repo-a && yarn link ../nats-ws-client
```

To undo it:

```bash
# npm
cd repo-a && npm unlink nats-ws-client && npm install

# Yarn 1
cd repo-a && yarn unlink nats-ws-client && yarn install --force

# Yarn 2+
cd repo-a && yarn unlink nats-ws-client
```

#### Option 2: `file:` dependency (no global state)

In repo A's `package.json`:

```json
"dependencies": {
  "nats-ws-client": "file:../nats-ws-client"
}
```

Run `yarn install` (or `npm install`) in repo A. npm symlinks the folder, so rebuilds show up live. Yarn 1 **copies** it, so rerun `yarn install --force` after each rebuild. Don't commit this change; switch it back to a version number before you merge repo A.

#### Option 3: yalc (closest to a real install)

[yalc](https://github.com/wclr/yalc) packs the library the same way `npm publish` would and copies it into repo A. It avoids most symlink problems, at the cost of one push per change.

```bash
npm i -g yalc
cd nats-ws-client && yarn build && yalc publish
cd ../repo-a && yalc add nats-ws-client && yarn install

# after each change in nats-ws-client
yarn build && yalc push   # updates every project that added it

# when done, in repo A
yalc remove nats-ws-client && yarn install
```

Add `.yalc/` and `yalc.lock` to repo A's `.gitignore`.

#### Things to watch for

- **Only one copy of the library may load.** The library is a singleton: one shared connection and one set of subscriptions. If repo A ends up with two copies (for example, the linked one plus another installed by a different package), each has its own connection and subscriptions won't be where you expect. Check with `npm ls nats-ws-client` or `yarn why nats-ws-client`.
- **Vite.** Linked packages are treated as source, not pre-bundled. If changes don't show up, restart the dev server, or add `optimizeDeps: { exclude: ['nats-ws-client'] }` to `vite.config.ts`.
- **Webpack / Next.js.** If the linked package isn't resolved, set `resolve.symlinks: false` (Webpack), or add `transpilePackages: ['nats-ws-client']` (Next.js).
- **Duplicate `@nats-io/nats-core`.** With a link, the library resolves `@nats-io/nats-core` from its own `node_modules`. That is fine for normal use, but if repo A also imports an authenticator from its own copy, make sure both are the same version.
- **Remove the link before you commit or deploy repo A.** CI won't have your local checkout. When your changes are ready, publish a new version of nats-ws-client and update repo A to depend on it.

## License

MIT