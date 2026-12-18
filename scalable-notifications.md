# Delivering live quiz updates across QuizArena servers with Server-Sent Events and Redis

**Working example:** this QuizArena repository.
**Public repository URL and tested release:** add your published GitHub URL and immutable
commit/tag permalink here before submission. The code is not published by this tutorial.
**Prerequisites:** Docker Desktop/Compose v2, approximately 8-12 GB available RAM, a browser;
Python 3 for the automated example. No Spring Boot is used.

## 1. The problem: connections belong to an instance

A multiplayer quiz needs the server to tell players when a question starts, when a
deadline expires and when the leaderboard is ready. Polling every second works for
a small prototype, but wastes requests and couples notification latency to the poll
interval. Server-Sent Events (SSE) maintains an HTTP response over which the server
can send updates immediately. Browser-to-server commands still use ordinary REST.
This separation fits QuizArena: answers are commands; room changes are notifications.

SSE alone does not solve scaling. Suppose Alice connects to notification instance A,
Bob connects to B, and an event arrives at A. Each instance has its own memory and
open sockets. B cannot see A's connection registry, so Bob misses the event. Sticky
sessions only keep a browser on one instance; they do not distribute events between
instances. A shared broadcast layer is necessary.

QuizArena uses two notification replicas and Redis Pub/Sub. A single RabbitMQ
consumer receives each durable notification job and publishes the event to
`arena.live`. **Every** notification replica subscribes to that Redis channel and
delivers the event to its own connected room members. Two gateway replicas sit
behind Nginx, with each gateway streaming from a notification replica. Browser
connections therefore need no sticky-session routing.

```text
Game DB + outbox -> RabbitMQ -> notification consumer -> Redis Pub/Sub
                                                        |          |
                                                 replica A     replica B
                                                     |             |
                                                  gateway A     gateway B
                                                       \          /
                                                      Nginx edge
                                                           |
                                                      browsers / SSE
```

## 2. Start a reproducible example

Clone your published repository, check out the tutorial's tested tag/commit, and run:

```sh
docker compose up -d --build --wait --wait-timeout 600
python3 scripts/smoke.py
```

The first launch downloads the broker, identity provider and function runtime images.
The smoke script creates a quiz, joins a room, opens an authenticated event stream,
starts a question, submits an answer, and waits for scoring and the final report.
It also verifies that a nonmember cannot subscribe to the room's events. Its two
service-account clients exist only for this local automated scenario; the real
browser uses Authorization Code with PKCE, not password or client-credentials login.

Open http://localhost:8080 in a normal browser as `host` (`host-local-only`) and in a
separate browser profile as `player1` (`player1-local-only`). Create a quiz with one
question and four answer options, select one correct option, then open a room.
Join from the player window using the room code. Keep the browser's Network tab
open, filter for `events`, and inspect the streaming response.

## 3. Authenticate the stream and authorize its room

An event stream can leak just as much information as a REST endpoint. The gateway
and service each verify the JWT's signature, issuer, expiry and `quizarena-api`
audience. The notification endpoint then asks the Game Service whether the token
subject is the host or a participant in that specific game. Knowing a game UUID
does not grant access.

The core endpoint is in `LiveNotifications.java`:

```java
membership.require(gameId, user.getName());
SseEmitter emitter = new SseEmitter(60_000L);
```

Emitters are grouped by game ID in concurrent collections. Completion, error and
timeout callbacks remove abandoned connections. Every fifteen seconds, a heartbeat
helps keep idle HTTP connections active. The server closes streams after a minute,
so reconnecting clients must present a current token and pass membership authorization
again. This bounds continued access from a token that expires during a connection.

Native browser `EventSource` does not support an arbitrary Authorization header.
Putting access tokens in query strings risks leaking them through logs and copied
URLs. QuizArena instead uses `fetch` with `Authorization: Bearer ...`, then reads
`response.body` using a `TextDecoderStream`. See `frontend/shell/app.js`. Tokens and
refresh tokens remain in memory; session storage holds only the temporary PKCE
state/verifier during the login redirect. On a full reload the user signs in again,
usually through Keycloak's existing SSO session.

## 4. Broadcast without duplicating connections

`LiveNotifications` uses a dedicated Redis subscription connection. A blocking
subscriber must not share the same Redis connection used for publishing or normal
commands. The implementation uses a pool for publishing and a subscriber worker
for listening, and releases both when the web application stops.

The RabbitMQ notification handler validates the envelope, publishes it and ACKs:

```java
Event.parse(json);
jedis.publish("arena.live", json);
channel.basicAck(deliveryTag, false);
```

Each Redis subscriber looks up its local emitters for `event.gameId()` and sends
a named `game` SSE event. A room with ten connected players receives ten local
deliveries, split across whichever replicas own their connections. Room filtering
prevents unrelated clients receiving another game's payload.

RabbitMQ and Redis have different jobs here. RabbitMQ keeps durable work pending
until a consumer acknowledges it. Redis Pub/Sub is intentionally ephemeral and
fans out one published event to all currently subscribed replicas. Using competing
RabbitMQ consumers alone would deliver the job to only one replica, recreating the
original problem. Using only Redis would lose the durable handoff from the game.

## 5. Keep the proxy from buffering

SSE is ordinary HTTP, so proxies can accidentally buffer several events before
sending them to the browser. The notification path must remain streaming end to
end. QuizArena's gateway copies response chunks and calls both `output.flush()` and
the servlet response's `flushBuffer()` to commit bytes immediately; Nginx has:

```nginx
upstream gateways {
    server api-gateway:8080;
    server api-gateway-2:8080;
}
location /api/ {
    proxy_pass http://gateways;
    proxy_http_version 1.1;
    proxy_buffering off;
    proxy_cache off;
    proxy_connect_timeout 2s;
    proxy_next_upstream error timeout http_502 http_503 http_504;
    proxy_next_upstream_tries 2;
    proxy_read_timeout 1900s;
    proxy_set_header Connection "";
}
```

The gateway also returns `X-Accel-Buffering: no`, `Cache-Control: no-store`, and an
`X-Gateway-Instance` diagnostic header. Consecutive new API connections should show
both instance IDs; a single established SSE response naturally stays on its current
instance until reconnect. The browser Network panel shows the response headers.

The gateway uses Java 21 virtual threads for blocking stream forwarding. For
production, also configure connection
budgets, per-user stream limits and slow-client handling. The small local example
uses servlet async support and is intended to demonstrate correct fan-out, not
claim an unmeasured maximum concurrency.

## 6. Reconnects, duplicates and delivery guarantees

Redis Pub/Sub cannot replay messages. Browser sleeps, network loss and instance
restarts can all cause missed notifications. Therefore an event is a prompt to
refresh state, not the authoritative state itself. On every connection, the client
**subscribes first, then fetches the current room snapshot**. On a game event it
fetches again. Repeating a fetch is harmless, and reconnection recovers missed changes.

The Game Service stores state changes and outbox records in one transaction. A
publisher sends outbox records to RabbitMQ/Kafka, waits for confirmation, and then
deletes them. A crash after publication but before deletion can duplicate an event.
The system does not promise exactly-once live delivery. Browser reconciliation is
idempotent, scoring checks whether the question was already scored under a room
lock, and analytics stores consumed event IDs before committing Kafka offsets.
Durable correctness is separate from best-effort live delivery.

## 7. Demonstrate replica failure and recover

Keep the host and player windows open while playing a room, then run:

```sh
docker compose stop api-gateway-2
```

Some streams may disconnect. The browser retries, Nginx uses the remaining gateway,
and state reconciliation restores the latest room state. A transient request error
can appear while the failed upstream is detected; it is not silently hidden. Resume:

```sh
docker compose start api-gateway-2
```

Similarly stop `notification-service-2` and verify clients reconnect via the healthy
gateway/notification pair, then start it again. With both replicas running, create
several player windows and inspect `X-Gateway-Instance`. Start a question and verify
that players attached through different instances receive its update without refresh.
Do not confuse an established stream's instance affinity with sticky load balancing.

Finally disconnect one player's network temporarily. Continue the game from the
host, reconnect the player, and confirm the screen shows the **current** state
rather than replaying obsolete question-start events. These experiments demonstrate
the actual guarantees: cross-instance broadcast, failure recovery and current-state
reconciliation, not zero message loss. Production also requires TLS, non-demo
credentials, private authenticated Redis/broker networks, observability and capacity
measurements.

### References

- [Spring MVC asynchronous requests and SSE](https://docs.spring.io/spring-framework/reference/web/webmvc/mvc-ann-async.html)
- [Redis Pub/Sub delivery semantics](https://redis.io/docs/latest/develop/pubsub/)
- [Nginx proxy buffering](https://nginx.org/en/docs/http/ngx_http_proxy_module.html#proxy_buffering)
- [OAuth 2.0 PKCE (RFC 7636)](https://www.rfc-editor.org/rfc/rfc7636)
