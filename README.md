# RSocket Demo — Learning Reactive Streams over WebSocket

[![build](https://github.com/kinghanzala/rsocket-demo/actions/workflows/build.yml/badge.svg)](https://github.com/kinghanzala/rsocket-demo/actions/workflows/build.yml)

A minimal Spring Boot project showing all four RSocket interaction models
running over a **WebSocket** transport, with a browser UI that visualizes
every frame on the wire in real time.

## What RSocket gives you

RSocket is a binary, message-driven protocol designed around the
[Reactive Streams](https://www.reactive-streams.org/) spec. Unlike HTTP, a
single connection supports four interaction patterns:

| Model               | Request shape       | Response shape       | Analogy                          |
| ------------------- | ------------------- | -------------------- | -------------------------------- |
| Request-Response    | one message         | one message          | HTTP GET                         |
| Fire-and-Forget     | one message         | none                 | UDP datagram                     |
| Request-Stream      | one message         | many messages        | server-sent events on steroids   |
| Request-Channel     | many messages       | many messages        | full-duplex bidirectional stream |

The transport (TCP, WebSocket, or in-process) is independent of these models —
this project uses WebSocket so it works through HTTP infra.

## Project layout

```
src/main/java/com/learn/rsocket/
  RSocketDemoApplication.java         # Spring Boot entrypoint
  model/Message.java                  # shared DTO (Java record)
  server/GreetingController.java      # one @MessageMapping per interaction model
  client/DemoClient.java              # scripted walk-through of all four models
  client/InteractiveClient.java       # REPL — pick a model and try it (recommended)
src/test/java/com/learn/rsocket/
  GreetingControllerTest.java         # StepVerifier tests over real WebSocket
docs/
  architecture.md                     # high-level component diagram
  payload-frames.md                   # frame anatomy + serialization stack
  learning-guide.md                   # what to watch in the logs, model by model
```

## Running it

You need JDK 17+ and Maven.

### Start the server

```sh
mvn spring-boot:run
```

The RSocket endpoint is mounted at `ws://localhost:8080/rsocket` (configured in
[application.yml](src/main/resources/application.yml)).

### Recommended: the interactive REPL

In another terminal, with the server still running:

```sh
mvn spring-boot:run -D"spring-boot.run.profiles=repl"
```

You'll get a menu:

```
Pick a model:
  1) Request-Response   (Mono in,  Mono out)
  2) Fire-and-Forget    (Mono in,  no reply)
  3) Request-Stream     (Mono in,  Flux out)   <- best for backpressure
  4) Request-Channel    (Flux in,  Flux out)   <- bidirectional
  q) Quit
>
```

Every publisher in this project is wrapped with `.log("...")`, and
`io.rsocket.FrameLogger` is at DEBUG. So as you interact, you see two streams
of log output:

- `[client.*]` / `[server.*]` — the Reactor lifecycle (`request(N)`, `onNext`, `cancel`, …)
- `[io.rsocket.FrameLogger]` — actual RSocket frames (`REQUEST_*`, `PAYLOAD`, `REQUEST_N`, `CANCEL`, …)

Reading both side-by-side is the whole point. See [docs/learning-guide.md](docs/learning-guide.md)
for a walk-through of what to look for in each model.

### Log files

Every run also writes its full log (including the frame-level DEBUG output) to disk:

| JVM                       | File                |
| ------------------------- | ------------------- |
| Server (default profile)  | `logs/server.log`   |
| REPL client (`repl`)      | `logs/repl.log`     |
| Scripted client (`client`)| `logs/client.log`   |

Spring Boot **appends** to these files across runs. To start fresh:

```powershell
Remove-Item logs\*.log
```

The files are plain text — open them in any editor, or grep them:

```powershell
# All RSocket frames the server saw
Select-String -Path logs\server.log -Pattern "FrameLogger"

# Every backpressure top-up the client sent on the stream demo
Select-String -Path logs\repl.log -Pattern "REQUEST_N"
```

### Alternative: scripted one-shot demo

If you just want to see the four models work end-to-end without typing:

```sh
mvn spring-boot:run -D"spring-boot.run.profiles=client"
```

The client is gated by `@Profile("client")` so it only runs under that profile.

You'll see output like:

```
=== 1. Request-Response ===
reply: Message[origin=server, text=Hello, world! ...]

=== 2. Fire-and-Forget ===
(no reply expected)

=== 3. Request-Stream (taking 5 ticks) ===
got: Message[origin=server, text=Tick #0 for stream-demo, ...]
got: Message[origin=server, text=Tick #1 for stream-demo, ...]
...

=== 4. Request-Channel (3 in, 3 out) ===
got: Message[origin=server, text=Received 'msg-0' from client, ...]
...
```

### Run the tests

```sh
mvn test
```

The tests boot the app on a random port and drive it through a real RSocket
client — no mocking — which is the right way to verify a reactive protocol.

## Running with Docker

A multi-stage [Dockerfile](Dockerfile) is included. It builds the project
inside a Maven+JDK image and ships only the JRE + fat jar (~110 MB final).

```sh
docker build -t rsocket-demo .
docker run --rm -p 8080:8080 rsocket-demo
```

Then open http://localhost:8080/ for the Frame Inspector UI.

## Deploying to Fly.io

The [fly.toml](fly.toml) is ready to go. One-time setup:

```sh
# 1. Install flyctl (https://fly.io/docs/hands-on/install-flyctl/)
# 2. Log in
flyctl auth login

# 3. Pick a globally-unique app name (edit `app = ...` in fly.toml first)

# 4. Register the app on Fly (does not deploy yet)
flyctl launch --copy-config --no-deploy

# 5. Ship it
flyctl deploy
```

Free-tier configuration: 1 shared CPU, 512 MB RAM, machine stops when idle and
auto-starts on the next connection (~3 s cold start). Adjust the `[[vm]]`
block in `fly.toml` if you need more.

## Where to go next

Read the docs in this order:

1. [docs/architecture.md](docs/architecture.md) — the two-JVM picture and the four interaction-model flows.
2. [docs/payload-frames.md](docs/payload-frames.md) — frame anatomy, frame types, how a `Message` becomes bytes.
3. [docs/learning-guide.md](docs/learning-guide.md) — what to watch in the logs as you drive the REPL, model by model. This is the hands-on part.

Then try the experiments at the end of [docs/learning-guide.md](docs/learning-guide.md):
swapping `Flux.interval` for a million-element range to feel backpressure,
introducing `Mono.error` to see an `ERROR` frame, switching the transport from
WebSocket to TCP without changing a line of business code.
