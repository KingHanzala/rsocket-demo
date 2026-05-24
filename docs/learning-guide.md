# Learning Guide — Reactive Streams via RSocket

This project is built around one idea: **Reactive Streams is a contract, and RSocket is a protocol that implements that contract end-to-end across a network.** Most tutorials teach the contract in one JVM. Here you can see it crossing the wire.

## Two log streams to read in parallel

When you run the REPL client, two things get logged side by side:

| Prefix                       | What it shows                                                          |
| ---------------------------- | ---------------------------------------------------------------------- |
| `io.rsocket.FrameLogger`     | Every RSocket frame on the wire (`REQUEST_*`, `PAYLOAD`, `REQUEST_N`, `CANCEL`, …) |
| `client.*` / `server.*`      | Reactor publisher lifecycle: `onSubscribe`, `request(N)`, `onNext`, `onComplete`, `cancel` |

**The point of this project is to read both streams together.** When you see a `request(N)` in a Reactor log on the client and a corresponding `REQUEST_N` frame on the wire a moment later, the abstraction collapses — they are the same event at two layers.

## Running it

```sh
# Terminal 1
mvn spring-boot:run

# Terminal 2
mvn spring-boot:run -D"spring-boot.run.profiles=repl"
```

The menu walks you through all four models.

## What to look for in each model

### 1) Request-Response — `Mono<Message>` → `Mono<Message>`

```
Wire:     REQUEST_RESPONSE ──▶
          ◀── PAYLOAD (Next|Complete)
Reactor:  onSubscribe → request(unbounded) → onNext → onComplete
```

- Only **one** PAYLOAD comes back, with both `Next` and `Complete` flags set.
- The client requests `unbounded` because a Mono is at most one element — backpressure is uninteresting here.
- This is the closest analog to HTTP, and a useful baseline.

### 2) Fire-and-Forget — `Mono<Message>` → no reply

```
Wire:     REQUEST_FNF ──▶
          (no response)
Reactor:  onSubscribe → onComplete   (immediately, before the server even runs)
```

- Notice **no PAYLOAD frame** comes back.
- The client's `onComplete` fires as soon as the frame is on the wire. The server runs in fire-and-forget mode — its work happens but the client never learns whether it succeeded.
- Use this for events where loss is acceptable: metrics, audit pings, "user typed something" signals.

### 3) Request-Stream — `Mono<Message>` → `Flux<Message>`

This is the one that teaches backpressure. Pick `prefetch=4, take=20` in the REPL.

```
Wire:     REQUEST_STREAM stream=N, initialN=4 ──▶
          ◀── PAYLOAD (Next)   x4
          REQUEST_N(4) ──▶                          ← client asks for more
          ◀── PAYLOAD (Next)   x4
          REQUEST_N(4) ──▶
          ...
          CANCEL stream=N ──▶                       ← .take(20) completes
Reactor:  request(4) → onNext x4 → request(4) → onNext x4 → ... → cancel
```

What's happening:

1. `.limitRate(4)` tells Reactor: "ask for 4, consume them, ask for 4 more." The client emits one `REQUEST_N(4)` frame per batch.
2. The server's `Flux.interval` is *cooperative* — it only emits when downstream asks. The `request(4)` lifecycle on `server.stream` matches the `REQUEST_N` frame from the client.
3. When `.take(20)` has seen 20 elements, it cancels — that's a real `CANCEL` frame, and the server's lifecycle shows `cancel` on `server.stream`.

**Try this:** remove `.take(20)`, set prefetch=1. You'll get a steady, deliberate drip — one tick, one `REQUEST_N`, one PAYLOAD, repeat. This is the wire-level shape of backpressure.

### 4) Request-Channel — `Flux<Message>` → `Flux<Message>`

The most interesting one. Both sides are streams over a **single** stream ID.

```
Wire:     REQUEST_CHANNEL stream=N, initialN=... ──▶
          ◀── PAYLOAD (Next)        (server reply for your first send)
          PAYLOAD (Next) ──▶         (you typed another line)
          ◀── PAYLOAD (Next)
          PAYLOAD (Complete) ──▶    (you typed /end)
          ◀── PAYLOAD (Complete)
Reactor:  client.channel.outbound: onNext, onNext, onComplete
          client.channel.inbound:  onNext, onNext, onComplete
          server.channel.inbound:  onNext, onNext, onComplete
          server.channel.outbound: onNext, onNext, onComplete
```

Notice four log categories — one for each direction at each end. They form a square:

```
   client.channel.outbound ──▶ server.channel.inbound
                                       │
                                       │ .map
                                       ▼
   client.channel.inbound  ◀── server.channel.outbound
```

That square is the channel. Lifecycle signals flow around it: when the client emits `onComplete` on its outbound side, the server sees `onComplete` on its inbound side and the chain completes.

## Reactor lifecycle reference

When you read `[client.stream] request(4)` or `[server.stream] onNext(...)`, here's what each signal means:

| Signal              | Meaning                                                              |
| ------------------- | -------------------------------------------------------------------- |
| `onSubscribe`       | A subscriber attached. Producer now has a `Subscription` handle.     |
| `request(N)`        | Subscriber asks for up to N more elements. `unbounded` = no limit.   |
| `onNext(x)`         | Producer emitted element `x`.                                        |
| `onComplete`        | Producer signaled "no more elements." Stream is done, successfully.  |
| `onError(e)`        | Producer signaled failure with throwable `e`. Stream is done, badly. |
| `cancel`            | Subscriber said "stop, I don't want more." Terminates the stream.    |

Every Reactive Streams compliant publisher obeys this contract. RSocket carries the same signals across the network:

| Reactor signal        | RSocket frame                              |
| --------------------- | ------------------------------------------ |
| `request(N)`          | `REQUEST_N` (initial N in the request frame, then top-ups) |
| `onNext`              | `PAYLOAD` with `Next` flag                 |
| `onComplete`          | `PAYLOAD` with `Complete` flag (often combined with `Next`) |
| `onError`             | `ERROR` frame                              |
| `cancel`              | `CANCEL` frame                             |

That table is the whole game. Once you can read either log and predict the other, you understand both.

## Recommended progression

1. **Run request-response 3 times.** Get comfortable spotting `REQUEST_RESPONSE` + `PAYLOAD(Next|Complete)` in the frame log.
2. **Run request-stream with `take=5, prefetch=256`** (the default). One big `initialN`, no top-ups, then `CANCEL`.
3. **Run request-stream with `take=20, prefetch=4`.** Now you see periodic `REQUEST_N(4)` frames — that's the backpressure feedback loop.
4. **Run request-channel with three sends and `/end`.** Watch the four log categories interleave. Notice that PAYLOAD frames go *both ways* on the same stream ID.
5. **Modify `GreetingController.stream`** to use `Flux.range(0, 1_000_000).delayElements(Duration.ofMillis(1))`. Convince yourself that one million elements never queue in memory — only `prefetch` at a time.
6. **Modify `GreetingController.greet`** to return `Mono.error(new IllegalStateException("nope"))` for some input. Watch the `ERROR` frame in the wire log and the `onError` signal on the client.

By step 6 you have seen every fundamental signal Reactive Streams defines, both in-process and on the wire.
