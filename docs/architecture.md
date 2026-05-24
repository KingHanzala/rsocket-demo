# High-level Architecture

Two JVMs, one WebSocket connection, RSocket frames flowing in both directions.

```
┌─────────────────────────────┐                      ┌─────────────────────────────┐
│  CLIENT JVM (profile=client)│                      │  SERVER JVM (default)       │
│                             │                      │                             │
│  DemoClient                 │                      │  GreetingController         │
│   └─ RSocketRequester       │                      │   ├─ @MessageMapping greet  │
│       .route("greet")       │                      │   ├─ @MessageMapping log    │
│       .data(Message)        │                      │   ├─ @MessageMapping stream │
│       .retrieveMono/Flux    │                      │   └─ @MessageMapping channel│
│            │                │                      │            ▲                │
│            ▼                │                      │            │                │
│  ┌──────────────────┐       │                      │     ┌──────────────────┐    │
│  │ RSocket protocol │       │                      │     │ RSocket protocol │    │
│  │ (Reactor-Netty)  │       │                      │     │ (Reactor-Netty)  │    │
│  └────────┬─────────┘       │                      │     └────────▲─────────┘    │
│           │                 │                      │              │              │
│  ┌────────▼─────────┐       │   ws://...:8080/     │     ┌────────┴─────────┐    │
│  │ WebSocket frames │◀──────┼──────rsocket─────────┼────▶│ WebSocket frames │    │
│  └──────────────────┘       │                      │     └──────────────────┘    │
└─────────────────────────────┘                      └─────────────────────────────┘
```

## Layers, top to bottom

| Layer              | What it does                                                          |
| ------------------ | --------------------------------------------------------------------- |
| Application code   | `@MessageMapping` handlers on the server; `RSocketRequester` on client|
| RSocket protocol   | Frames, stream IDs, backpressure (`REQUEST_N`), cancellation          |
| Transport          | WebSocket here — could be TCP or in-process without app changes       |

The routes (`greet`, `log`, `stream`, `channel`) are carried in the **metadata** of each request frame. The `Message` record is the **data**. Both travel inside RSocket payload frames, which travel inside WebSocket binary frames, which travel inside the TCP connection.

## The four interaction models

```
1) Request-Response                  2) Fire-and-Forget
   Client            Server             Client            Server
     │── REQUEST_RESPONSE ──▶│            │── REQUEST_FNF ───────▶│
     │                       │            │           (no reply)
     │◀── PAYLOAD (complete) │

3) Request-Stream                    4) Request-Channel
   Client            Server             Client            Server
     │── REQUEST_STREAM ────▶│            │── REQUEST_CHANNEL ───▶│
     │◀── PAYLOAD (next) ────│            │── PAYLOAD (next) ────▶│
     │◀── PAYLOAD (next) ────│            │◀── PAYLOAD (next) ────│
     │◀── PAYLOAD (next) ────│            │── PAYLOAD (next) ────▶│
     │── CANCEL ────────────▶│            │◀── PAYLOAD (next) ────│
                                          │── PAYLOAD (complete) ▶│
                                          │◀── PAYLOAD (complete) │
```

Each diagram shows the same physical WebSocket connection — the difference is which frame types appear and in which direction.
