# RSocket Payload / Frame Architecture

Every RSocket message on the wire is a **frame**. A frame is a length-prefixed binary blob with this shape:

```
┌───────────┬───────────┬────────┬──────────────┬──────────────┐
│ Stream ID │ Frame Type│ Flags  │  Metadata    │     Data     │
│  (4 B)    │  (6 bits) │(10 b)  │  (optional)  │  (optional)  │
└───────────┴───────────┴────────┴──────────────┴──────────────┘
```

The two "user-visible" parts are:

- **Metadata** — control/routing info, *not* your business payload. In Spring's setup, the metadata carries the **route** (e.g. `"greet"`) plus its MIME type.
- **Data** — your actual business payload, encoded per the data MIME type (Spring defaults to JSON over WebSocket).

A `Payload` in the RSocket Java API is literally just `(metadata, data)` — two `ByteBuf`s. Everything `RSocketRequester` does ultimately produces `Payload` objects and ships them inside frames.

## Frame types you will see in this project

| Frame Type         | Direction        | Purpose                                            |
| ------------------ | ---------------- | -------------------------------------------------- |
| `SETUP`            | client → server  | Connection handshake: MIME types, keepalive, etc.  |
| `KEEPALIVE`        | both             | Heartbeats over an idle connection                 |
| `REQUEST_RESPONSE` | client → server  | Opens a one-in / one-out stream                    |
| `REQUEST_FNF`      | client → server  | Fire-and-forget — no reply expected                |
| `REQUEST_STREAM`   | client → server  | Opens a one-in / many-out stream                   |
| `REQUEST_CHANNEL`  | client → server  | Opens a many-in / many-out stream                  |
| `PAYLOAD`          | both             | Carries data; `N`/`C` flags = Next / Complete      |
| `REQUEST_N`        | both             | Backpressure: "send me N more PAYLOADs"            |
| `CANCEL`           | both             | Tear down a stream early                           |
| `ERROR`            | both             | Stream- or connection-level failure                |

## Walk-through: a single request-response call

When `DemoClient` runs:

```java
requester.route("greet")
         .data(new Message("client", "world"))
         .retrieveMono(Message.class);
```

three frames cross the wire (well, two — `SETUP` is per-connection):

**Frame 1 — SETUP (sent once when the connection opens)**

```
Stream ID:      0                    ← stream 0 is reserved for connection-level frames
Frame Type:     SETUP
Flags:          M (metadata present)
Metadata MIME:  "message/x.rsocket.composite-metadata.v0"
Data MIME:      "application/json"
Metadata:       (empty)
Data:           (empty)
```

This is the handshake. It tells the server "metadata will be composite-encoded, data will be JSON." Spring negotiates this for you.

**Frame 2 — REQUEST_RESPONSE**

```
Stream ID:    1                      ← new odd ID, picked by client
Frame Type:   REQUEST_RESPONSE
Flags:        M (metadata present)
Metadata:     [ route="greet" ]      ← composite metadata, one entry: the routing tag
Data:         {"origin":"client","text":"world","timestamp":"2026-05-24T..."}
```

**Frame 3 — PAYLOAD (the reply)**

```
Stream ID:    1                      ← same stream ID; that's how the client correlates
Frame Type:   PAYLOAD
Flags:        N | C                  ← Next AND Complete (one-and-done)
Metadata:     (empty)
Data:         {"origin":"server","text":"Hello, world! ...","timestamp":"..."}
```

The Stream ID stays the same — that's how the client matches the reply to its request.

## Walk-through: a stream with backpressure

For the `stream` call with `.take(5)`, the wire actually looks like:

```
Client                                              Server
  │── REQUEST_STREAM stream=3, initialN=256 ──────────▶│   "send me up to 256 to start"
  │◀────── PAYLOAD stream=3, flag=N ──────────────────│   tick #0
  │◀────── PAYLOAD stream=3, flag=N ──────────────────│   tick #1
  │◀────── PAYLOAD stream=3, flag=N ──────────────────│   tick #2
  │◀────── PAYLOAD stream=3, flag=N ──────────────────│   tick #3
  │◀────── PAYLOAD stream=3, flag=N ──────────────────│   tick #4
  │────── CANCEL stream=3 ───────────────────────────▶│   .take(5) triggered this
```

Two things to notice:

1. **`initialN`** is RSocket's backpressure baked into the protocol. The client tells the server "you may send up to N PAYLOAD frames; ask before more." When demand drops, the client sends a **`REQUEST_N`** frame to top it up. This is reactive-streams backpressure, but at the wire level — not just an in-JVM convention.

2. **`CANCEL`** is a real frame type. Your `.take(5)` didn't just stop reading locally — it told the server "stop producing." Without `.take(5)`, the server emits forever (until the connection drops).

## How a `Message` becomes bytes

```
   new Message("client", "world", Instant.now())          ← your domain object
              │
              │  Jackson (data MIME = application/json)
              ▼
   {"origin":"client","text":"world","timestamp":"..."}   ← UTF-8 bytes
              │
              │  packed as the Data section of a Payload
              ▼
   Payload(metadata=[route="greet"], data=<json bytes>)   ← RSocket abstraction
              │
              │  wrapped in a REQUEST_RESPONSE frame
              ▼
   [stream-id | type | flags | metadata | data]            ← RSocket frame
              │
              │  shipped as a WebSocket binary frame
              ▼
   [WS opcode 0x02 | length | <frame bytes>]               ← WebSocket frame
              │
              ▼
   TCP segment(s) over the socket
```

Each layer wraps the one above. The reverse path on the server unwraps each layer and finally hands `GreetingController.greet` a deserialized `Message`.

## See it on your machine

`application.yml` enables a frame-level logger:

```yaml
logging:
  level:
    io.rsocket.FrameLogger: DEBUG
```

Run server + client and you'll see lines like:

```
sending -> Frame => Stream ID: 1 Type: REQUEST_RESPONSE Flags: 0b100000000 ...
   Metadata: route=greet
   Data:     {"origin":"client","text":"world",...}
receiving -> Frame => Stream ID: 1 Type: PAYLOAD Flags: 0b001100000 ...
```

Flag bits decode to: bit 8 = `Metadata`, bit 6 = `Follows`, bit 5 = `Complete`, bit 4 = `Next`. Seeing `Complete | Next` together on a stream means "this is the last payload of that stream."

## Mental model — the six things to internalize

- **Stream** — a logical conversation, identified by Stream ID. Many streams multiplex onto one connection.
- **Frame** — one packet on a stream.
- **Payload** — the user-data-carrying frame, i.e. `(metadata, data)`.
- **Metadata** — routing / auth / tracing. *Not* business data.
- **Data** — your business object, serialized.
- **Backpressure** — real frames (`REQUEST_N`, `CANCEL`) flowing back from consumer to producer.

Once you see `REQUEST_N` and `CANCEL` appear in the FrameLogger output, reactive streams stops being an abstraction and becomes "oh, that's just a frame type."

## Experiment: watch backpressure in action

In `GreetingController.stream`, replace the body with:

```java
return Flux.range(0, 1_000_000)
           .delayElements(Duration.ofMillis(1))
           .map(i -> new Message("server", "tick " + i));
```

In `DemoClient`, replace the `.take(5)` with `.limitRate(4).take(20)`.

Watch the FrameLogger output: you'll see one `REQUEST_N` frame per ~4 payloads, then a final `CANCEL` when `take(20)` completes. That's the backpressure handshake in raw form.
