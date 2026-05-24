// Minimal hand-rolled RSocket client over WebSocket.
//
// We intentionally do NOT use a library: the whole point of this app is to
// see every byte going on/off the wire. So we encode and decode frames
// ourselves and emit an event for each one.
//
// Wire transport: WebSocket binary messages, each carrying exactly one
// RSocket frame (no length prefix — WebSocket already provides framing).

export const FRAME = {
  RESERVED: 0x00,
  SETUP: 0x01,
  LEASE: 0x02,
  KEEPALIVE: 0x03,
  REQUEST_RESPONSE: 0x04,
  REQUEST_FNF: 0x05,
  REQUEST_STREAM: 0x06,
  REQUEST_CHANNEL: 0x07,
  REQUEST_N: 0x08,
  CANCEL: 0x09,
  PAYLOAD: 0x0A,
  ERROR: 0x0B,
  METADATA_PUSH: 0x0C,
  EXT: 0x3F,
};

export const FRAME_NAME = Object.fromEntries(
  Object.entries(FRAME).map(([k, v]) => [v, k])
);

export const FLAG = {
  METADATA: 0x100,
  FOLLOWS:  0x080,
  COMPLETE: 0x040,
  NEXT:     0x020,
  RESPOND:  0x080, // KEEPALIVE-specific
};

// well-known MIME types (high bit set in composite metadata)
const WKM_COMPOSITE = 0x7F;
const WKM_ROUTING   = 0x7E;

const enc = new TextEncoder();
const dec = new TextDecoder();

function u32(view, off, val) { view.setUint32(off, val >>> 0); }
function readU24(buf, off) {
  return (buf[off] << 16) | (buf[off + 1] << 8) | buf[off + 2];
}
function writeU24(buf, off, val) {
  buf[off]     = (val >>> 16) & 0xFF;
  buf[off + 1] = (val >>> 8)  & 0xFF;
  buf[off + 2] =  val         & 0xFF;
}

function encodeFrameHeader(streamId, type, flags) {
  const buf = new Uint8Array(6);
  const v = new DataView(buf.buffer);
  u32(v, 0, streamId);
  // 6 bits type + 10 bits flags packed big-endian
  const word = ((type & 0x3F) << 10) | (flags & 0x3FF);
  v.setUint16(4, word);
  return buf;
}

function concat(...parts) {
  let len = 0;
  for (const p of parts) len += p.length;
  const out = new Uint8Array(len);
  let off = 0;
  for (const p of parts) { out.set(p, off); off += p.length; }
  return out;
}

// Composite metadata: one entry with the well-known routing MIME.
// Layout:
//   [1 byte: 0x80 | wellKnownMimeId]
//   [3 bytes: payload length]
//   [routing tags: each prefixed by 1 byte length]
export function encodeRouteMetadata(route) {
  const routeBytes = enc.encode(route);
  // routing payload: [tagLen][tag]
  const routing = new Uint8Array(1 + routeBytes.length);
  routing[0] = routeBytes.length;
  routing.set(routeBytes, 1);
  // composite entry: mime + 3-byte length + payload
  const entry = new Uint8Array(1 + 3 + routing.length);
  entry[0] = 0x80 | WKM_ROUTING;
  writeU24(entry, 1, routing.length);
  entry.set(routing, 4);
  return entry;
}

// Body builders for each frame type.
// For request frames with both metadata and data, layout is:
//   [optional 4-byte initialN for REQUEST_STREAM/CHANNEL]
//   [3-byte metadata length] [metadata bytes]  (when METADATA flag set)
//   [data bytes]

function buildPayloadBody({ initialN, metadata, data }) {
  const parts = [];
  if (initialN !== undefined) {
    const n = new Uint8Array(4);
    new DataView(n.buffer).setUint32(0, initialN >>> 0);
    parts.push(n);
  }
  if (metadata && metadata.length > 0) {
    const len = new Uint8Array(3);
    writeU24(len, 0, metadata.length);
    parts.push(len);
    parts.push(metadata);
  }
  if (data && data.length > 0) parts.push(data);
  return concat(...parts);
}

function parsePayloadBody(buf, hasMetadata, hasInitialN) {
  let off = 0;
  let initialN = null;
  if (hasInitialN) {
    initialN = new DataView(buf.buffer, buf.byteOffset + off, 4).getUint32(0);
    off += 4;
  }
  let metadata = null;
  if (hasMetadata) {
    const len = readU24(buf, off); off += 3;
    metadata = buf.slice(off, off + len);
    off += len;
  }
  const data = buf.slice(off);
  return { initialN, metadata, data };
}

// Decode the routing tag(s) out of composite metadata. Best-effort —
// we only parse the routing entry, which is the only one we care about here.
function decodeRoute(metadata) {
  if (!metadata || metadata.length < 5) return null;
  let off = 0;
  while (off < metadata.length) {
    const mimeByte = metadata[off++];
    let mimeName;
    if (mimeByte & 0x80) {
      const id = mimeByte & 0x7F;
      mimeName = id === WKM_ROUTING ? "routing" : `wk:${id}`;
    } else {
      const len = mimeByte & 0x7F;
      mimeName = dec.decode(metadata.slice(off, off + len));
      off += len;
    }
    const payloadLen = readU24(metadata, off); off += 3;
    const payload = metadata.slice(off, off + payloadLen);
    off += payloadLen;
    if (mimeName === "routing") {
      // [tagLen][tag][tagLen][tag]...
      let p = 0;
      const tags = [];
      while (p < payload.length) {
        const tl = payload[p++];
        tags.push(dec.decode(payload.slice(p, p + tl)));
        p += tl;
      }
      return tags.join("/");
    }
  }
  return null;
}

function tryDecodeJson(data) {
  if (!data || data.length === 0) return null;
  try {
    return JSON.parse(dec.decode(data));
  } catch {
    return null;
  }
}

function hexPreview(bytes, max = 64) {
  const slice = bytes.slice(0, max);
  const hex = Array.from(slice, b => b.toString(16).padStart(2, "0")).join(" ");
  return bytes.length > max ? hex + " …" : hex;
}

function flagsToList(flags, frameType) {
  const out = [];
  if (flags & FLAG.METADATA) out.push("METADATA");
  if (frameType === FRAME.PAYLOAD) {
    if (flags & FLAG.NEXT) out.push("NEXT");
    if (flags & FLAG.COMPLETE) out.push("COMPLETE");
  } else if (frameType === FRAME.KEEPALIVE) {
    if (flags & FLAG.RESPOND) out.push("RESPOND");
  } else {
    if (flags & FLAG.FOLLOWS) out.push("FOLLOWS");
    if (flags & FLAG.COMPLETE) out.push("COMPLETE");
  }
  return out;
}

// Decode one received frame into a structured event.
export function decodeFrame(bytes) {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const streamId = view.getUint32(0);
  const word = view.getUint16(4);
  const type = (word >>> 10) & 0x3F;
  const flags = word & 0x3FF;
  const body = bytes.slice(6);

  const out = {
    streamId, type, flags,
    typeName: FRAME_NAME[type] || `UNKNOWN_${type}`,
    flagList: flagsToList(flags, type),
    bytes,
    length: bytes.length,
  };

  // Decide whether COMPLETE-only PAYLOAD should display as "COMPLETE"
  if (type === FRAME.PAYLOAD && (flags & FLAG.COMPLETE) && !(flags & FLAG.NEXT)) {
    out.typeName = "COMPLETE";
  }

  if (type === FRAME.SETUP) {
    // not fully parsed — we don't need it for display
    out.summary = "handshake";
  } else if (type === FRAME.REQUEST_RESPONSE || type === FRAME.REQUEST_FNF || type === FRAME.PAYLOAD) {
    const parsed = parsePayloadBody(body, !!(flags & FLAG.METADATA), false);
    out.route = decodeRoute(parsed.metadata);
    out.json = tryDecodeJson(parsed.data);
    out.dataHex = hexPreview(parsed.data);
  } else if (type === FRAME.REQUEST_STREAM || type === FRAME.REQUEST_CHANNEL) {
    const parsed = parsePayloadBody(body, !!(flags & FLAG.METADATA), true);
    out.initialN = parsed.initialN;
    out.route = decodeRoute(parsed.metadata);
    out.json = tryDecodeJson(parsed.data);
    out.dataHex = hexPreview(parsed.data);
  } else if (type === FRAME.REQUEST_N) {
    out.requestN = new DataView(body.buffer, body.byteOffset, 4).getUint32(0);
  } else if (type === FRAME.KEEPALIVE) {
    out.summary = (flags & FLAG.RESPOND) ? "ping" : "pong";
  } else if (type === FRAME.ERROR) {
    const errCode = new DataView(body.buffer, body.byteOffset, 4).getUint32(0);
    const msg = dec.decode(body.slice(4));
    out.errorCode = errCode;
    out.errorMessage = msg;
  }
  return out;
}

// ─── client class ──────────────────────────────────────────────────────────

export class RSocketClient extends EventTarget {
  constructor(url) {
    super();
    this.url = url;
    this.ws = null;
    this.nextStreamId = 1; // client uses odd stream IDs
    this.streams = new Map(); // streamId -> { onNext, onComplete, onError, kind }
  }

  connect() {
    return new Promise((resolve, reject) => {
      const ws = new WebSocket(this.url);
      ws.binaryType = "arraybuffer";
      this.ws = ws;

      ws.onopen = () => {
        // SETUP: version 1.0, keepalive 20s, max-lifetime 90s,
        // metadata MIME = composite, data MIME = JSON.
        const metadataMime = "message/x.rsocket.composite-metadata.v0";
        const dataMime = "application/json";
        const mm = enc.encode(metadataMime);
        const dm = enc.encode(dataMime);

        const body = new Uint8Array(
          2 + 2 +     // major + minor version
          4 + 4 +     // keepalive + lifetime
          1 + mm.length +
          1 + dm.length
        );
        const v = new DataView(body.buffer);
        v.setUint16(0, 1);     // major
        v.setUint16(2, 0);     // minor
        v.setUint32(4, 20000); // keepalive ms
        v.setUint32(8, 90000); // max lifetime ms
        let off = 12;
        body[off++] = mm.length; body.set(mm, off); off += mm.length;
        body[off++] = dm.length; body.set(dm, off); off += dm.length;

        const frame = concat(encodeFrameHeader(0, FRAME.SETUP, 0), body);
        this._sendRaw(frame);

        // periodic keepalive (RESPOND flag, last-received pos = 0).
        // Without this the server kills idle connections after maxLifetime.
        this._keepaliveTimer = setInterval(() => {
          if (ws.readyState !== WebSocket.OPEN) return;
          const hdr = encodeFrameHeader(0, FRAME.KEEPALIVE, FLAG.RESPOND);
          const body = new Uint8Array(8); // last received position
          this._sendRaw(concat(hdr, body));
        }, 20000);

        this._dispatch("connected");
        resolve();
      };

      ws.onmessage = (e) => {
        const bytes = new Uint8Array(e.data);
        const frame = decodeFrame(bytes);
        this._dispatch("frame", { direction: "recv", frame });
        this._handleIncoming(frame);
      };

      ws.onerror = (e) => {
        this._dispatch("error", e);
        reject(e);
      };

      ws.onclose = () => {
        if (this._keepaliveTimer) clearInterval(this._keepaliveTimer);
        this._dispatch("disconnected");
      };
    });
  }

  _sendRaw(bytes) {
    this.ws.send(bytes);
    const frame = decodeFrame(bytes);
    this._dispatch("frame", { direction: "send", frame });
  }

  _dispatch(name, detail) {
    this.dispatchEvent(new CustomEvent(name, { detail }));
  }

  _handleIncoming(f) {
    if (f.type === FRAME.KEEPALIVE && (f.flags & FLAG.RESPOND)) {
      // reply with a non-respond keepalive on stream 0
      const reply = encodeFrameHeader(0, FRAME.KEEPALIVE, 0);
      const body = new Uint8Array(8); // last-received position = 0
      this._sendRaw(concat(reply, body));
      return;
    }
    const handler = this.streams.get(f.streamId);
    if (!handler) return;

    if (f.type === FRAME.PAYLOAD) {
      if (f.flags & FLAG.NEXT) handler.onNext?.(f);
      if (f.flags & FLAG.COMPLETE) {
        handler.onComplete?.();
        this.streams.delete(f.streamId);
      }
    } else if (f.type === FRAME.ERROR) {
      handler.onError?.(f);
      this.streams.delete(f.streamId);
    } else if (f.type === FRAME.REQUEST_N) {
      handler.onRequestN?.(f.requestN);
    } else if (f.type === FRAME.CANCEL) {
      handler.onCancel?.();
      this.streams.delete(f.streamId);
    }
  }

  _allocStreamId() {
    const id = this.nextStreamId;
    this.nextStreamId += 2;
    return id;
  }

  // ── public API ────────────────────────────────────────────────

  requestResponse(route, dataObj) {
    return new Promise((resolve, reject) => {
      const sid = this._allocStreamId();
      this.streams.set(sid, {
        kind: "rr",
        onNext: (f) => resolve(f.json ?? f),
        onError: (f) => reject(new Error(f.errorMessage || "error")),
      });
      const body = buildPayloadBody({
        metadata: encodeRouteMetadata(route),
        data: enc.encode(JSON.stringify(dataObj)),
      });
      const flags = FLAG.METADATA;
      this._sendRaw(concat(encodeFrameHeader(sid, FRAME.REQUEST_RESPONSE, flags), body));
    });
  }

  fireAndForget(route, dataObj) {
    const sid = this._allocStreamId();
    const body = buildPayloadBody({
      metadata: encodeRouteMetadata(route),
      data: enc.encode(JSON.stringify(dataObj)),
    });
    this._sendRaw(concat(encodeFrameHeader(sid, FRAME.REQUEST_FNF, FLAG.METADATA), body));
  }

  // returns { onNext, onComplete, onError, cancel } — caller sets the handlers
  requestStream(route, dataObj, { initialN, onNext, onComplete, onError }) {
    const sid = this._allocStreamId();
    const remaining = { n: initialN };
    this.streams.set(sid, {
      kind: "stream",
      onNext: (f) => onNext?.(f),
      onComplete: () => onComplete?.(),
      onError: (f) => onError?.(f),
    });
    const body = buildPayloadBody({
      initialN,
      metadata: encodeRouteMetadata(route),
      data: enc.encode(JSON.stringify(dataObj)),
    });
    this._sendRaw(concat(encodeFrameHeader(sid, FRAME.REQUEST_STREAM, FLAG.METADATA), body));
    return {
      streamId: sid,
      cancel: () => {
        if (!this.streams.has(sid)) return;
        this._sendRaw(encodeFrameHeader(sid, FRAME.CANCEL, 0));
        this.streams.delete(sid);
      },
      requestMore: (n) => {
        if (!this.streams.has(sid)) return;
        const body = new Uint8Array(4);
        new DataView(body.buffer).setUint32(0, n >>> 0);
        this._sendRaw(concat(encodeFrameHeader(sid, FRAME.REQUEST_N, 0), body));
      },
    };
  }

  // Channel: caller gets send/end functions and registers inbound handlers.
  // First message is required (carried in the REQUEST_CHANNEL frame itself).
  requestChannel(route, firstMessage, { onNext, onComplete, onError, initialN = 0x7FFFFFFF }) {
    const sid = this._allocStreamId();
    this.streams.set(sid, {
      kind: "channel",
      onNext: (f) => onNext?.(f),
      onComplete: () => onComplete?.(),
      onError: (f) => onError?.(f),
    });
    const body = buildPayloadBody({
      initialN,
      metadata: encodeRouteMetadata(route),
      data: enc.encode(JSON.stringify(firstMessage)),
    });
    this._sendRaw(concat(encodeFrameHeader(sid, FRAME.REQUEST_CHANNEL, FLAG.METADATA), body));
    return {
      streamId: sid,
      send: (msg) => {
        if (!this.streams.has(sid)) return;
        const body = buildPayloadBody({ data: enc.encode(JSON.stringify(msg)) });
        this._sendRaw(concat(encodeFrameHeader(sid, FRAME.PAYLOAD, FLAG.NEXT), body));
      },
      complete: () => {
        if (!this.streams.has(sid)) return;
        this._sendRaw(encodeFrameHeader(sid, FRAME.PAYLOAD, FLAG.COMPLETE));
      },
      cancel: () => {
        if (!this.streams.has(sid)) return;
        this._sendRaw(encodeFrameHeader(sid, FRAME.CANCEL, 0));
        this.streams.delete(sid);
      },
    };
  }
}
