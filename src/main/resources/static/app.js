import { RSocketClient } from "./rsocket.js";

// ─── boot ──────────────────────────────────────────────────────────────────

const wsUrl = `${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/rsocket`;
const client = new RSocketClient(wsUrl);

const $ = (sel) => document.querySelector(sel);
const $$ = (sel) => Array.from(document.querySelectorAll(sel));

const connStatus = $("#conn-status");
const connText = $("#conn-text");
const framesEl = $("#frames");
const placeholder = $("#placeholder");
const lanesBody = $(".lanes-body");

let stats = { sent: 0, recv: 0, sentB: 0, recvB: 0 };
let activeStream = null;       // for stream/channel modes
let activeChannel = null;
let streamSeen = 0;            // count of NEXT frames in the current stream
let cancelOnTake = null;       // how many to take before cancelling

// ─── connect ───────────────────────────────────────────────────────────────

client.addEventListener("connected", () => {
  connStatus.classList.add("connected");
  connText.textContent = "connected";
});
client.addEventListener("disconnected", () => {
  connStatus.classList.remove("connected");
  connStatus.classList.add("error");
  connText.textContent = "disconnected";
});
client.addEventListener("error", () => {
  connStatus.classList.add("error");
  connText.textContent = "error";
});
client.addEventListener("frame", (e) => onFrame(e.detail));

client.connect().catch((err) => {
  console.error("connect failed", err);
});

// ─── mode switching ────────────────────────────────────────────────────────

const tabs = $$(".mode-tab");
const forms = $$(".mode-form");
for (const t of tabs) {
  t.addEventListener("click", () => {
    tabs.forEach(x => x.classList.toggle("active", x === t));
    const mode = t.dataset.mode;
    forms.forEach(f => f.classList.toggle("hidden", f.dataset.form !== mode));
  });
}

// ─── request-response ──────────────────────────────────────────────────────

$("#rr-send").addEventListener("click", async () => {
  const name = $("#rr-name").value || "world";
  try {
    const reply = await client.requestResponse("greet", makeMsg(name));
    console.log("reply", reply);
  } catch (e) {
    console.error(e);
  }
});
$("#rr-name").addEventListener("keydown", (e) => { if (e.key === "Enter") $("#rr-send").click(); });

// ─── fire-and-forget ───────────────────────────────────────────────────────

$("#fnf-send").addEventListener("click", () => {
  client.fireAndForget("log", makeMsg($("#fnf-text").value || "ping"));
});
$("#fnf-text").addEventListener("keydown", (e) => { if (e.key === "Enter") $("#fnf-send").click(); });

// ─── request-stream ────────────────────────────────────────────────────────

const streamStartBtn = $("#stream-start");
const streamCancelBtn = $("#stream-cancel");

streamStartBtn.addEventListener("click", () => {
  if (activeStream) return;
  const take = parseInt($("#stream-take").value, 10) || 10;
  const prefetch = parseInt($("#stream-prefetch").value, 10) || 4;
  streamSeen = 0;
  cancelOnTake = take;

  activeStream = client.requestStream("stream", makeMsg("stream-demo"), {
    initialN: prefetch,
    onNext: () => {
      streamSeen++;
      // mimic limitRate(N) credit top-ups: refill when ~75% consumed
      // we issue requestMore after every (lowTide) deliveries
      const lowTide = Math.max(1, Math.floor(prefetch * 0.75));
      if (streamSeen < cancelOnTake && (streamSeen % lowTide === 0)) {
        activeStream?.requestMore(lowTide);
      }
      if (streamSeen >= cancelOnTake) {
        activeStream?.cancel();
        finishStream();
      }
    },
    onComplete: finishStream,
    onError: finishStream,
  });
  streamStartBtn.disabled = true;
  streamCancelBtn.disabled = false;
});
streamCancelBtn.addEventListener("click", () => {
  if (!activeStream) return;
  activeStream.cancel();
  finishStream();
});
function finishStream() {
  activeStream = null;
  streamStartBtn.disabled = false;
  streamCancelBtn.disabled = true;
}

// ─── request-channel ───────────────────────────────────────────────────────

const channelOpenBtn = $("#channel-open");
const channelEndBtn = $("#channel-end");
const channelSendBtn = $("#channel-send");
const channelTextInput = $("#channel-text");
const channelState = $("#channel-state");

channelOpenBtn.addEventListener("click", () => {
  if (activeChannel) return;
  // RSocket REQUEST_CHANNEL needs a first payload — we send a hello marker
  activeChannel = client.requestChannel("channel", makeMsg("hello"), {
    initialN: 0x7FFFFFFF,
    onNext: () => {},
    onComplete: closeChannelUi,
    onError: closeChannelUi,
  });
  openChannelUi();
});

channelEndBtn.addEventListener("click", () => {
  if (!activeChannel) return;
  activeChannel.complete();
  closeChannelUi();
});
channelSendBtn.addEventListener("click", () => {
  if (!activeChannel) return;
  const txt = channelTextInput.value;
  if (!txt) return;
  activeChannel.send(makeMsg(txt));
  channelTextInput.value = "";
});
channelTextInput.addEventListener("keydown", (e) => {
  if (e.key === "Enter") channelSendBtn.click();
});

function openChannelUi() {
  channelState.textContent = "channel open";
  channelState.classList.add("open");
  channelOpenBtn.disabled = true;
  channelEndBtn.disabled = false;
  channelSendBtn.disabled = false;
  channelTextInput.disabled = false;
  channelTextInput.focus();
}
function closeChannelUi() {
  activeChannel = null;
  channelState.textContent = "channel closed";
  channelState.classList.remove("open");
  channelOpenBtn.disabled = false;
  channelEndBtn.disabled = true;
  channelSendBtn.disabled = true;
  channelTextInput.disabled = true;
}

// ─── filters & clear ───────────────────────────────────────────────────────

const filterKeepaliveEl = $("#filter-keepalive");
filterKeepaliveEl.addEventListener("change", () => {
  framesEl.parentElement.classList.toggle("hide-keepalive", filterKeepaliveEl.checked);
});
framesEl.parentElement.classList.add("hide-keepalive"); // default on

const autoscrollEl = $("#filter-autoscroll");

$("#clear-timeline").addEventListener("click", () => {
  framesEl.innerHTML = "";
  placeholder.classList.remove("hidden");
});

// ─── helpers ───────────────────────────────────────────────────────────────

function makeMsg(text) {
  return {
    origin: "browser",
    text,
    timestamp: new Date().toISOString(),
  };
}

function fmtTime(d) {
  const pad = (n, w = 2) => String(n).padStart(w, "0");
  return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}.${pad(d.getMilliseconds(), 3)}`;
}

// ─── frame rendering ───────────────────────────────────────────────────────

function onFrame({ direction, frame }) {
  placeholder.classList.add("hidden");

  // stats
  if (direction === "send") { stats.sent++; stats.sentB += frame.length; }
  else { stats.recv++; stats.recvB += frame.length; }
  $("#stat-sent").textContent = stats.sent;
  $("#stat-recv").textContent = stats.recv;
  $("#stat-sent-b").textContent = stats.sentB;
  $("#stat-recv-b").textContent = stats.recvB;
  $("#stat-open").textContent = client.streams.size;

  framesEl.appendChild(renderFrame(direction, frame));
  if (autoscrollEl.checked) lanesBody.scrollTop = lanesBody.scrollHeight;
}

function renderFrame(direction, f) {
  const row = document.createElement("div");
  row.className = `frame ${direction} ${f.typeName.toLowerCase()}`;
  if (f.type === 0x03) row.classList.add("keepalive");

  // timestamp
  const tsLeft = document.createElement("div");
  tsLeft.className = "ts";
  tsLeft.textContent = direction === "send" ? fmtTime(new Date()) : "";

  // arrow card
  const arrowCell = document.createElement("div");
  arrowCell.className = "arrow-cell";
  const arrow = document.createElement("div");
  arrow.className = "arrow";
  arrow.innerHTML = `
    <span class="type-chip ${f.typeName.toLowerCase()}">${f.typeName}</span>
    ${f.streamId !== 0 ? `<span class="stream-id">sid=${f.streamId}</span>` : ""}
    ${f.flagList.length ? f.flagList.map(fl => `<span class="flag-chip">${fl}</span>`).join("") : ""}
    <span class="info">${summarize(f)}</span>
  `;
  arrow.addEventListener("click", () => {
    row.classList.toggle("expanded");
  });
  arrowCell.appendChild(arrow);

  const tsRight = document.createElement("div");
  tsRight.className = "ts";
  tsRight.textContent = direction === "recv" ? fmtTime(new Date()) : "";

  // details panel (hidden until expanded)
  const details = document.createElement("div");
  details.className = "details";
  details.innerHTML = renderDetails(direction, f);

  row.appendChild(tsLeft);
  row.appendChild(arrowCell);
  row.appendChild(tsRight);
  row.appendChild(details);
  return row;
}

function summarize(f) {
  if (f.route) return `route=${f.route}` + (f.initialN != null ? ` · initialN=${fmtN(f.initialN)}` : "") + (f.json ? ` · ${preview(f.json)}` : "");
  if (f.json) return preview(f.json);
  if (f.requestN != null) return `n=${fmtN(f.requestN)}`;
  if (f.initialN != null) return `initialN=${fmtN(f.initialN)}`;
  if (f.summary) return f.summary;
  if (f.errorMessage) return f.errorMessage;
  return "";
}

function preview(obj) {
  if (obj == null) return "";
  const t = obj.text;
  if (t) return `"${t.length > 40 ? t.slice(0, 40) + "…" : t}"`;
  return JSON.stringify(obj).slice(0, 60);
}

function fmtN(n) {
  if (n === 0x7FFFFFFF) return "MAX_VALUE";
  return n;
}

function renderDetails(direction, f) {
  const lines = [];
  lines.push(`<span class="k">direction:</span> <span class="v">${direction === "send" ? "client → server" : "server → client"}</span>`);
  lines.push(`<span class="k">stream id:</span> <span class="v">${f.streamId}</span>`);
  lines.push(`<span class="k">frame type:</span> <span class="v">${f.typeName} (0x${f.type.toString(16).padStart(2, "0")})</span>`);
  lines.push(`<span class="k">flags:</span> <span class="v">${f.flagList.join(" | ") || "(none)"}</span>`);
  lines.push(`<span class="k">frame length:</span> <span class="v">${f.length} bytes</span>`);
  if (f.initialN != null) lines.push(`<span class="k">initialRequestN:</span> <span class="v">${fmtN(f.initialN)}</span>`);
  if (f.requestN != null) lines.push(`<span class="k">requestN:</span> <span class="v">${fmtN(f.requestN)}</span>`);
  if (f.route) lines.push(`<span class="k">route (metadata):</span> <span class="v">${f.route}</span>`);
  if (f.json) {
    lines.push(`<span class="k">data (decoded JSON):</span>`);
    lines.push(`<span class="v">${JSON.stringify(f.json, null, 2)}</span>`);
  }
  if (f.errorMessage) {
    lines.push(`<span class="k">error code:</span> <span class="v">0x${f.errorCode.toString(16)}</span>`);
    lines.push(`<span class="k">error message:</span> <span class="v">${f.errorMessage}</span>`);
  }
  if (f.dataHex) {
    lines.push(`<span class="k">data (hex):</span>`);
    lines.push(`<span class="hex">${f.dataHex}</span>`);
  }
  return lines.join("\n");
}
