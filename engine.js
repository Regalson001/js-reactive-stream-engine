/**
 * Custom ES6+ Reactive Stream, Bounded Ring Buffer & Rolling Z-Score Engine
 */

class Observable {
  constructor(subscribeFn) {
    this._subscribe = subscribeFn;
  }

  subscribe(observerOrNext) {
    const observer =
      typeof observerOrNext === "function"
        ? { next: observerOrNext, error: () => {}, complete: () => {} }
        : { next: () => {}, error: () => {}, complete: () => {}, ...observerOrNext };
    return this._subscribe(observer);
  }

  pipe(...operators) {
    return operators.reduce((stream, op) => op(stream), this);
  }
}

// Pure Functional Stream Operators
const mapOp = (fn) => (source$) =>
  new Observable((observer) =>
    source$.subscribe({
      next: (val) => observer.next(fn(val)),
      error: (err) => observer.error(err),
      complete: () => observer.complete(),
    })
  );

const filterOp = (predicate) => (source$) =>
  new Observable((observer) =>
    source$.subscribe({
      next: (val) => {
        if (predicate(val)) observer.next(val);
      },
      error: (err) => observer.error(err),
      complete: () => observer.complete(),
    })
  );

const rollingZScoreOp = (windowSize = 16, threshold = 2.2) => (source$) => {
  const window = [];
  return new Observable((observer) =>
    source$.subscribe({
      next: (sample) => {
        const x = sample.value;
        let zScore = 0;

        if (window.length >= 4) {
          const mean = window.reduce((a, b) => a + b, 0) / window.length;
          const variance = window.reduce((acc, v) => acc + (v - mean) ** 2, 0) / window.length;
          const stdDev = Math.max(Math.sqrt(variance), 0.4);
          zScore = Number(((x - mean) / stdDev).toFixed(2));
        }

        window.push(x);
        if (window.length > windowSize) window.shift();

        observer.next({
          ...sample,
          zScore,
          isAnomaly: Math.abs(zScore) >= threshold,
        });
      },
      error: (err) => observer.error(err),
      complete: () => observer.complete(),
    })
  );
};

// O(1)-style Bounded Circular Ring Buffer with Backpressure Tracking
class RingBuffer {
  constructor(capacity = 64) {
    this.capacity = capacity;
    this.items = [];
    this.droppedCount = 0;
  }

  push(item, maxQueueBeforeDrop = 64) {
    if (this.items.length >= maxQueueBeforeDrop) {
      this.droppedCount += 1;
      this.items.shift(); // Evict oldest under backpressure
    }
    this.items.push(item);
    if (this.items.length > this.capacity) {
      this.items.shift();
    }
  }

  snapshot() {
    return [...this.items];
  }
}

// --- Application Runtime ---
const ring = new RingBuffer(64);
const logHistory = [];
let running = true;
let seq = 0;
let ticksInSecond = 0;
let anomalyTotal = 0;
let forcedSpikeTicks = 0;

// Subject-like push emitter driving the reactive pipeline
const subscribers = new Set();
const telemetrySource$ = new Observable((observer) => {
  subscribers.add(observer);
  return () => subscribers.delete(observer);
});

function emitSample(overrideValue = null) {
  if (!running && overrideValue === null) return;
  seq += 1;
  ticksInSecond += 1;

  let value;
  if (overrideValue !== null) {
    value = overrideValue;
  } else if (forcedSpikeTicks > 0) {
    forcedSpikeTicks -= 1;
    value = 62 + Math.random() * 14;
  } else {
    // Baseline sinusoidal + stochastic telemetry signal around 50
    const wave = Math.sin(seq * 0.22) * 3.2;
    const jitter = (Math.random() - 0.5) * 1.4;
    value = Number((50 + wave + jitter).toFixed(2));
  }

  const packet = { seq, ts: Date.now(), value };
  subscribers.forEach((obs) => obs.next(packet));
}

// Compose pipeline using .pipe()
telemetrySource$
  .pipe(
    filterOp((pkt) => typeof pkt.value === "number" && !Number.isNaN(pkt.value)),
    mapOp((pkt) => ({ ...pkt, normalized: Number(pkt.value.toFixed(2)) })),
    rollingZScoreOp(16, 2.2)
  )
  .subscribe((enriched) => {
    ring.push(enriched, 64);
    if (enriched.isAnomaly) {
      anomalyTotal += 1;
      prependLog(
        `#${enriched.seq} ANOMALY val=${enriched.value} z=${enriched.zScore >= 0 ? "+" : ""}${enriched.zScore}`,
        "anomaly"
      );
    } else if (enriched.seq % 8 === 0) {
      prependLog(`#${enriched.seq} ok val=${enriched.value} z=${enriched.zScore}`, "");
    }
  });

function prependLog(text, cls) {
  logHistory.unshift({ text, cls, time: new Date().toLocaleTimeString() });
  if (logHistory.length > 60) logHistory.pop();
}

// --- Canvas & DOM Rendering ---
const canvas = document.getElementById("scope-canvas");
const ctx = canvas.getContext("2d");

function renderCanvas(samples) {
  const w = canvas.width;
  const h = canvas.height;
  ctx.clearRect(0, 0, w, h);

  // Subtle horizontal grid
  ctx.strokeStyle = "#162238";
  ctx.lineWidth = 1;
  for (let y = 35; y < h; y += 45) {
    ctx.beginPath();
    ctx.moveTo(0, y);
    ctx.lineTo(w, y);
    ctx.stroke();
  }

  if (samples.length < 2) return;

  const minV = Math.min(...samples.map((s) => s.value), 40);
  const maxV = Math.max(...samples.map((s) => s.value), 60);
  const span = Math.max(maxV - minV, 1);

  ctx.beginPath();
  ctx.strokeStyle = "#22d3ee";
  ctx.lineWidth = 2;

  samples.forEach((s, i) => {
    const x = (i / (ring.capacity - 1)) * (w - 24) + 12;
    const y = h - 18 - ((s.value - minV) / span) * (h - 36);
    if (i === 0) ctx.moveTo(x, y);
    else ctx.lineTo(x, y);
  });
  ctx.stroke();

  // Highlight anomaly points
  samples.forEach((s, i) => {
    if (!s.isAnomaly) return;
    const x = (i / (ring.capacity - 1)) * (w - 24) + 12;
    const y = h - 18 - ((s.value - minV) / span) * (h - 36);
    ctx.fillStyle = "#f43f5e";
    ctx.beginPath();
    ctx.arc(x, y, 4.5, 0, Math.PI * 2);
    ctx.fill();
  });
}

function renderRingGrid(samples) {
  const grid = document.getElementById("ring-grid");
  const slots = [];
  for (let i = 0; i < ring.capacity; i++) {
    const s = samples[i];
    if (!s) {
      slots.push(`<div class="slot" title="Empty slot ${i + 1}"></div>`);
    } else if (s.isAnomaly) {
      slots.push(`<div class="slot anomaly" title="#${s.seq}: ${s.value} (z=${s.zScore})"></div>`);
    } else {
      slots.push(`<div class="slot filled" title="#${s.seq}: ${s.value}"></div>`);
    }
  }
  grid.innerHTML = slots.join("");
}

function renderLog() {
  const el = document.getElementById("event-log");
  el.innerHTML = logHistory
    .slice(0, 35)
    .map((item) => `<div class="log-entry ${item.cls}">[${item.time}] ${item.text}</div>`)
    .join("");
}

function uiLoop() {
  const snap = ring.snapshot();
  document.getElementById("m-buf").textContent = `${snap.length} / ${ring.capacity}`;
  document.getElementById("m-dropped").textContent = ring.droppedCount;
  document.getElementById("m-anomalies").textContent = anomalyTotal;
  renderCanvas(snap);
  renderRingGrid(snap);
  renderLog();
  requestAnimationFrame(uiLoop);
}

// --- Event Controls ---
document.getElementById("btn-toggle").addEventListener("click", (e) => {
  running = !running;
  e.target.textContent = running ? "Pause Stream" : "Resume Stream";
  const pill = document.getElementById("stream-state");
  pill.textContent = running ? "STREAMING" : "PAUSED";
  pill.className = `pill ${running ? "ok" : "paused"}`;
});

document.getElementById("btn-burst").addEventListener("click", () => {
  for (let i = 0; i < 50; i++) {
    emitSample(48 + Math.random() * 4);
  }
  prependLog("Injected 50-event burst into ring buffer", "bp");
});

document.getElementById("btn-spike").addEventListener("click", () => {
  forcedSpikeTicks = 6;
  prependLog("Injected 6-tick thermal/metric drift spike", "anomaly");
});

document.getElementById("btn-export").addEventListener("click", () => {
  const blob = new Blob(
    [JSON.stringify({ exportedAt: new Date().toISOString(), ring: ring.snapshot(), logs: logHistory }, null, 2)],
    { type: "application/json" }
  );
  const a = document.createElement("a");
  a.href = URL.createObjectURL(blob);
  a.download = "js-reactive-stream-snapshot.json";
  a.click();
});

// Start continuous stream & 1s throughput counter
setInterval(() => emitSample(), 120);
setInterval(() => {
  document.getElementById("m-rate").textContent = ticksInSecond;
  ticksInSecond = 0;
}, 1000);
requestAnimationFrame(uiLoop);
