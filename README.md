# ⚡ JS Reactive Stream & Backpressure Engine

![JavaScript](https://img.shields.io/badge/JavaScript-ES6%2B%20Vanilla-F7DF1E?style=for-the-badge&logo=javascript&logoColor=black)
![HTML5 Canvas](https://img.shields.io/badge/Visualization-HTML5%20Canvas-E34F26?style=for-the-badge&logo=html5&logoColor=white)
![Architecture](https://img.shields.io/badge/Architecture-Reactive%20Pipeline%20%2B%20Ring%20Buffer-22d3ee?style=for-the-badge)
![License](https://img.shields.io/badge/License-MIT-64748b?style=for-the-badge)

**A zero-dependency, pure ES6+ JavaScript reactive telemetry stream engine, bounded ring buffer, and rolling Z-score anomaly detector** engineered to process high-frequency streaming events without memory leaks, UI stalls, or external library bloat.

---

## 📑 Table of Contents

1. [Overview & Engineering Purpose](#-overview--engineering-purpose)
2. [Core JavaScript Internals & Architecture](#-core-javascript-internals--architecture)
3. [Stream Pipeline & Statistical Anomaly Math](#-stream-pipeline--statistical-anomaly-math)
4. [Interactive Fault, Burst & Backpressure Lab](#-interactive-fault-burst--backpressure-lab)
5. [Project Structure](#-project-structure)
6. [Getting Started](#-getting-started)
7. [Export Snapshot Schema](#-export-snapshot-schema)
8. [Author](#-author)

---

## 🎯 Overview & Engineering Purpose

Real-time telemetry dashboards frequently fail under load when raw sensor or event ticks are pushed directly into DOM updates or unbounded arrays. Over time, that causes **layout thrashing, rising heap memory, dropped frames, and noisy alerts**.

**JS Reactive Stream & Backpressure Engine** demonstrates how to build a clean, composable streaming architecture in plain ES6+ JavaScript:
* **Composable Observable Streams:** A custom `Observable` class with `.pipe()` chaining (`filterOp`, `mapOp`, `rollingZScoreOp`) using closures and subscriber sets.
* **Bounded Ring Buffer with Backpressure Tracking:** A fixed-capacity (`64` slots) `RingBuffer` that enforces FIFO eviction when capacity is reached and tracks every dropped/evicted sample under burst pressure.
* **Real-Time Rolling Z-Score Drift Detection:** Computes a sliding-window mean and standard deviation (with a minimum variance floor) to flag statistical outliers (`|z| >= 2.2`) in real time.
* **Decoupled `requestAnimationFrame` Canvas & DOM Renderer:** Decouples fast incoming stream ticks (`120ms` interval + bursts) from smooth visual rendering (`requestAnimationFrame`).

---

## 🏗️ Core JavaScript Internals & Architecture

```text
┌─────────────────────────────────────────────────────────────────────────┐
│                       1. EVENT PRODUCER LAYER                           │
│   • Continuous 120ms Telemetry Tick     • 50-Event Burst Injector       │
│   • Forced Drift Spike Generator        • Pause / Resume Stream Control │
└────────────────────────────────────┬────────────────────────────────────┘
                                     │ Push packets via subscriber Set
                                     ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                  2. COMPOSABLE REACTIVE PIPELINE (.pipe())              │
│   filterOp (type & NaN guard) ──▶ mapOp (normalize) ──▶ rollingZScoreOp │
└────────────────────────────────────┬────────────────────────────────────┘
                                     │ Enriched sample ({ seq, ts, value, zScore, is
