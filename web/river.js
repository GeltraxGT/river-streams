"use strict";
/*
 * River Streams demo — labelled in-browser SIMULATION (not a live connection).
 * Mirrors the protocol rules from CONTRACT.md:
 *  - Credits: 1 credit = 1 DATA frame; sender never sends without credit.
 *    Consumer returns one credit per frame it drains.
 *  - Degradation: quality levels 0..3, sampling divisors [1, 2, 4, 8];
 *    observe(queue, capacity) steps one level worse above 75% full and one
 *    level better below 25% full; should_send(seq) iff seq % divisor === 0.
 *    Sampled-out frames count as dropped/degraded and consume no credit.
 *  - Tributary merge: smooth weighted round-robin (North 3 : East 2 : West 1),
 *    so every enabled tributary is served within a bounded number of picks.
 */
(function () {
  var DIVISORS = [1, 2, 4, 8];
  var QUALITY_NAMES = ["full resolution", "half resolution",
                       "quarter resolution", "eighth resolution"];
  var CAPACITY = 12;          // receiver queue capacity (frames)
  var INITIAL_CREDITS = 12;   // == capacity, so the queue can never overflow
  var PRODUCE_PER_TICK = 5;   // producer attempts per tick
  var TICK_MS = 500;
  var BURST_FRAMES = 30;

  var reducedMotion = window.matchMedia("(prefers-reduced-motion: reduce)").matches;

  function DegradationController() { this.level = 0; }
  DegradationController.prototype.divisor = function () { return DIVISORS[this.level]; };
  DegradationController.prototype.observe = function (depth, capacity) {
    if (depth > capacity * 0.75 && this.level < 3) { this.level += 1; }
    else if (depth < capacity * 0.25 && this.level > 0) { this.level -= 1; }
    return this.level;
  };
  DegradationController.prototype.shouldSend = function (seq) {
    return seq % this.divisor() === 0;
  };

  var tributaries = [
    { id: "north", name: "North", weight: 3, seq: 0, current: 0, enabled: true },
    { id: "east",  name: "East",  weight: 2, seq: 0, current: 0, enabled: true },
    { id: "west",  name: "West",  weight: 1, seq: 0, current: 0, enabled: true }
  ];

  // Smooth weighted round-robin over enabled tributaries (no starvation).
  function pickTributary() {
    var enabled = tributaries.filter(function (t) { return t.enabled; });
    if (!enabled.length) { return null; }
    var total = enabled.reduce(function (s, t) { return s + t.weight; }, 0);
    var best = null;
    enabled.forEach(function (t) {
      t.current += t.weight;
      if (!best || t.current > best.current) { best = t; }
    });
    best.current -= total;
    return best;
  }

  var state;
  function resetState() {
    state = {
      queue: [],               // frames waiting at the consumer: {trib, seq}
      credits: INITIAL_CREDITS,
      degradation: new DegradationController(),
      delivered: 0, dropped: 0, blocked: 0,
      paused: false, particles: []
    };
    tributaries.forEach(function (t) { t.seq = 0; t.current = 0; });
  }
  resetState();

  var els = {};
  ["loading", "river-canvas", "status-text", "consumer-speed",
   "consumer-speed-value", "burst-btn", "pause-btn", "reset-btn",
   "quality-indicator", "queue-depth", "queue-capacity", "credits-available",
   "delivered-count", "dropped-count", "blocked-count",
   "trib-north", "trib-east", "trib-west"].forEach(function (id) {
    els[id] = document.getElementById(id);
  });
  var ctx = els["river-canvas"].getContext("2d");

  function consumerSpeed() { return parseInt(els["consumer-speed"].value, 10); }

  // One producer attempt through merge -> degradation -> credit gate.
  function produceAttempt() {
    var trib = pickTributary();
    if (!trib) { return; }
    var seq = trib.seq;
    trib.seq += 1;
    if (!state.degradation.shouldSend(seq)) {
      state.dropped += 1;            // degraded away; no credit consumed
      return;
    }
    if (state.credits <= 0) {
      state.blocked += 1;            // producer waits for credit (slot lost in sim)
      return;
    }
    state.credits -= 1;
    state.queue.push({ trib: trib.name, seq: seq });
  }

  function tick() {
    if (state.paused) { return; }
    var before = state.degradation.level;
    for (var i = 0; i < PRODUCE_PER_TICK; i += 1) { produceAttempt(); }
    // Observe at peak depth (after producing, before draining): one
    // degradation step per tick, per the contract ladder.
    state.degradation.observe(state.queue.length, CAPACITY);
    var drain = Math.min(consumerSpeed(), state.queue.length);
    for (var j = 0; j < drain; j += 1) {
      var frame = state.queue.shift();
      state.delivered += 1;
      state.credits += 1;            // consumer returns the credit
      if (!reducedMotion) {
        state.particles.push({ x: 0.66, y: 0.35 + Math.random() * 0.3,
                               label: frame.trib[0] });
      }
    }
    if (state.degradation.level !== before) {
      setStatus("quality stepped " +
        (state.degradation.level > before ? "down" : "up") + " to level " +
        state.degradation.level + " (" + QUALITY_NAMES[state.degradation.level] +
        ", divisor ÷" + state.degradation.divisor() + ") at queue depth " +
        state.queue.length + "/" + CAPACITY + ".");
    }
    render();
  }

  function setStatus(message) {
    els["status-text"].textContent = "Status: " + message;
  }

  function renderStats() {
    var d = state.degradation;
    els["quality-indicator"].textContent =
      "Level " + d.level + " — " + QUALITY_NAMES[d.level] +
      " (sampling divisor ÷" + d.divisor() + ")";
    els["queue-depth"].textContent = String(state.queue.length);
    els["queue-capacity"].textContent = String(CAPACITY);
    els["credits-available"].textContent = String(state.credits);
    els["delivered-count"].textContent = String(state.delivered);
    els["dropped-count"].textContent = String(state.dropped);
    els["blocked-count"].textContent = String(state.blocked);
    els["consumer-speed-value"].textContent = consumerSpeed() + " per tick";
  }

  function draw() {
    var w = els["river-canvas"].width, h = els["river-canvas"].height;
    ctx.clearRect(0, 0, w, h);
    ctx.font = "600 15px system-ui, sans-serif";
    ctx.fillStyle = "#16211c";

    // Tributary streams (left) merging into the reservoir.
    var rows = [0.22, 0.5, 0.78];
    tributaries.forEach(function (t, i) {
      var y = h * rows[i];
      ctx.strokeStyle = t.enabled ? "#17617a" : "#9aa79e";
      ctx.lineWidth = t.enabled ? 4 + t.weight * 3 : 2;
      ctx.setLineDash(t.enabled ? [] : [6, 6]);
      ctx.beginPath();
      ctx.moveTo(10, y);
      ctx.bezierCurveTo(w * 0.22, y, w * 0.3, h * 0.5, w * 0.42, h * 0.5);
      ctx.stroke();
      ctx.setLineDash([]);
      ctx.fillStyle = "#16211c";
      ctx.fillText(t.name + (t.enabled ? "" : " (off)"), 14, y - 14);
    });

    // Reservoir: level = queue depth / capacity, with a text label.
    var rx = w * 0.42, rw = w * 0.2, top = h * 0.16, bottom = h * 0.84;
    ctx.strokeStyle = "#0d3d4f"; ctx.lineWidth = 2;
    ctx.strokeRect(rx, top, rw, bottom - top);
    var fillH = (bottom - top) * (state.queue.length / CAPACITY);
    ctx.fillStyle = "#7fb6c9";
    ctx.fillRect(rx, bottom - fillH, rw, fillH);
    // 75% / 25% degradation thresholds, labelled (not colour-only).
    [0.75, 0.25].forEach(function (f) {
      var y = bottom - (bottom - top) * f;
      ctx.strokeStyle = "#b3541e"; ctx.setLineDash([4, 4]);
      ctx.beginPath(); ctx.moveTo(rx, y); ctx.lineTo(rx + rw, y); ctx.stroke();
      ctx.setLineDash([]);
      ctx.fillStyle = "#16211c";
      ctx.fillText(Math.round(f * 100) + "%", rx + rw + 6, y + 4);
    });
    ctx.fillText("queue " + state.queue.length + "/" + CAPACITY, rx, top - 8);
    // Queued frames as labelled dots inside the reservoir.
    state.queue.forEach(function (frame, i) {
      var col = i % 6, row = Math.floor(i / 6);
      var x = rx + 18 + col * ((rw - 30) / 5), y = bottom - 18 - row * 26;
      ctx.fillStyle = "#0d3d4f";
      ctx.beginPath(); ctx.arc(x, y, 9, 0, Math.PI * 2); ctx.fill();
      ctx.fillStyle = "#ffffff"; ctx.font = "700 10px system-ui, sans-serif";
      ctx.fillText(frame.trib[0], x - 3, y + 3);
      ctx.font = "600 15px system-ui, sans-serif";
    });

    // Dam gate: opening grows with consumer speed; labelled.
    var dx = w * 0.66, gate = 14 + consumerSpeed() * 9;
    ctx.fillStyle = "#5a4632";
    ctx.fillRect(dx, top, 14, (bottom - top - gate) / 2);
    ctx.fillRect(dx, bottom - (bottom - top - gate) / 2, 14, (bottom - top - gate) / 2);
    ctx.fillStyle = "#16211c";
    ctx.fillText("dam — consumer " + consumerSpeed() + "/tick", dx - 30, top - 8);

    // Downstream river + delivered particles (letters, not colour-only).
    ctx.strokeStyle = "#17617a"; ctx.lineWidth = 10;
    ctx.beginPath(); ctx.moveTo(dx + 14, h * 0.5); ctx.lineTo(w - 10, h * 0.5); ctx.stroke();
    ctx.fillStyle = "#16211c";
    ctx.fillText("delivered " + state.delivered, w * 0.8, h * 0.5 - 22);
    ctx.fillText("quality level " + state.degradation.level +
                 " (÷" + state.degradation.divisor() + ")", w * 0.8, h * 0.5 + 38);
    state.particles.forEach(function (p) {
      ctx.fillStyle = "#0d3d4f";
      ctx.beginPath(); ctx.arc(p.x * w, p.y * h, 9, 0, Math.PI * 2); ctx.fill();
      ctx.fillStyle = "#ffffff"; ctx.font = "700 10px system-ui, sans-serif";
      ctx.fillText(p.label, p.x * w - 3, p.y * h + 3);
      ctx.font = "600 15px system-ui, sans-serif";
    });
  }

  function render() { renderStats(); draw(); }

  function animate() {
    if (reducedMotion) { return; }   // static redraws on tick only
    state.particles = state.particles.filter(function (p) {
      p.x += 0.006; return p.x < 0.99;
    });
    draw();
    window.requestAnimationFrame(animate);
  }

  // --- Controls (all native, keyboard accessible) ---
  els["consumer-speed"].addEventListener("input", function () {
    renderStats(); draw();
    setStatus("consumer speed set to " + consumerSpeed() + " frames per tick.");
  });
  els["burst-btn"].addEventListener("click", function () {
    for (var i = 0; i < BURST_FRAMES; i += 1) { produceAttempt(); }
    state.degradation.observe(state.queue.length, CAPACITY);
    setStatus("burst of " + BURST_FRAMES + " frames sent; queue depth " +
              state.queue.length + "/" + CAPACITY + ", dropped/degraded " +
              state.dropped + ", blocked on credit " + state.blocked + ".");
    render();
  });
  function togglePause() {
    state.paused = !state.paused;
    els["pause-btn"].textContent = state.paused ? "Resume" : "Pause";
    els["pause-btn"].setAttribute("aria-pressed", String(state.paused));
    setStatus(state.paused ? "paused." : "running.");
  }
  els["pause-btn"].addEventListener("click", togglePause);
  els["reset-btn"].addEventListener("click", function () {
    var wasPaused = state.paused;
    resetState(); state.paused = wasPaused;
    setStatus("reset — queue empty, quality level 0, counters zeroed.");
    render();
  });
  tributaries.forEach(function (t) {
    els["trib-" + t.id].addEventListener("change", function (event) {
      t.enabled = event.target.checked;
      setStatus(t.name + " tributary " + (t.enabled ? "on" : "off") + ".");
      draw();
    });
  });
  els["river-canvas"].addEventListener("keydown", function (event) {
    if (event.key === " " || event.key === "Spacebar") {
      event.preventDefault(); togglePause();
    } else if (event.key === "b" || event.key === "B") {
      els["burst-btn"].click();
    }
  });

  // --- Start: clear the loading state, then run. ---
  render();
  els["loading"].hidden = true;
  setStatus("running (simulation) — quality level 0, queue depth 0/" + CAPACITY +
            ". Slow the consumer or send a burst to see degradation." +
            (reducedMotion ? " Reduced motion is on: no particle animation." : ""));
  window.setInterval(tick, TICK_MS);
  animate();

  // Exposed for contract checks / tinkering; not a network API.
  window.RiverSim = { DIVISORS: DIVISORS, CAPACITY: CAPACITY,
                      DegradationController: DegradationController };
})();
