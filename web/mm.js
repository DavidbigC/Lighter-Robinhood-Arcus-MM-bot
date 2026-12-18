"use strict";

// Arcus maker console. Two data paths:
// /api/state polled at 700 ms for everything the engine decides, and the
// /api/live socket for the ladders and the five-minute live chart (~5 frames
// a second, seeded with the last five minutes on connect).
(() => {
  const $ = (id) => document.getElementById(id);
  const API = "/arcus/api/";
  const HL_NAMES = { 3600: "1h", 14400: "4h", 28800: "8h", 86400: "1d", 259200: "3d" };
  const LIVE_WINDOW_S = 300;
  const LIVE_MAX_AGE_MS = 3000;
  const LIVE_MIN_DRAW_MS = 333;           // redraw cap; every frame is still buffered
  const LADDER_ROWS = 10;
  const TIER_COLORS = ["#d97706", "#7c3aed", "#0f766e", "#be185d"];
  const EXIT_COLOR = "#e8a13c";
  const COLS = ["a_spr", "r_spr", "basis", "bid", "ask", "ob", "oa"];
  const AUTO_SERIES = [
    { key: "buy_gap", label: "Buy gap", stroke: "#14632a", width: 2 },
    { key: "sell_gap", label: "Sell gap", stroke: "#b3261e", width: 2 },
    { key: "post", label: "Post", stroke: "#3b6fd4", width: 1, dash: [6, 4] },
    { key: "pull", label: "Pull", stroke: "#8a5a00", width: 1, dash: [2, 3] },
  ];
  const AUTO_TARGETS = [
    { key: "buy_target", label: "Auto buy target", stroke: "#14632a" },
    { key: "sell_target", label: "Auto sell target", stroke: "#b3261e" },
  ];

  let state = null;
  let maintenanceBusy = false;
  let sel = 0;
  let frame = null;
  let dirty = false;
  let tiers = [];
  let spreadHist = null;
  let livePlot = null, liveSig = "";
  let autoPlot = null;
  let longPlot = null, longSig = "", longZoom = null;
  let liveDraws = [], lastLiveDraw = 0, liveDrawTimer = null;
  let fundingView = null, fundingPlot = null, fundingSig = "";
  let pnlSymbol = null, pnlRequest = 0;
  const live = [];

  const fmt = (v, d = 2) => (v === null || v === undefined || Number.isNaN(v) ? "–" : Number(v).toFixed(d));
  const signed = (v, d = 2) => (v === null || v === undefined || Number.isNaN(v) ? "–" : (v > 0 ? "+" : "") + Number(v).toFixed(d));
  const cls = (v) => (v > 0 ? "pos" : v < 0 ? "neg" : "");
  const esc = (s) => String(s).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
  const pad = (n) => String(n).padStart(2, "0");
  const clock = (sec, seconds) => {
    const d = new Date(sec * 1000);
    return pad(d.getHours()) + ":" + pad(d.getMinutes()) + (seconds ? ":" + pad(d.getSeconds()) : "");
  };
  const dayClock = (sec) => {
    const d = new Date(sec * 1000);
    return pad(d.getMonth() + 1) + "-" + pad(d.getDate()) + " " + clock(sec, false);
  };
  const size = (q) => (q >= 1000 ? q.toFixed(0) : q >= 100 ? q.toFixed(1) : q >= 1 ? q.toFixed(2) : q.toFixed(4));
  // Each market trades in its own lane: its settings, position, orders and
  // P&L sit on its own entry in state.markets.
  const market = () => (state ? state.markets[sel] : null);
  const tick = () => (market() && market().spec ? market().spec.tick : 0.01);
  const symbol = () => (state ? state.markets[sel].symbol : "NVDA");

  async function post(path, body) {
    const response = await fetch(API + path, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: body === undefined ? "{}" : JSON.stringify(body),
      cache: "no-store",
    });
    if (!response.ok) throw new Error(await response.text());
    return response;
  }
  const complain = (e) => alert(e.message || e);
  const orderMode = (p) => p.taker_only ? "taker" : p.auto_maker ? "auto" : "resting";

  // ---- Controls

  // Start, Stop and Flatten act on the tab shown; every other market keeps
  // doing what it does.
  $("btn-start").addEventListener("click", () => {
    if (!state) return;
    const m = market();
    const others = state.armed_markets.filter((x) => x !== m.symbol);
    const p = m.params;
    const recovery = m.over_cap ? "\n\nAbove the position cap. Start allows only exits until the position is back within the cap." : "";
    const mode = p.taker_only ? `Taker only past ${fmt(p.take_bps, 2)} bps`
      : p.auto_maker ? `Auto Maker within ${fmt(p.auto_maker_post_bps)} bps · IOC past ${fmt(p.take_bps)} bps` : "Resting quotes";
    if (confirm(`Start ${m.symbol}?\n\n${mode} · max position $${fmt(p.max_position_usd, 0)} · clips $${p.tiers.map((t) => fmt(t.size_usd, 0)).join("/")}`
      + recovery + (others.length ? `\n\nAlready trading: ${others.join(", ")} (they keep going).` : ""))) {
      post("arm", { symbol: m.symbol }).catch(complain);
    }
  });
  $("btn-stop").addEventListener("click", () => {
    if (state) post("disarm", { symbol: symbol() }).catch(complain);
  });
  $("btn-flatten").addEventListener("click", () => {
    const sym = symbol();
    if (confirm(`Stop quoting ${sym}, close its Arcus position with taker orders one clip at a time, then hedge Robinhood flat? Other markets are not touched.`)) post("flatten", { symbol: sym }).catch(complain);
  });
  $("btn-maintenance").addEventListener("click", async () => {
    if (!state || maintenanceBusy || state.maintenance?.stopping) return;
    maintenanceBusy = true;
    $("btn-maintenance").disabled = true;
    try {
      const response = await post("maintenance", { paused: !state.maintenance });
      const { blocked } = await response.json();
      if (blocked.length) alert(`Still stopped:\n${blocked.join("\n")}`);
    } catch (error) {
      complain(error);
    } finally {
      await loadState();
      maintenanceBusy = false;
      $("btn-maintenance").disabled = !state || !!state.maintenance?.stopping;
    }
  });
  $("opt-hedger").addEventListener("change", (e) => {
    if (!e.target.checked && !confirm("Turn the hedger off? Arcus fills will stay unhedged.")) {
      e.target.checked = true;
      return;
    }
    post("hedger", { on: e.target.checked }).catch(complain);
  });
  $("trade-mode").addEventListener("change", async (e) => {
    const m = market();
    if (!m) return;
    const p = m.params;
    const mode = e.target.value;
    const msg = mode === "taker" ? `Use Taker only on ${m.symbol}? Pull resting Arcus quotes. IOC entries and exits require ${fmt(p.take_bps)} bps past EWP.`
      : mode === "auto" ? `Enable Auto Maker on ${m.symbol}? Post near the Arcus book within ${fmt(p.auto_maker_post_bps)} bps and pull beyond ${fmt(p.auto_maker_pull_bps)} bps. IOC entries and exits require ${fmt(p.take_bps)} bps past EWP.`
      : `Use Resting quotes on ${m.symbol}? IOC entries are ${p.take_open ? "on" : "off"} and IOC exits are ${p.take_close ? "on" : "off"}.`;
    if (!confirm(msg)) {
      e.target.value = orderMode(p);
      return;
    }
    e.target.disabled = true;
    try {
      await postParams(m.symbol, { taker_only: mode === "taker", auto_maker: mode === "auto" });
    } catch (err) {
      complain(err);
    } finally {
      await loadState();
      e.target.disabled = false;
    }
  });
  // One switch per side: off rests nothing on that side, entry or close, and
  // pulls what rests there. That side's taker entries and closes still follow
  // the taker switches.
  const SIDES = [["opt-maker-buy", "maker_buy", "buy"], ["opt-maker-sell", "maker_sell", "sell"]];
  for (const [id, k, name] of SIDES) {
    $(id).addEventListener("change", (e) => {
      const on = e.target.checked;
      const m = market();
      if (!m) return;
      const p = m.params;
      const taker = p.taker_only || p.auto_maker ? " IOC entries and exits stay eligible." : ` IOC entries are ${p.take_open ? "on" : "off"} and IOC exits are ${p.take_close ? "on" : "off"}.`;
      if (!confirm(on ? `Rest ${name} orders on Arcus again for ${m.symbol}?`
        : `Stop resting ${name} orders on ${m.symbol}? Any resting ${name}, entry or close, is cancelled and none is posted.${taker}`)) {
        e.target.checked = !on;
        return;
      }
      postParams(m.symbol, { [k]: on }).catch((err) => { e.target.checked = !on; complain(err); });
    });
  }
  $("sym-tabs").addEventListener("click", (e) => {
    const b = e.target.closest("button[data-i]");
    if (!b) return;
    select(Number(b.dataset.i));
  });
  $("spread-window").addEventListener("change", () => { longZoom = null; loadHistory(); });

  const postParams = (sym, changes) => post("params", { symbol: sym, changes });

  function select(i) {
    if (i === sel) return;
    if (dirty && !confirm(`Drop the unsaved ${formSym} parameter edits?`)) return;
    sel = i;
    if (state) fillForm(market().params);
    try { window.history.replaceState(null, "", "#" + symbol()); } catch { /* fine */ }
    longZoom = null;
    if (state) renderState(state);
    if (frame) renderFrame();
    drawLive(true);
    loadHistory();
    loadFunding();
    loadPnl();
  }

  // ---- Header, alert, venue cards

  const status = (x) => (x.flattening ? ["flattening", "closing"]
    : x.armed && x.arcus_lag_paused ? ["arcus lag", "halted"]
    : x.armed ? [x.exit_only ? "exit only" : x.params.taker_only ? "taking" : x.params.auto_maker ? "auto maker" : "quoting", "running"]
    : x.halt ? ["halted", "halted"] : ["stopped", "stopped"]);
  const holds = (x) => !!x.position && [x.position.arcus, x.position.rh].some((q) => q !== null && Math.abs(q) > 1e-9);
  // The side a market's position fills tiers on (a long fills the buy tiers), or null while flat or unknown.
  const tierSide = (x) => (x.tiers ? ["bid", "ask"].find((sd) => x.tiers[sd].some((f) => f.held_usd > 0)) || null : null);
  // The tier a held position is on: where its next entry comes from.
  const onTier = (x) => {
    const sd = tierSide(x);
    if (!sd) return null;
    const n = x.tiers[sd].find((f) => f.next);
    return n ? `on EWP${n.pct} · $${fmt(n.held_usd, 0)} of $${fmt(n.to_usd - n.from_usd, 0)}` : "every tier full";
  };

  function renderHeader(s) {
    const m = market();
    $("sym-title").textContent = m.symbol;
    const badge = $("state-badge");
    const [text, kind] = status(m);
    badge.textContent = text === "auto maker" ? "armed" : text;
    badge.className = "badge " + kind;
    const age = (ms) => (ms === null || ms === undefined ? "–" : (ms / 1000).toFixed(1) + "s");
    const rtt = s.arcus_rtt_ms;
    const rttTxt = rtt?.last == null ? "–" : `${rtt.p50 ?? rtt.last}ms${rtt.paused_any ? " LAG" : ""}`;
    $("feed-ages").textContent = `arcus ${age(s.feed_age_ms?.arcus)} (rtt ${rttTxt}) · rh ${age(s.feed_age_ms?.rh)} · binance ${age(s.feed_age_ms?.binance)}`;
    $("sym-tabs").innerHTML = s.markets.map((x, i) => {
      const [st, kind] = status(x);
      const held = holds(x);
      const title = `${st}${held ? " · holds a position" : ""}`;
      const chip = kind === "running" || kind === "closing" ? `<span class="tab-chip">${st}</span>`
        : kind === "halted" ? '<span class="tab-chip halted">halted</span>' : held ? '<span class="tab-chip held">held</span>' : "";
      const bn = pickoffs?.markets?.[x.symbol]?.today?.fills || 0;
      const pick = bn ? `<span class="tab-chip pickoff" title="${bn} Binance-led pick-off${bn === 1 ? "" : "s"} today: maker fills while rh trailed Binance by ${pickoffs.min_lead_bps} bp or more against us">BN ×${bn}</span>` : "";
      return `<button type="button" data-i="${i}" class="${i === sel ? "on" : ""}" title="${title}"><b>${x.symbol}</b>${chip}${pick}<span class="${cls(x.basis)}">${signed(x.basis, 1)}</span></button>`;
    }).join("");
    const start = $("btn-start");
    start.textContent = `Start ${m.symbol}`;
    start.disabled = m.armed || m.flattening || !!m.can_arm || !!s.maintenance;
    start.title = s.maintenance ? "Maintenance active" : m.can_arm || `Start trading ${m.symbol} on its own settings; other markets are not touched`;
    $("btn-stop").textContent = `Stop ${m.symbol} (keep position)`;
    $("btn-stop").disabled = !m.armed;
    $("btn-flatten").textContent = `Flatten ${m.symbol} & stop`;
    $("btn-flatten").disabled = !!s.maintenance;
    const maintenance = s.maintenance;
    const toggle = $("btn-maintenance");
    toggle.textContent = maintenance ? "Rearm all" : "Stop all";
    toggle.disabled = maintenanceBusy || !!maintenance?.stopping;
    toggle.classList.toggle("danger", !maintenance);
    toggle.title = maintenance ? "Rearm the markets saved by Stop all" : "Disarm all markets and cancel their Arcus orders. Keep positions open.";
    const maintenanceStatus = $("maintenance-status");
    maintenanceStatus.hidden = !maintenance;
    maintenanceStatus.textContent = maintenance?.stopping ? "Stopping · checking Arcus orders" : "Maintenance active";
    maintenanceStatus.title = maintenance?.markets.join(", ") || "";
    $("opt-hedger").checked = s.hedger;
    $("trade-mode").value = orderMode(m.params);
    const auto = orderMode(m.params) === "auto";
    const autoBadge = $("auto-maker-badge");
    autoBadge.hidden = !auto;
    autoBadge.textContent = m.armed ? "Auto Maker on" : "Auto Maker selected";
    $("auto-maker-panel").hidden = !auto;
    if (auto) $("auto-maker-limits").textContent = `Post ≤ ${fmt(m.params.auto_maker_post_bps)} bp · Pull > ${fmt(m.params.auto_maker_pull_bps)} bp`;
    for (const [id, k] of SIDES) $(id).checked = m.params[k] !== false;
    $("taker-only-badge").hidden = !m.params.taker_only;
    const fg = fundingGateSummary(m);
    const fgBadge = $("funding-gate-badge");
    fgBadge.hidden = false;
    fgBadge.textContent = fg.badgeText;
    fgBadge.className = "badge funding-gate" + (fg.badgeKind ? " " + fg.badgeKind : "");
    fgBadge.title = fg.title;
    const alertBox = $("alert");
    const messages = [];
    if (!m.armed && m.halt) messages.push(`${m.symbol} stopped: ${m.halt}`);
    else if (!m.armed && m.can_arm) messages.push(`Cannot start ${m.symbol} yet: ${m.can_arm}`);
    if (m.armed && m.exit_only) messages.push("Exit only until the Arcus position is within the cap.");
    if (m.armed && m.oracle_take_blocked) messages.push("Arcus oracle unchanged while the reference price moved. Taker orders paused.");
    if (m.ioc_reconciling) messages.push("Checking the Arcus IOC and position before sending new orders.");
    if (!m.armed && m.position.delta != null && m.position.unhedged_s > m.params.max_unhedged_s) messages.push(`Unhedged: ${signed(m.position.delta, 4)} ${m.symbol}.`);
    alertBox.hidden = messages.length === 0;
    alertBox.textContent = messages.join(" ");
    alertBox.className = "alert" + (m.halt ? " bad" : "");
  }

  // The 30-min reference gap (refgap.rs): positive pays an Arcus sell, negative a buy.
  function fundingGateSummary(m) {
    const g = m.ref_gap;
    const on = !!m.params.ref_gap_filter;
    const min = g && g.min !== undefined ? g.min : (g && g.rth === false ? m.params.ref_gap_min_off_hours : m.params.ref_gap_min);
    const pos = m.position && m.position.arcus;
    const posSide = pos > 0 ? "long" : "short";
    const holdText = g && g.would_hold
      ? (!m.params.ref_gap_hold ? `would hold ${posSide} (hold off)`
        : g.holding ? `holding ${posSide} · gap pays it` : `${posSide} closes · over cap`)
      : "";
    if (!g || g.gap_bph === null || g.gap_bph === undefined) {
      return {
        on, cold: true, gap: null, min, holdText,
        pill: on ? "NO ENTRIES · COLD" : "GATE OFF · COLD",
        pillKind: on ? "warn" : "",
        badgeText: on ? "funding gate: cold · no entries" : "funding gate: off (cold)",
        badgeKind: on ? "warn" : "",
        tierNote: on ? "funding gate: cold (entries blocked)" : "",
        title: `Funding rate (ref gap) gate is ${on ? "ON" : "OFF"} (min ${fmt(min, 2)} bp/h). 30-min reference gap is still warming up.`,
      };
    }
    const gap = g.gap_bph;
    const allowBid = !!g.allow?.bid;
    const allowAsk = !!g.allow?.ask;
    const session = g.rth === null || g.rth === undefined ? "session –" : g.rth ? "RTH" : "off-hours";
    const detail = `30m gap ${signed(gap, 2)} bp/h (min ${fmt(min, 2)}) · ARC ${signed(g.arcus_bps, 1)} bp vs oracle · RH ${signed(g.rh_bps, 1)} bp vs index · ${g.samples} s · ${session}`;
    let pill, pillKind, badgeText, badgeKind, tierNote;
    if (!on) {
      const pays = allowAsk && allowBid ? "both" : allowAsk ? "sells" : allowBid ? "buys" : "neither";
      pill = `GATE OFF · ${allowAsk && allowBid ? "ALLOWS BOTH" : "PAYS " + pays.toUpperCase()}`;
      pillKind = "";
      badgeText = `funding gate: off (${signed(gap, 2)} bp/h)`;
      badgeKind = "";
      tierNote = "";
    } else if (allowAsk && !allowBid) {
      pill = "SELLS ONLY · BUYS BLOCKED";
      pillKind = "warn";
      badgeText = `funding gate: sells only (${signed(gap, 2)} bp/h)`;
      badgeKind = "warn";
      tierNote = "funding gate: buys blocked";
    } else if (allowBid && !allowAsk) {
      pill = "BUYS ONLY · SELLS BLOCKED";
      pillKind = "warn";
      badgeText = `funding gate: buys only (${signed(gap, 2)} bp/h)`;
      badgeKind = "warn";
      tierNote = "funding gate: sells blocked";
    } else if (!allowBid && !allowAsk) {
      pill = "NO ENTRIES · GAP < MIN";
      pillKind = "warn";
      badgeText = `funding gate: no entries (${signed(gap, 2)} bp/h)`;
      badgeKind = "warn";
      tierNote = "funding gate: entries blocked";
    } else {
      pill = "BOTH ALLOWED";
      pillKind = "ok";
      badgeText = `funding gate: open (${signed(gap, 2)} bp/h)`;
      badgeKind = "ok";
      tierNote = "";
    }
    if (g.holding) badgeText += ` · holding ${posSide}`;
    const title = `Funding rate (ref gap) gate ${on ? "ON" : "OFF"}: ${detail}${holdText ? " · " + holdText : ""}`;
    return { on, cold: false, gap, min, allowBid, allowAsk, session, g, holdText, pill, pillKind, badgeText, badgeKind, tierNote, title };
  }

  function refGapBadge(m, badge) {
    const g = m.ref_gap;
    const on = !!m.params.ref_gap_filter;
    if (!g || g.gap_bph === null || g.gap_bph === undefined) {
      return badge(on ? "ref gap cold · no entries" : "ref gap cold", on ? "warn" : "");
    }
    const both = g.allow.ask && g.allow.bid;
    const pays = g.allow.ask ? "sells" : g.allow.bid ? "buys" : null;
    const label = both ? "both open" : pays ? pays + " only" : "no entries";
    return on
      ? badge(`ref gap ${signed(g.gap_bph)} bp/h · ${label}`, (both || pays) ? "ok" : "warn")
      : badge(`ref gap ${signed(g.gap_bph)} bp/h · filter off${both ? ", both open" : pays ? ", pays " + pays : ""}`, "");
  }

  // Whether the gap still pays the open position: holding it (switch on),
  // closing anyway over the cap, or what the hold would do (switch off).
  function refGapHoldBadge(m, badge) {
    const g = m.ref_gap;
    if (!g || !g.would_hold) return "";
    const side = m.position && m.position.arcus > 0 ? "long" : "short";
    if (!m.params.ref_gap_hold) return badge(`would hold ${side} · hold off`, "");
    return g.holding ? badge(`holding ${side} · gap pays it`, "ok") : badge(`${side} closes · over the cap`, "warn");
  }

  function refGapLine(m) {
    const g = m.ref_gap;
    if (!g || !g.samples) return "";
    const session = g.rth === null || g.rth === undefined ? "session –" : g.rth ? "RTH" : "off-hours";
    return `<div class="v-detail">${m.symbol} last 30 min: Arcus book ${signed(g.arcus_bps, 1)} bp vs oracle · rh mark ${signed(g.rh_bps, 1)} bp vs index · ${g.samples} s · ${session}</div>`;
  }

  function renderVenues(s) {
    const c = s.credentials;
    const m = market();
    const badge = (text, kind) => `<span class="v-badge ${kind || ""}">${esc(text)}</span>`;
    const rl = s.rate_limit;
    const arcus = [
      badge(s.feeds.arcus ? "feed up" : "feed down", s.feeds.arcus ? "ok" : "bad"),
      c.arcus ? badge(c.arcus_key_ok === null ? "key checking" : c.arcus_key_ok ? "key active" : "key NOT active", c.arcus_key_ok ? "ok" : c.arcus_key_ok === false ? "bad" : "warn")
        : badge("no credential", "bad"),
      badge(m.dms.armed ? `${m.symbol} dead man's switch armed` : `${m.symbol} dead man's switch off`, m.dms.armed ? "ok" : ""),
      m.opening_pause ? badge("opening pause · probing speed", "warn") : "",
      refGapBadge(m, badge),
      refGapHoldBadge(m, badge),
    ].join("");
    const rh = [
      badge(s.feeds.rh ? "feed up" : "feed down", s.feeds.rh ? "ok" : "bad"),
      c.rh ? badge(c.rh_key ? (c.rh_key.ok ? "key ok" : "key problem") : "key checking", c.rh_key ? (c.rh_key.ok ? "ok" : "bad") : "warn")
        : badge("no credential", "bad"),
      !m.params.depth_mult ? badge("depth off", "")
        : !m.rh_depth ? badge("depth –", "")
        : m.rh_depth.thin.bid || m.rh_depth.thin.ask
          ? badge("thin " + [m.rh_depth.thin.bid ? "bid" : null, m.rh_depth.thin.ask ? "ask" : null].filter(Boolean).join(" + "), "warn")
          : badge(`depth ×${fmt(m.params.depth_mult, 1)} ok`, "ok"),
    ].join("");
    const depthLine = m.params.depth_mult && m.rh_depth
      ? `<div class="v-detail">${m.symbol} priced off rh bid ${fmt(m.rh_depth.bid)} / ask ${fmt(m.rh_depth.ask)} (${fmt(m.params.depth_mult, 1)}× clip deep)</div>` : "";
    const tm = m;
    const bn = tm.bn;
    const up = s.feeds.binance;
    const lead = bn && bn.lead_bps !== null && bn.lead_bps !== undefined ? bn.lead_bps : null;
    const moving = [m.bn_lead_on.bid ? "bid" : null, m.bn_lead_on.ask ? "ask" : null].filter(Boolean);
    const binance = [
      badge(`${up}/${s.feeds.binance_sockets} sockets`, up === s.feeds.binance_sockets ? "ok" : up ? "warn" : "bad"),
      badge(!m.params.bn_lead ? "lead off" : lead === null ? "lead warming" : moving.length ? "moving " + moving.join(" + ") : "lead on", !m.params.bn_lead ? "" : moving.length ? "warn" : lead === null ? "" : "ok"),
    ].join("");
    const budget = rl ? `orders ${rl.order.used}/${rl.order.cap} · cancels ${rl.cancel.used}/${rl.cancel.cap}` : "budget –";
    $("venues").innerHTML =
      `<div class="venue-card"><div class="v-head"><span class="v-name">ARCUS</span>${arcus}</div>
        <div class="v-detail">${budget} · ${m.symbol} fee maker ${fmt(m.fees.arcus_maker_bps)} / taker ${fmt(m.fees.arcus_taker_bps)} bps</div>
        <div class="v-detail">equity $${fmt(s.balances.arcus_equity)}${c.arcus_address ? " · " + esc(c.arcus_address.slice(0, 6) + "…" + c.arcus_address.slice(-4)) : ""}</div>${refGapLine(m)}</div>
      <div class="venue-card"><div class="v-head"><span class="v-name">ROBINHOOD</span>${rh}</div>
        <div class="v-detail">${c.rh ? `account ${c.rh_account}${c.rh_key ? " · " + esc(c.rh_key.detail) : ""}` : "add the key under Console → Credentials → Robinhood Lighter"}</div>
        <div class="v-detail">collateral $${fmt(s.balances.rh_collateral)} · ${m.symbol} leverage ${m.rh_leverage ? `<b class="${m.rh_leverage.now < m.rh_leverage.max ? "bad" : ""}">${fmt(m.rh_leverage.now, 0)}x</b> of ${fmt(m.rh_leverage.max, 0)}x` : "–"}</div>${depthLine}</div>
      <div class="venue-card"><div class="v-head"><span class="v-name">BINANCE</span>${binance}</div>
        <div class="v-detail">${tm.symbol}USDT ${bn ? `${fmt(bn.bid)} / ${fmt(bn.ask)} · size ${fmt(bn.bid_size, 1)} / ${fmt(bn.ask_size, 1)}` : "–"}</div>
        <div class="v-detail">rh over Binance ${bn && bn.premium_bps !== null ? signed(bn.premium_bps, 2) : "–"} bps · rh trails by <b class="${lead !== null && Math.abs(lead) >= m.params.bn_trigger_bps ? "bad" : ""}">${lead === null ? "–" : signed(lead, 2)}</b> bps</div></div>`;
    $("fee-taker").textContent = fmt(m.fees.arcus_taker_bps);
  }

  // ---- Tier strip, edge readout, all-percentile table

  function levelsOf(m, hl) {
    const b = m.band[String(hl)];
    return b ? b.levels : {};
  }
  const lv = (levels, pct) => {
    const v = levels[String(pct)];
    return v === undefined ? null : v;
  };
  const exitEdge = (m, hl, side) => m.exit_band?.[String(hl)]?.[side] ?? null;

  function renderTierStrip(s) {
    const m = market();
    const p = m.params;
    const hls = s.halflives;
    const live_ = p.halflife_s;
    const resting = m.orders.filter((o) => !o.ioc);
    const restingOn = (side, pct) => resting.some((o) => o.side === side && o.role.kind === "entry" && o.role.pct === pct);
    const exitResting = (side) => resting.some((o) => o.side === side && o.role.kind === "exit");
    const bps = (v) => (v === null ? "–" : signed(v, 1));
    const nBuy = p.tiers.filter((t) => t.buy).length, nSell = p.tiers.filter((t) => t.sell).length;
    const sorted = [...p.tiers].sort((a, b) => a.pct - b.pct);
    const heldOn = tierSide(m);
    const rows = sorted.map((t) => {
      const armed = restingOn("bid", t.pct) || restingOn("ask", t.pct);
      const take = p.taker_only;
      const chip = (on, live, name) => (on ? `<span class="dir-chip ${name}${live ? " live" : take ? " take" : ""}" title="${name} ${live ? "entry resting now" : take ? "IOC entry uses this level and the current taker settings" : "on, not resting"}">${name}${take && !live ? " IOC" : ""}</span>` : "");
      const dir = t.buy || t.sell ? chip(t.buy, restingOn("bid", t.pct), "buy") + chip(t.sell, restingOn("ask", t.pct), "sell")
        : `<span class="dir-chip none">off</span>`;
      const capB = t.buy && nBuy ? p.max_position_usd / nBuy : null;
      const capS = t.sell && nSell ? p.max_position_usd / nSell : null;
      const cap = capB !== null && capS !== null && Math.round(capB) === Math.round(capS) ? "$" + Math.round(capB)
        : [capB !== null ? "B $" + Math.round(capB) : "", capS !== null ? "S $" + Math.round(capS) : ""].filter(Boolean).join(" · ") || "–";
      const cells = hls.map((hl) => {
        const L = levelsOf(m, hl), k = hl === live_ ? " hl-live" : "";
        const b = lv(L, 100 - t.pct), a = lv(L, t.pct);
        return `<td class="buy${k}${t.buy ? "" : " dir-off"}${b === null ? " cold" : ""}">${b === null ? "cold" : bps(b)}</td>`
          + `<td class="sell${k}${t.sell ? "" : " dir-off"}${a === null ? " cold" : ""}">${a === null ? "cold" : bps(a)}</td>`;
      }).join("");
      const fill = (sd) => (m.tiers ? m.tiers[sd].find((f) => f.pct === t.pct) : undefined);
      const nexts = ["bid", "ask"].filter((sd) => fill(sd)?.next);
      const chips = nexts.map((sd) => { const n = sd === "bid" ? "buy" : "sell";
        return `<span class="tier-next ${n}" title="${m.symbol}'s next ${n} entry comes from this tier">next ${n}</span>`; }).join("");
      const f = heldOn && fill(heldOn);
      const held = !m.tiers ? "–" : !heldOn ? "$0" : !f ? "–" : (() => {
        const cap = f.to_usd - f.from_usd, full = f.held_usd >= cap - 0.005;
        return `<span class="tier-bar ${heldOn === "bid" ? "buy" : "sell"}"><b data-w="${Math.min(100, (f.held_usd / cap) * 100).toFixed(0)}"></b></span>`
          + (full ? `full $${fmt(cap, 0)}` : `$${fmt(f.held_usd, 0)} / $${fmt(cap, 0)}`);
      })();
      return `<tr class="${[armed ? "armed" : "", nexts.length ? "on" : ""].join(" ").trim()}"><td>EWP${t.pct}</td><td class="dir">${dir}</td><td>$${fmt(t.size_usd, 0)} / ${cap}</td>`
        + `<td class="held" title="How much of this tier's share of the cap ${m.symbol}'s position fills. A position fills its side's tiers shallowest first.">${held}${chips}</td>${cells}</tr>`;
    }).join("");
    const E = p.exit_pct;
    const exitCells = hls.map((hl) => {
      const k = hl === live_ ? " hl-live" : "";
      const b = exitEdge(m, hl, "bid"), a = exitEdge(m, hl, "ask");
      return `<td class="buy${k}">${b === null ? "cold" : bps(b)}</td><td class="sell${k}">${a === null ? "cold" : bps(a)}</td>`;
    }).join("");
    const exitRow = `<tr class="exit" title="Each column shows the gross edge at the selected percentile of that closing side. Higher edge is better for either side."><td>EXIT P${E}</td><td class="dir"><span class="dir-chip close${exitResting("bid") || exitResting("ask") ? " live" : p.taker_only ? " take" : ""}">close${p.taker_only ? " IOC" : ""}</span></td><td>$${fmt(Math.max(...p.tiers.map((t) => t.size_usd)), 0)} clips</td><td class="held">${heldOn ? `closes $${fmt(m.tiers[heldOn].reduce((a, f) => a + f.held_usd, 0), 0)}` : "–"}</td>${exitCells}</tr>`;
    const meta = `<tr class="meta"><td>samples / ess</td><td></td><td></td><td></td>${hls.map((hl) => {
      const b = m.band[String(hl)];
      return `<td colspan="2" class="${hl === live_ ? "hl-live" : ""}">${b.samples} / ${b.ess === null ? "–" : Math.round(b.ess)}</td>`;
    }).join("")}</tr>`;
    const heads = hls.map((hl) => `<th colspan="2" class="hl-head${hl === live_ ? " hl-live" : ""}" data-hl="${hl}" title="Trade on the ${HL_NAMES[hl] || hl} band memory">${HL_NAMES[hl] || hl}${hl === live_ ? '<span class="hl-chip">LIVE</span>' : ""}</th>`).join("");
    const subs = hls.map((hl) => { const k = hl === live_ ? " hl-live" : ""; return `<th class="${k}">buy</th><th class="${k}">sell</th>`; }).join("");
    const list = (side) => resting.filter((o) => o.side === side).map((o) => (o.role.kind === "entry" ? "p" + (side === "bid" ? 100 - o.role.pct : o.role.pct) : "exit")).join(",") || "–";
    const pos = m.position.arcus;
    const posText = pos === null ? "position unknown"
      : Math.abs(pos) < 1e-9 ? "flat · exits rest only while a position is held"
      : `${pos > 0 ? "long" : "short"} ${fmt(Math.abs(pos), 4)}${m.position.arcus_entry ? " @ " + fmt(m.position.arcus_entry) : ""}${onTier(m) ? " · " + onTier(m) : ""} → ${pos > 0 ? "sell" : "buy"} at EWP${E} · ${bps(exitEdge(m, live_, pos > 0 ? "ask" : "bid"))} gross edge`;
    $("tier-strip").innerHTML = `<div class="tier-scroll"><table class="tier-tbl"><thead>
        <tr><th colspan="4"></th>${heads}</tr>
        <tr><th>tier</th><th class="dir">trades</th><th>clip / cap</th><th class="held">held</th>${subs}</tr>
      </thead><tbody>${rows}${exitRow}${meta}</tbody></table></div>
      <div class="tier-quoting">${m.armed ? "" : `${m.symbol} stopped · on Start: `}${p.taker_only ? `taker only, nothing rests · takes past the entry tiers and the exit by ${fmt(p.take_bps, 2)} bps, Arcus fee ${fmt(m.fees.arcus_taker_bps)} inside it (${signed(p.take_bps - m.fees.arcus_taker_bps, 2)} net of fee)`
        : p.auto_maker ? `Auto Maker · posts within ${fmt(p.auto_maker_post_bps)} bp · pulls beyond ${fmt(p.auto_maker_pull_bps)} bp · IOC entry and exit past EWP by ${fmt(p.take_bps)} bp`
        : `${m.armed ? "now quoting" : "quotes"}: buy ${p.maker_buy === false ? "none, maker buys off" : list("bid")} · sell ${p.maker_sell === false ? "none, maker sells off" : list("ask")} · taker closes ${p.take_close ? "on past fee +" + fmt(p.take_close_extra_bps, 1) : "off"} · taker entries ${p.take_open ? "on past fee +" + fmt(p.take_open_extra_bps, 1) : "off"}`}${p.take_persistence ? " · IOC hold 2 s" : ""}${(() => { const fg = fundingGateSummary(m); return fg.tierNote ? `<span class="gate-warn"> · ${esc(fg.tierNote)}</span>` : ""; })()}</div>
      <div class="tier-exit">exit(EWP band) · ${posText}</div>`;
    $("tier-strip").querySelectorAll(".tier-bar b").forEach((b) => { b.style.width = b.dataset.w + "%"; });
  }

  $("tier-strip").addEventListener("click", (e) => {
    const th = e.target.closest("th.hl-head");
    const m = market();
    if (!th || !m) return;
    const hl = Number(th.dataset.hl);
    if (hl === m.params.halflife_s) return;
    if (!confirm(`Trade ${m.symbol} on the ${HL_NAMES[hl] || hl} band memory?`)) return;
    postParams(m.symbol, { halflife_s: hl }).catch(complain);
  });

  function renderEdge(s) {
    const m = market();
    const el = $("edge-readout");
    if (m.basis === null) { el.textContent = "basis –"; el.className = "edge"; return; }
    const pct = m.basis_pct;
    const top = Math.max(...m.params.tiers.map((t) => t.pct), 50);
    const zone = pct === null ? "" : pct >= top ? "rich" : pct <= 100 - top ? "cheap" : "";
    el.textContent = `basis ${signed(m.basis, 2)}bps` + (pct === null ? " · band cold" : ` · p${pct.toFixed(0)} of ${HL_NAMES[m.params.halflife_s] || ""}`)
      + (zone === "rich" ? " · Arcus rich" : zone === "cheap" ? " · Arcus cheap" : "");
    el.className = "edge " + zone;
  }

  function renderBand(s) {
    if (!$("band-all").open) return;
    const m = market();
    const hls = s.halflives, live_ = m.params.halflife_s;
    const pcts = Object.keys(levelsOf(m, hls[0])).map(Number).sort((a, b) => b - a);
    const entry = new Set();
    m.params.tiers.forEach((t) => { entry.add(t.pct); entry.add(100 - t.pct); });
    let html = `<thead><tr><th>pct</th>${hls.map((h) => `<th class="${h === live_ ? "hl-live" : ""}">${HL_NAMES[h] || h}</th>`).join("")}</tr></thead><tbody>`;
    for (const p of pcts) {
      html += `<tr class="${entry.has(p) ? "entry" : ""}"><td>P${p}</td>${hls.map((h) => {
        const v = lv(levelsOf(m, h), p);
        return `<td class="${h === live_ ? "hl-live" : ""}${v === null ? " cold" : ""}">${v === null ? "cold" : signed(v)}</td>`;
      }).join("")}</tr>`;
    }
    $("band").innerHTML = html + "</tbody>";
  }
  $("band-all").addEventListener("toggle", () => state && renderBand(state));

  function renderFunding(s) {
    const m = market();
    const fa = m.arcus_funding_bps_h, fr = m.rh_funding_bps_h;
    $("funding-arcus").textContent = fa === null ? "–" : signed(fa, 3);
    $("funding-rh").textContent = fr === null ? "–" : signed(fr, 3);
    const src = $("funding-arcus-src");
    src.textContent = m.off_hours ? "OFF-HOURS" : "PREDICTED";
    src.classList.toggle("off", !!m.off_hours);
    src.title = m.off_hours
      ? "Arcus is outside the stock's trading hours: funding is a flat SOFR + 0.5% a year, the same on every market"
      : "Arcus's published rate for the next settlement";
    // Both venues pay at the top of every hour.
    const left = Math.max(1, Math.ceil((3_600_000 - (s.now % 3_600_000)) / 60_000));
    const next = (v) => (v === null ? "–" : `${left}m · ${signed(v * 24, 2)}/day`);
    $("funding-arcus-next").textContent = next(fa);
    $("funding-rh-next").textContent = next(fr);
    $("funding-arcus-next").title = $("funding-rh-next").title = `next payment in ${left} min; the rate held for a day`;
    const both = fa !== null && fr !== null;
    const carry = (v) => (both ? `<b class="${cls(v)}">${signed(v, 3)}</b>` : "<b>–</b>");
    // Longs pay positive funding: long Arcus + short rh earns rh − Arcus.
    $("funding-carry").innerHTML = `<span title="Long Arcus, short Robinhood">L/A + S/R ${carry(fr - fa)} bp/h</span>`
      + `<span title="Short Arcus, long Robinhood">S/A + L/R ${carry(fa - fr)} bp/h</span>`
      + `<span title="On the ${m.symbol} position held now">held ${m.pnl.carry_usd_h === null ? "–" : "$" + signed(m.pnl.carry_usd_h, 5) + "/h"}</span>`;
    const fg = fundingGateSummary(m);
    const fgEl = $("funding-gate");
    const fgVal = fg.cold
      ? `<span>30m gap <b>cold</b> · min ${fmt(fg.min, 2)} bp/h</span>`
      : `<span>30m gap <b class="${cls(fg.gap)}">${signed(fg.gap, 2)}</b> bp/h (min ${fmt(fg.min, 2)}) · ARC ${signed(fg.g.arcus_bps, 1)} · RH ${signed(fg.g.rh_bps, 1)} bp · ${fg.session}</span>`;
    const fgHold = fg.holdText ? `<span>· <b>${esc(fg.holdText)}</b></span>` : "";
    fgEl.innerHTML = `<span class="fg-pill ${fg.pillKind}" title="${esc(fg.title)}">${esc(fg.pill)}</span>${fgVal}${fgHold}`;
    // What each venue's funding is measured against: Arcus prices its premium
    // off the oracle, rh off its index. Both lines are logged every second.
    const r = m.refs || {};
    const mid = (t) => (t ? (t.bid + t.ask) / 2 : null);
    const gap = (a, b) => (a == null || b == null ? null : (a / b - 1) * 1e4);
    const bp = (v) => (v == null ? "<b>–</b>" : `<b class="${cls(v)}">${signed(v, 1)}</b>`);
    const px = (v) => (v == null ? "–" : fmt(v));
    $("funding-refs").innerHTML =
      `<span title="Arcus oracle (Pyth; its own mark when the stock is shut) and mark. Book is the Arcus mid against the oracle, the gap Arcus funding charges for.">ARC oracle ${px(r.arcus_oracle)} · mark ${px(r.arcus_mark)} · book ${bp(gap(mid(m.arcus), r.arcus_oracle))} bp</span>`
      + `<span title="Robinhood index and mark. Book is the rh mid against the index; premium is rh's own field, as published.">RH index ${px(r.rh_index)} · mark ${px(r.rh_mark)} · book ${bp(gap(mid(m.rh), r.rh_index))} bp · premium ${r.rh_premium == null ? "–" : signed(r.rh_premium, 4)}</span>`
      + `<span title="Arcus oracle against the rh index, beside the book basis: do the two references disagree, or only the books?">ref basis ${bp(gap(r.arcus_oracle, r.rh_index))} bp · book basis ${bp(m.basis)} bp</span>`;
  }

  const utcHour = (sec) => {
    const d = new Date(sec * 1000);
    return `${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())} ${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())}`;
  };

  function zeroLine(u) {
    const y = Math.round(u.valToPos(0, "y", true)) + 0.5;
    const ctx = u.ctx;
    ctx.save();
    ctx.strokeStyle = "#9aa8b6";
    ctx.lineWidth = 1;
    ctx.setLineDash([3, 3]);
    ctx.beginPath();
    ctx.moveTo(u.bbox.left, y);
    ctx.lineTo(u.bbox.left + u.bbox.width, y);
    ctx.stroke();
    ctx.restore();
  }

  // Settled hourly rates on both venues; the last step is the hour in progress.
  function drawFunding() {
    const v = fundingView;
    if (!v || typeof uPlot === "undefined") return;
    const win = Number($("funding-window").value);
    const since = v.now / 1000 - win;
    const r = v.rates;
    const t = [], a = [], h = [];
    r.t.forEach((x, i) => {
      if (x >= since) { t.push(x); a.push(r.arcus[i]); h.push(r.rh[i]); }
    });
    const m = state && state.markets.find((x) => x.symbol === v.symbol);
    if (m && (m.arcus_funding_bps_h !== null || m.rh_funding_bps_h !== null)) {
      t.push(v.next_ms / 1000);
      a.push(m.arcus_funding_bps_h);
      h.push(m.rh_funding_bps_h);
    }
    const xfmt = win > 86_400 ? dayClock : (x) => clock(x, false);
    const host = $("chart-funding");
    const sig = String(win);
    if (!fundingPlot || sig !== fundingSig) {
      fundingPlot?.destroy();
      host.textContent = "";
      const step = uPlot.paths.stepped({ align: -1 });
      const val = (u, y) => (y === null || y === undefined ? "--" : signed(y, 3));
      fundingPlot = new uPlot({
        width: Math.max(200, host.clientWidth), height: 140,
        series: [
          { value: (u, x) => (x === null ? "--" : utcHour(x) + " UTC") },
          { label: "ARC bp/h", stroke: "#b3261e", width: 1.5, paths: step, value: val },
          { label: "RH bp/h", stroke: "#14632a", width: 1.5, paths: step, value: val },
        ],
        scales: {
          x: { time: true },
          y: { range: (u, lo, hi) => {
            const a0 = Math.min(lo ?? 0, 0), b0 = Math.max(hi ?? 0, 0);
            const p = Math.max(0.05, (b0 - a0) * 0.12);
            return [a0 - p, b0 + p];
          } },
        },
        axes: [{ values: (u, xs) => xs.map(xfmt), space: 70 }, { size: 44 }],
        legend: { show: true },
        cursor: { drag: { x: false, y: false } },
        hooks: { draw: [zeroLine] },
      }, [t, a, h], host);
      fundingSig = sig;
    } else {
      fundingPlot.setData([t, a, h]);
    }
  }

  function renderFundingView() {
    const v = fundingView;
    if (!v || v.symbol !== symbol()) return;
    const since = v.now / 1000 - Number($("funding-window").value);
    const money = (x) => `<b class="${cls(x)}">$${signed(x, 4)}</b>`;
    if (v.totals) {
      const t = v.totals;
      $("funding-pnl").innerHTML = `funding P&amp;L ${money(t.arcus + t.rh)} · ARC ${money(t.arcus)} · RH ${money(t.rh)}`
        + ` <span title="Robinhood lists payments only behind a login, so its side is our position at each top of the hour times the settled rate and the mid then">RH computed</span>`;
    } else {
      $("funding-pnl").textContent = "no payments read yet";
    }
    const head = `<thead><tr><th>epoch (UTC)</th><th class="l">venue</th><th>pos</th><th>rate bp/h</th><th>paid $</th><th>cumulative $</th></tr></thead>`;
    const rows = (v.payments || []).filter((p) => p.t >= since).map((p) => `<tr><td>${utcHour(p.t)}</td>`
      + `<td class="l venue-${p.venue}">${p.venue === "arcus" ? "ARC" : "RH"}${p.computed ? "*" : ""}</td>`
      + `<td>${signed(p.size, 4)}</td><td>${signed(p.rate_bps, 3)}</td>`
      + `<td class="${cls(p.usd)}">${signed(p.usd, 5)}</td><td class="${cls(p.cumulative)}">${signed(p.cumulative, 5)}</td></tr>`).join("");
    const empty = v.payments === null ? "" : `<tr><td colspan="6" class="muted">no payments in this window: no position was held through a settlement</td></tr>`;
    $("funding-payments").innerHTML = rows || empty ? head + `<tbody>${rows || empty}</tbody>` : "";
    drawFunding();
  }
  $("funding-window").addEventListener("change", renderFundingView);

  async function loadFunding() {
    try {
      const response = await fetch(`${API}funding?symbol=${encodeURIComponent(symbol())}`, { cache: "no-store" });
      if (!response.ok) return;
      const v = await response.json();
      if (v.symbol !== symbol()) return;
      fundingView = v;
      renderFundingView();
      fitCharts();
    } catch { /* next round */ }
  }

  // ---- Portfolio strip

  function renderPortfolio(s) {
    const b = s.balances;
    const total = b.arcus_equity === null || b.rh_collateral === null ? null : b.arcus_equity + b.rh_collateral;
    const side = (q) => (q > 1e-9 ? "long" : q < -1e-9 ? "short" : "flat");
    const leg = (name, q) => (q === null || q === undefined ? `${name} –` : `<span class="${side(q)}">${name} ${side(q) === "flat" ? "flat" : side(q) + " " + fmt(Math.abs(q), 4)}</span>`);
    const usd = (v, d = 2) => (v === null || v === undefined || Number.isNaN(v) ? "–" : "$" + signed(v, d));
    const cell = (label, value, sub, title) => `<div class="pf-cell" title="${esc(title)}"><span class="pf-label">${label}</span>`
      + `<span class="pf-value">${value}</span><span class="pf-sub">${sub}</span></div>`;
    const cells = [
      cell("Total equity", total === null ? "–" : "$" + fmt(total), `Arcus $${fmt(b.arcus_equity)} · Robinhood $${fmt(b.rh_collateral)}`,
        "Arcus account equity plus Robinhood collateral, each as its venue reports it. Every market trades on this one pair of accounts."),
    ];
    // Every market that trades or holds something, each with its own cap.
    const shown = s.markets.filter((x, i) => i === sel || x.armed || x.flattening || holds(x));
    for (const x of shown) {
      const p = x.position;
      const mid = x.rh ? (x.rh.bid + x.rh.ask) / 2 : null;
      const [st] = status(x);
      cells.push(cell(`${esc(x.symbol)} · ${st}`, `${leg("ARC", p.arcus)} · ${leg("RH", p.rh)}`,
        `${p.arcus === null || mid === null ? "–" : "$" + fmt(Math.abs(p.arcus) * mid)} of $${fmt(x.params.max_position_usd, 0)} cap`
          + (onTier(x) ? ` · ${onTier(x)}` : "")
          + ` · unhedged ${fmt(p.delta === null ? null : Math.abs(p.delta) < 5e-5 ? 0 : p.delta, 4)} · P&L ${x.pnl.total === null ? "–" : `<span class="${cls(x.pnl.total)}">${usd(x.pnl.total, 4)}</span>`}`,
        `${x.symbol} on both venues. The Robinhood leg hedges the Arcus one, so a hedged position nets to zero. The cap is ${x.symbol}'s own max position.`));
    }
    const totals = s.markets.map((x) => x.pnl.total);
    const sum = totals.every((v) => v !== null) ? totals.reduce((a, v) => a + v, 0) : null;
    cells.push(cell("P&L all markets", sum === null ? "–" : `<span class="${cls(sum)}">${usd(sum, 4)}</span>`,
      s.markets.map((x) => `${x.symbol} ${usd(x.pnl.total, 2)}`).join(" · "),
      "Each market's cash on both venues plus its open position at mids, Arcus fees and funding inside it, added up."));
    const left = s.order_budget, u = s.order_units_1h, floor = market().params.bn_min_budget;
    const tone = left === null ? "" : left < floor ? "bad" : left < 2 * floor ? "warn" : "";
    const net = u ? u.earned - u.spent : null;
    cells.push(cell("Arcus order units", left === null ? "–" : `<span class="${tone}">${Math.round(left).toLocaleString("en-US")} left</span>`,
      u ? `last hour: spent ${Math.round(u.spent).toLocaleString("en-US")} · earned ${Math.round(u.earned).toLocaleString("en-US")}`
        + ` · <span class="${net < 0 ? "bad" : "long"}">net ${net > 0 ? "+" : ""}${Math.round(net).toLocaleString("en-US")}</span>` : "–",
      "A lifetime allowance shared by every market: each Arcus place or modify spends one unit and every $1 traded on Arcus earns ten. "
        + `Below ${Math.round(floor).toLocaleString("en-US")} (${market().symbol}'s budget floor) its Binance repricing stops; below 1,000 every market halts.`));
    $("portfolio").innerHTML = cells.join("");
  }

  // ---- Positions, P&L, quotes, events

  function renderPositions(s) {
    const m = market(), p = m.position, sym = m.symbol;
    const side = (q) => (q === null ? "flat" : q > 1e-9 ? "long" : q < -1e-9 ? "short" : "flat");
    const mid = m.rh ? (m.rh.bid + m.rh.ask) / 2 : null;
    const usd = (q) => (q === null || mid === null ? "" : ` <span class="sub">$${fmt(Math.abs(q) * mid)}</span>`);
    const lot = m.spec ? m.spec.lot : 1e-4;
    const spread = p.holding_spread;
    const bps = (n, format = signed) => n == null ? "–" : `${format(n)} bps`;
    const taker = spread?.arcus_taker_share;
    const mix = taker == null ? "" : ` <span class="sub">· ${fmt(100 * taker, 0)}% taker</span>`;
    const rows = [
      [`Arcus ${sym}`, `<dd class="${side(p.arcus)}">${fmt(p.arcus, 4)}${usd(p.arcus)}</dd>`],
      [`Robinhood ${sym}`, `<dd class="${side(p.rh)}">${fmt(p.rh, 4)}${usd(p.rh)}</dd>`],
      ["Delta (unhedged)", `<dd class="${Math.abs(p.delta || 0) >= lot ? "bad" : "flat"}">${fmt(p.delta, 4)}</dd>`],
      ["Hedge in flight", `<dd>${p.in_flight === null ? "–" : fmt(p.in_flight, 4)}</dd>`],
      ["Unhedged for", `<dd class="${p.unhedged_s ? "bad" : ""}">${p.unhedged_s === null ? "–" : fmt(p.unhedged_s, 1) + "s"}</dd>`],
      ["Arcus entry", `<dd>${fmt(p.arcus_entry)}</dd>`],
      ["Robinhood entry", `<dd>${fmt(p.rh_entry)}</dd>`],
      ["Holding spread (net)", `<dd title="Entry spread after Arcus opening fees. Fees raise the basis of an Arcus long and lower the basis of an Arcus short.">${bps(spread?.net_bps)}</dd>`],
      ["Gross entry spread", `<dd title="Arcus average entry minus Robinhood average entry, divided by Robinhood average entry.">${bps(spread?.raw_bps)}</dd>`],
      ["Arcus opening fee", `<dd title="Actual opening fees and taker share on the Arcus quantity still held, checked against the venue position.">${bps(spread?.arcus_fee_bps, fmt)}${mix}</dd>`],
      ["Arcus fee rates", `<dd class="sub">maker ${bps(m.fees?.arcus_maker_bps, fmt)} · taker ${bps(m.fees?.arcus_taker_bps, fmt)}</dd>`],
    ];
    for (const x of s.markets) {
      if (x.symbol === sym || !holds(x)) continue;
      rows.push([`${x.symbol} (its own tab)`, `<dd class="sub" title="Traded and hedged in its own lane">Arcus ${fmt(x.position.arcus, 4)} · rh ${fmt(x.position.rh, 4)}</dd>`]);
    }
    $("positions").innerHTML = rows.map(([k, v]) => `<dt>${k}</dt>${v}`).join("");
  }

  function renderPnl(s) {
    const m = market(), p = m.pnl;
    $("pnl-sum").innerHTML = [
      ["Total since first fill", `<dd class="${cls(p.total)}">${p.total === null ? "–" : "$" + signed(p.total, 4)}</dd>`],
      ["of which Arcus fees", `<dd>$${fmt(p.fees_arcus, 4)}</dd>`],
      ["of which funding", `<dd class="${cls(p.funding_arcus + p.funding_rh)}">$${signed(p.funding_arcus + p.funding_rh, 4)}</dd>`],
      ["Open position marked", `<dd>${p.mark === null ? "–" : "$" + signed(p.mark, 4)}</dd>`],
      ["Funding carry", `<dd>${p.carry_usd_h === null ? "–" : "$" + signed(p.carry_usd_h, 5) + "/h"}</dd>`],
      ["Binance-led pick-offs (≥1 bp)", pickoffLine(m.symbol)],
    ].map(([k, v]) => `<dt>${k}</dt>${v}`).join("");
    const orders = m.orders.map((o) => `<tr><td class="side ${o.side === "bid" ? "buy" : "sell"}">${o.side}</td><td class="muted">${o.role.kind === "entry" ? "entry P" + o.role.pct : "exit"}${o.ioc ? " (taker)" : ""}</td>
      <td>${fmt(o.price)}</td><td>${fmt(o.qty, 4)}</td><td class="muted">${o.state}</td><td>${(o.age_ms / 1000).toFixed(0)}s</td></tr>`).join("");
    $("orders").innerHTML = `<thead><tr><th>side</th><th class="l">role</th><th>price</th><th>qty</th><th class="l">state</th><th>age</th></tr></thead>`
      + `<tbody>${orders || `<tr><td colspan="6" class="muted">none resting</td></tr>`}</tbody>`;
    const tradedSym = m.symbol;
    const gate = (g) => `${g.side === "bid" ? "buy" : "sell"} ${fmt(g.qty, 4)} ${g.role.kind === "exit" ? "close" : "P" + g.role.pct} at ${g.side === "bid" ? "≤" : "≥"} ${fmt(g.price)}`;
    const takeAt = m.take_at || [];
    const hold = m.params.take_persistence ? " · IOC hold 2 s" : "";
    const makerPlan = m.wanted.map((q) => `${q.side} ${fmt(q.qty, 4)} @ ${fmt(q.price)}`).join(" · ");
    const stopped = m.armed ? "" : " (not sent while stopped)";
    $("wanted").textContent = m.params.taker_only
      ? (takeAt.length ? `Taker only on ${tradedSym}${hold} · IOC levels · ` + takeAt.map(gate).join(" · ") + stopped
        : `Taker only on ${tradedSym}: nothing to take right now.`)
      : m.params.auto_maker
      ? `Auto Maker · ${makerPlan || "no eligible maker quote"} · IOC ${takeAt.length ? takeAt.map(gate).join(" · ") : "no eligible taker order"}${hold}${stopped}`
      : makerPlan ? `The band wants on ${tradedSym}: ${makerPlan}${stopped}`
      : "The band wants no quotes right now.";
  }

  // ---- Fill rows: this market's table and the all-markets one share them

  const cash = (v) => v == null ? "–" : signed(v, 4);
  const bp = (v) => v == null ? "–" : signed(v, 2);
  const emptyRow = (cols, msg) => `<tr><td colspan="${cols}" class="muted">${msg}</td></tr>`;
  const fillTime = (f) => {
    const time = new Date(f.ts).toISOString();
    return `<td title="${time}">${time.slice(5, 19).replace("T", " ")}</td>`;
  };
  function fillCells(f) {
    const buy = f.side === "bid";
    const kind = f.role === "MAKER" ? "maker" : f.role === "TAKER" ? "taker" : "";
    const hedge = f.hedged_qty <= 0 ? "–" : fmt(f.hedge_price, 3);
    const qty = fmt(f.qty, 4);
    const partial = f.hedged_qty > 0 && f.hedged_qty + 1e-9 < f.qty;
    const matched = partial ? `<span title="${fmt(f.hedged_qty, 4)} of ${qty} shares matched">${qty}<sup>†</sup></span>` : qty;
    const estimate = f.estimated_match ? '<sup title="Legacy hedge match inferred from timing, size and limit">≈</sup>' : "";
    const role = f.strategy_role === "exit" ? "exit" : f.strategy_role === "entry" ? "entry" : "";
    const plan = f.ewp_pct == null ? role || "–" : `EWP${Number(f.ewp_pct.toFixed(4))} ${role}`;
    return `<td class="side ${buy ? "buy" : "sell"}">${buy ? "buy" : "sell"}</td>
      <td>${fmt(f.price)}</td><td>${hedge}${estimate}</td>
      <td>${plan}</td><td class="${cls(f.intended_bps)}">${bp(f.intended_bps)}</td>
      <td class="${cls(f.gross_bps)}" title="Gross spread in USD ${cash(f.gross_usd)}">${bp(f.gross_bps)}</td>
      <td class="${cls(f.net_bps)}">${bp(f.net_bps)}</td><td class="${cls(f.net_usd)}">${cash(f.net_usd)}</td>
      <td>${matched}</td><td class="fee ${kind}">${kind || "–"}</td>
      <td title="Arcus fee on the full fill in USD ${fmt(f.arcus_fee, 4)}">${fmt(f.fees_usd, 4)}</td><td>${bp(f.lead_bps)}</td>`;
  }
  const FILL_HEAD = `<th class="l">Side</th>
      <th title="Arcus execution price">Arcus px</th><th title="Average matched Robinhood hedge execution price">RH px</th>
      <th title="EWP percentile recorded when the order was sent. New exits use the closing side's own percentile.">Plan EWP</th>
      <th title="Intended gross spread at the submitted order limit against the Robinhood depth anchor">Int. bp</th>
      <th title="Spread between the actual Arcus fill and its matched Robinhood hedge">Gross bp</th>
      <th title="Actual spread after both venues’ trading fees on the matched quantity">Net bp</th>
      <th>Net $</th><th>Qty</th><th>Type</th><th title="Trading fees on the matched quantity across both venues">Fees $</th>
      <th title="How far Robinhood trailed Binance when the fill arrived">BN bp</th>`;

  function renderSpreadReport(report) {
    const { days, trades } = report;
    const dayRows = days.map((d) => {
      const coverage = d.arcus_notional > 0 ? 100 * d.matched_arcus_notional / d.arcus_notional : 0;
      const estimate = d.estimated_matches > 0 ? '<sup title="Includes legacy hedge matches">≈</sup>' : "";
      return `<tr><td>${esc(d.day)}${estimate}</td>
        <td class="${cls(d.net_usd)}">${cash(d.net_usd)}</td><td class="${cls(d.net_bps)}">${bp(d.net_bps)}</td>
        <td class="${cls(d.gross_usd)}">${cash(d.gross_usd)}</td><td class="${cls(d.gross_bps)}">${bp(d.gross_bps)}</td>
        <td>${fmt(d.fees_usd, 4)}</td><td>${fmt(coverage, 1)}%</td><td>${d.fills}</td><td>${fmt(d.arcus_notional, 2)}</td></tr>`;
    }).join("");
    $("pnl-daily").innerHTML = `<thead><tr><th>Day</th><th>Net $</th><th title="Net spread dollars divided by matched Robinhood notional">Net bp</th>
      <th>Gross $</th><th>Gross bp</th><th title="Trading fees on the matched quantity across both venues">Fees $</th>
      <th title="Share of Arcus fill notional with an attributed Robinhood hedge">Matched</th>
      <th>Fills</th><th>Vol $</th></tr></thead>
      <tbody>${dayRows || emptyRow(9, "No fills in this window")}</tbody>`;
    const tradeRows = trades.map((f) => `<tr>${fillTime(f)}${fillCells(f)}</tr>`).join("");
    $("pnl-trades").innerHTML = `<thead><tr><th>Time</th>${FILL_HEAD}</tr></thead>
      <tbody>${tradeRows || emptyRow(13, "No fills in this window")}</tbody>`;
    const notes = [];
    if (days.some(d => d.estimated_matches > 0)) notes.push("≈ Legacy hedge match");
    if (trades.some(t => t.hedged_qty > 0 && t.hedged_qty + 1e-9 < t.qty)) notes.push("† Partially matched");
    $("pnl-status").textContent = notes.join(" · ");
  }

  // Every market's newest fills in one table, whichever market is shown.
  function renderAllTrades(report) {
    const trades = report.trades;
    const rows = trades.map((f) => `<tr data-sym="${esc(f.symbol)}">${fillTime(f)}<td class="l"><b>${esc(f.symbol)}</b></td>${fillCells(f)}</tr>`).join("");
    $("all-trades").innerHTML = `<thead><tr><th>Time</th><th class="l">Market</th>${FILL_HEAD}</tr></thead>
      <tbody>${rows || emptyRow(14, "No fills on any market in the last 14 days")}</tbody>`;
    $("all-trades-status").textContent = [
      trades.some((t) => t.estimated_match) ? "≈ Legacy hedge match" : null,
      trades.some((t) => t.hedged_qty > 0 && t.hedged_qty + 1e-9 < t.qty) ? "† Partially matched" : null,
    ].filter(Boolean).join(" · ");
  }

  let allTradesBusy = false;
  async function loadAllTrades() {
    if (document.hidden || allTradesBusy) return;
    allTradesBusy = true;
    try {
      const response = await fetch(API + "trades", { cache: "no-store" });
      if (!response.ok) throw new Error(response.statusText);
      renderAllTrades(await response.json());
    } catch {
      $("all-trades-status").textContent = "Recent trades unavailable. Retrying…";
    } finally {
      allTradesBusy = false;
    }
  }
  $("all-trades").addEventListener("click", (e) => {
    const tr = e.target.closest("tr[data-sym]");
    const i = tr && state ? state.markets.findIndex((m) => m.symbol === tr.dataset.sym) : -1;
    if (i < 0) return;
    select(i);
    window.scrollTo({ top: 0, behavior: "smooth" });
  });

  // ---- Binance-led pick-offs: maker fills taken while rh trailed Binance against us

  let pickoffs = null;
  async function loadPickoffs() {
    if (document.hidden) return;
    try {
      const response = await fetch(`${API}pickoffs`, { cache: "no-store" });
      if (response.ok) pickoffs = await response.json();
    } catch { /* keep the last counts */ }
  }

  function pickoffLine(sym) {
    const p = pickoffs?.markets?.[sym];
    if (!p) return "<dd>–</dd>";
    const w = (x) => `${x.fills} · $${fmt(x.usd, 2)}`;
    return `<dd class="${cls(-p.today.fills)}">today ${w(p.today)} / 7d ${w(p.d7)}</dd>`;
  }

  async function loadPnl() {
    if (!state || document.hidden) return;
    const sym = symbol();
    const request = ++pnlRequest;
    if (pnlSymbol !== sym) {
      pnlSymbol = sym;
      $("pnl-daily").innerHTML = "";
      $("pnl-trades").innerHTML = "";
      $("pnl-status").textContent = "Loading spread capture…";
    }
    try {
      const response = await fetch(`${API}pnl?symbol=${encodeURIComponent(sym)}`, { cache: "no-store" });
      if (!response.ok) throw new Error(response.statusText);
      const report = await response.json();
      if (request === pnlRequest && sym === symbol()) renderSpreadReport(report);
    } catch {
      if (request === pnlRequest && sym === symbol()) $("pnl-status").textContent = "Spread capture unavailable. Retrying…";
    }
  }

  function renderEvents(s) {
    const kind = (t) => (/disarm|halt|reject|fail|cannot/i.test(t) ? "halt" : /fill/i.test(t) ? "fill" : /hedge/i.test(t) ? "hedge" : "");
    $("log").innerHTML = s.notes.map((n) => `<div class="${kind(n.text)}"><span class="t">${clock(n.ts / 1000, true)}</span>${esc(n.text)}</div>`).join("");
  }

  // ---- Parameter form

  const form = $("params-form");
  const scalarFields = ["exit_pct", "max_position_usd", "requote_bps", "retreat_bps", "calm_pullback_bps", "min_requote_ms", "toward_hold_ms", "take_close_extra_bps", "take_open_extra_bps", "take_bps", "oracle_stall_move_bps", "hedge_slippage_bps", "depth_mult", "max_unhedged_s", "arcus_max_rtt_ms", "open_pause_min", "stale_ms",
    "auto_maker_post_bps", "auto_maker_pull_bps", "bn_trigger_bps", "bn_extra_bps", "bn_halflife_s", "bn_min_budget", "bn_release_ms", "bn_speed_bps", "bn_speed_ms", "ref_gap_min", "ref_gap_min_off_hours", "ref_gap_hold_min"];

  function renderTierRows() {
    $("tier-rows").innerHTML = tiers.map((t, i) => `<div class="tier-row">
      <label title="Entry percentile: sell at P, buy at 100 − P">P<input type="number" step="any" min="50.5" max="99.9" data-i="${i}" data-k="pct" value="${t.pct}"></label>
      <label title="Order clip in dollars, $10-$2,000 and no more than max position. Closes go in clips of the largest tier.">$<input type="number" step="any" min="10" max="2000" data-i="${i}" data-k="size_usd" value="${t.size_usd}"></label>
      <label><input type="checkbox" data-i="${i}" data-k="buy" ${t.buy ? "checked" : ""}> buy</label>
      <label><input type="checkbox" data-i="${i}" data-k="sell" ${t.sell ? "checked" : ""}> sell</label>
      ${tiers.length > 1 ? `<button type="button" data-remove="${i}">×</button>` : "<span></span>"}</div>`).join("");
  }

  // The form edits the market shown; Apply sends to the market it was filled for.
  let formSym = "", formParams = "";
  function fillForm(p) {
    formSym = symbol();
    formParams = JSON.stringify(p);
    $("params-sym").textContent = formSym;
    tiers = p.tiers.map((t) => ({ ...t }));
    renderTierRows();
    for (const k of scalarFields) form.elements[k].value = p[k];
    form.elements.take_persistence.checked = p.take_persistence;
    form.elements.take_close.checked = p.take_close;
    form.elements.take_open.checked = p.take_open;
    form.elements.bn_lead.checked = p.bn_lead;
    form.elements.bn_lead_required.checked = !!p.bn_lead_required;
    form.elements.bn_smooth.checked = p.bn_smooth;
    form.elements.guard_keep.checked = !!p.guard_keep;
    form.elements.retreat_cancel.checked = !!p.retreat_cancel;
    form.elements.arcus_rtt_by_action.checked = !!p.arcus_rtt_by_action;
    form.elements.hedge_overlap.checked = p.hedge_overlap;
    form.elements.hedge_cancel_settles.checked = p.hedge_cancel_settles;
    form.elements.hedge_bn_lead.checked = !!p.hedge_bn_lead;
    form.elements.ref_gap_filter.checked = !!p.ref_gap_filter;
    form.elements.ref_gap_hold.checked = !!p.ref_gap_hold;
    form.querySelectorAll("input.dirty").forEach((x) => x.classList.remove("dirty"));
    dirty = false;
  }

  form.addEventListener("input", (e) => {
    if (e.target.id === "tier-all-usd") return; // an edit only once set
    dirty = true;
    e.target.classList.add("dirty");
    $("params-msg").textContent = "unsaved edits";
    $("params-msg").className = "";
    const i = e.target.dataset?.i;
    if (i !== undefined) tiers[i][e.target.dataset.k] = e.target.type === "checkbox" ? e.target.checked : Number(e.target.value);
  });
  $("tier-rows").addEventListener("click", (e) => {
    const i = e.target.dataset?.remove;
    if (i === undefined) return;
    tiers.splice(Number(i), 1);
    dirty = true;
    renderTierRows();
  });
  // One clip for every tier, put in the boxes in place: other edits keep their marks.
  $("tier-all-set").addEventListener("click", () => {
    const usd = Number($("tier-all-usd").value), max = Number(form.elements.max_position_usd.value);
    const msg = $("params-msg");
    if ($("tier-all-usd").value === "" || !(usd >= 10 && usd <= 2000) || usd > max) {
      msg.textContent = `a clip is $10-$2,000 and no more than max position ($${fmt(max, 0)})`;
      msg.className = "err";
      return;
    }
    tiers.forEach((t) => { t.size_usd = usd; });
    $("tier-rows").querySelectorAll('input[data-k="size_usd"]').forEach((x) => { x.value = usd; x.classList.add("dirty"); });
    dirty = true;
    msg.textContent = "unsaved edits";
    msg.className = "";
  });
  $("tier-all-usd").addEventListener("keydown", (e) => {
    if (e.key === "Enter") { e.preventDefault(); $("tier-all-set").click(); }
  });
  $("tier-add").addEventListener("click", () => {
    if (tiers.length >= 4) return;
    tiers.push({ pct: 95, size_usd: 12, buy: true, sell: true });
    dirty = true;
    renderTierRows();
  });
  $("btn-discard").addEventListener("click", () => {
    if (state) fillForm(market().params);
    $("params-msg").textContent = "";
  });
  form.addEventListener("submit", (e) => {
    e.preventDefault();
    const m = state && state.markets.find((x) => x.symbol === formSym);
    if (!m) return;
    const p = { tiers };
    for (const k of scalarFields) p[k] = Number(form.elements[k].value);
    p.take_persistence = form.elements.take_persistence.checked;
    p.take_close = form.elements.take_close.checked;
    p.take_open = form.elements.take_open.checked;
    p.bn_lead = form.elements.bn_lead.checked;
    p.bn_lead_required = form.elements.bn_lead_required.checked;
    p.bn_smooth = form.elements.bn_smooth.checked;
    p.guard_keep = form.elements.guard_keep.checked;
    p.retreat_cancel = form.elements.retreat_cancel.checked;
    p.arcus_rtt_by_action = form.elements.arcus_rtt_by_action.checked;
    p.hedge_overlap = form.elements.hedge_overlap.checked;
    p.hedge_cancel_settles = form.elements.hedge_cancel_settles.checked;
    p.hedge_bn_lead = form.elements.hedge_bn_lead.checked;
    p.ref_gap_filter = form.elements.ref_gap_filter.checked;
    p.ref_gap_hold = form.elements.ref_gap_hold.checked;
    if (!(p.auto_maker_post_bps < p.auto_maker_pull_bps)) {
      const msg = $("params-msg");
      msg.textContent = "Auto Maker pull distance must exceed the post distance.";
      msg.className = "err";
      return;
    }
    postParams(formSym, p).then(() => {
      dirty = false;
      $("params-msg").textContent = `sent for ${formSym} — see Events for the result`;
      $("params-msg").className = "ok";
    }).catch((err) => {
      $("params-msg").textContent = err.message || String(err);
      $("params-msg").className = "err";
    });
  });

  // ---- Charts (shared series layout)

  // Flat reference lines off the live band: each tier's buy and sell level,
  // the exit pair and the median.
  function bandLines() {
    if (!state) return [];
    const m = market(), p = m.params, L = levelsOf(m, p.halflife_s);
    const out = [];
    [...p.tiers].sort((a, b) => a.pct - b.pct).forEach((t, i) => {
      const c = TIER_COLORS[i % TIER_COLORS.length];
      out.push({ label: `EWP${t.pct} buy`, v: lv(L, 100 - t.pct), stroke: c + "bb", dash: [8, 5] });
      out.push({ label: `EWP${t.pct} sell`, v: lv(L, t.pct), stroke: c + "bb", dash: [] });
    });
    for (const [side, action, sign] of [["bid", "buy", -1], ["ask", "sell", 1]]) {
      const edge = exitEdge(m, p.halflife_s, side);
      const mid = m.rh ? (m.rh.bid + m.rh.ask) / 2 : 0;
      const v = edge === null || mid <= 0 ? null : ((m.rh[side] * (1 + sign * edge / 1e4)) / mid - 1) * 1e4;
      out.push({ label: `exit ${action} P${p.exit_pct}`, v, stroke: EXIT_COLOR, dash: [3, 3] });
    }
    out.push({ label: "center P50", v: lv(L, 50), stroke: "#94a3b3", dash: [] });
    return out;
  }

  const valueFmt = (u, v) => (v === null || v === undefined ? "--" : v.toFixed(2));
  function spreadSeries(lines, ours, xfmt, auto = false) {
    const s = [
      { label: "Time", value: (u, v) => (v === null ? "--" : xfmt(v)) },
      { label: "arcus spr", stroke: "#b3261e", width: 1, value: valueFmt, points: { show: false } },
      { label: "rh spr", stroke: "#14632a", width: 1, value: valueFmt, points: { show: false } },
      { label: "basis", stroke: "#3b6fd4", width: 2, value: valueFmt, points: { show: false } },
      { label: "book bid", stroke: "#5a6b7d", width: 1, value: valueFmt, points: { show: false } },
      { label: "book ask", stroke: "#5a6b7d", width: 1, value: valueFmt, points: { show: false } },
    ];
    if (ours) {
      s.push({ label: "our buy", stroke: "#14632a", width: 2, dash: [2, 2], value: valueFmt, points: { show: false } });
      s.push({ label: "our sell", stroke: "#b3261e", width: 2, dash: [2, 2], value: valueFmt, points: { show: false } });
    }
    if (auto) {
      AUTO_TARGETS.forEach(({ label, stroke }) => s.push({ label, stroke, width: 1.5, dash: [8, 4], value: valueFmt, points: { show: false } }));
    }
    lines.forEach((l) => s.push({ label: l.label, stroke: l.stroke, width: 1, dash: l.dash, value: valueFmt, points: { show: false } }));
    return s;
  }

  // Our fills as vertical marks: amber maker, violet taker.
  function drawFills(u) {
    const m = market();
    if (!m || !m.fills.length) return;
    const ctx = u.ctx, x0 = u.scales.x.min, x1 = u.scales.x.max;
    ctx.save();
    ctx.lineWidth = 1.5 * devicePixelRatio;
    for (const f of m.fills) {
      const t = f.ts / 1000;
      if (t < x0 || t > x1) continue;
      const x = Math.round(u.valToPos(t, "x", true));
      ctx.strokeStyle = f.maker ? "#e8a13c" : "#7c3aed";
      ctx.beginPath();
      ctx.moveTo(x, u.bbox.top);
      ctx.lineTo(x, u.bbox.top + u.bbox.height);
      ctx.stroke();
    }
    ctx.restore();
  }

  function plotOpts(series, height, xfmt, zoom) {
    return {
      width: 10, height, series,
      bands: [{ series: [5, 4], fill: "rgba(90,107,125,0.10)" }],
      scales: { x: { time: true } },
      axes: [{ values: (u, xs) => xs.map(xfmt), space: 70 }, { size: 44 }],
      legend: { show: true },
      cursor: { drag: { x: !!zoom, y: false } },
      hooks: { draw: [drawFills] },
    };
  }

  // ---- Live chart: the five-minute tail, drawn from the pushed frames

  function emptyBuf() {
    const b = { t: [] };
    COLS.forEach((c) => { b[c] = []; });
    AUTO_SERIES.forEach(({ key }) => { b[key] = []; });
    AUTO_TARGETS.forEach(({ key }) => { b[key] = []; });
    return b;
  }

  // One frame point -> one chart point, all in bps of the rh mid. A dead feed
  // pushes nulls, so it reads as a hole rather than a quiet market.
  function pushPoint(buf, p) {
    const [t, ab, aa, rb, ra, ob, oa] = p;
    if (buf.t.length && t <= buf.t[buf.t.length - 1]) return;
    const rm = rb !== null && ra !== null ? (rb + ra) / 2 : null;
    const am = ab !== null && aa !== null ? (ab + aa) / 2 : null;
    const bps = (x) => (x !== null && rm ? (x / rm - 1) * 1e4 : null);
    buf.t.push(t);
    buf.a_spr.push(am ? (aa - ab) / am * 1e4 : null);
    buf.r_spr.push(rm ? (ra - rb) / rm * 1e4 : null);
    buf.basis.push(am && rm ? (am / rm - 1) * 1e4 : null);
    buf.bid.push(bps(ab));
    buf.ask.push(bps(aa));
    buf.ob.push(bps(ob));
    buf.oa.push(bps(oa));
    AUTO_SERIES.forEach(({ key }, i) => buf[key].push(p[7 + i] ?? null));
    AUTO_TARGETS.forEach(({ key }, i) => buf[key].push(bps(p[11 + i] ?? null)));
    let drop = 0;
    while (drop < buf.t.length && buf.t[drop] < t - LIVE_WINDOW_S) drop++;
    if (drop) {
      buf.t.splice(0, drop);
      COLS.forEach((c) => buf[c].splice(0, drop));
      AUTO_SERIES.forEach(({ key }) => buf[key].splice(0, drop));
      AUTO_TARGETS.forEach(({ key }) => buf[key].splice(0, drop));
    }
  }

  function liveHeight() {
    const side = document.querySelector("#centerpiece .cp-side");
    const col = document.querySelector("#centerpiece .cp-chart");
    const el = $("chart-live");
    const sb = side.getBoundingClientRect(), cb = col.getBoundingClientRect();
    if (!sb.height || Math.abs(sb.top - cb.top) > 2) return 300;
    const above = el.getBoundingClientRect().top - cb.top;
    const overhead = livePlot ? Math.max(0, livePlot.root.offsetHeight - livePlot.height) : 80;
    const autoHeight = $("auto-maker-panel").getBoundingClientRect().height;
    return Math.max(300, Math.min(760, Math.round(sb.height - above - overhead - autoHeight)));
  }

  function drawLive(force) {
    const buf = live[sel];
    if (!buf || !state || typeof uPlot === "undefined") return;
    if (document.hidden) return;
    const now = Date.now();
    const wait = LIVE_MIN_DRAW_MS - (now - lastLiveDraw);
    if (!force && wait > 0) {
      if (liveDrawTimer === null) liveDrawTimer = setTimeout(() => { liveDrawTimer = null; drawLive(false); }, wait);
      return;
    }
    if (liveDrawTimer !== null) { clearTimeout(liveDrawTimer); liveDrawTimer = null; }
    lastLiveDraw = now;
    const lines = bandLines();
    const auto = !$("auto-maker-panel").hidden;
    const sig = lines.map((l) => l.label).join("|") + `|${auto}`;
    const xfmt = (x) => clock(x, true);
    const data = [buf.t, ...COLS.map((c) => buf[c]), ...(auto ? AUTO_TARGETS.map(({ key }) => buf[key]) : []),
      ...lines.map((l) => buf.t.map(() => l.v))];
    const host = $("chart-live");
    if (!livePlot || sig !== liveSig) {
      livePlot?.destroy();
      host.textContent = "";
      livePlot = new uPlot(plotOpts(spreadSeries(lines, true, xfmt, auto), 300, xfmt, false), data, host);
      liveSig = sig;
      fitCharts();
    } else {
      livePlot.setData(data);
    }
    drawAutoMaker(buf, xfmt);
    liveDraws.push(now / 1000);
    while (liveDraws.length && liveDraws[0] < now / 1000 - 5) liveDraws.shift();
    const span = liveDraws.length > 1 ? liveDraws[liveDraws.length - 1] - liveDraws[0] : 0;
    $("live-rate").textContent = span > 0 ? ((liveDraws.length - 1) / span).toFixed(1) + " Hz" : "";
  }
  document.addEventListener("visibilitychange", () => { if (!document.hidden) drawLive(true); });

  function drawAutoMaker(buf, xfmt) {
    const host = $("chart-auto-maker");
    if ($("auto-maker-panel").hidden) {
      autoPlot?.destroy();
      autoPlot = null;
      return;
    }
    const data = [buf.t, ...AUTO_SERIES.map(({ key }) => buf[key])];
    if (autoPlot) {
      autoPlot.setData(data);
      return;
    }
    const series = [{ label: "Time", value: (u, v) => v == null ? "--" : xfmt(v) },
      ...AUTO_SERIES.map(({ key, ...s }) => ({ ...s, value: valueFmt, points: { show: false } }))];
    autoPlot = new uPlot({ width: 10, height: 155, series,
      scales: { x: { time: true } },
      axes: [{ values: (u, xs) => xs.map(xfmt), space: 70 }, { size: 44, values: (u, vs) => vs.map((v) => `${v} bp`) }],
      cursor: { drag: { x: false, y: false } },
    }, data, host);
    fitCharts();
  }

  // ---- Ladders and quote bar, at frame cadence

  const atPx = (a, b) => Math.abs(a - b) < 5e-6;

  function ladder(el, book, marks, ref) {
    if (!book || (!book.bids.length && !book.asks.length)) {
      el.innerHTML = `<tr class="empty"><td colspan="2">no book</td></tr>`;
      return;
    }
    const maxSz = Math.max(1e-12, ...book.bids.map((l) => l[1]), ...book.asks.map((l) => l[1]));
    const row = (l, side) => {
      if (!l) return `<tr class="${side}"><td class="px">&nbsp;</td><td class="sz"></td></tr>`;
      const key = l[0].toFixed(2);
      const mine = marks[side][key] ? " " + marks[side][key] : "";
      const isRef = ref?.[side] && atPx(ref[side].px, l[0]) ? " ref-anchor" : "";
      return `<tr class="${side}${mine}${isRef}"><td class="px">${key}</td><td class="sz">${size(l[1])}<div class="bar" data-w="${Math.min(100, l[1] / maxSz * 100).toFixed(1)}"></div></td></tr>`;
    };
    const asks = [];
    for (let i = LADDER_ROWS - 1; i >= 0; i--) asks.push(row(book.asks[i], "ask"));
    const bids = [];
    for (let i = 0; i < LADDER_ROWS; i++) bids.push(row(book.bids[i], "bid"));
    let spread = `<tr class="mid"><td colspan="2">–</td></tr>`;
    if (book.asks[0] && book.bids[0]) {
      const a = book.asks[0][0], b = book.bids[0][0];
      spread = `<tr class="mid"><td colspan="2">spread ${(a - b).toFixed(2)} · ${((a - b) / ((a + b) / 2) * 1e4).toFixed(2)} bps</td></tr>`;
    }
    el.innerHTML = asks.join("") + spread + bids.join("");
    // Widths through the CSSOM: the page's CSP refuses inline style attributes.
    el.querySelectorAll(".bar").forEach((b) => { b.style.width = b.dataset.w + "%"; });
  }

  // The rh level each side of the band is priced from (the frame's `ref`): the
  // touch walked to depth_mult × the largest clip, and that price after any
  // Binance lead. Its row is outlined on the Robinhood ladder; this line, shared
  // above both ladders, says how far it sits from the touch and why.
  function refDetail(ref, book) {
    if (!ref) return "";
    const shown = (side, px) => (book?.[side + "s"] || []).slice(0, LADDER_ROWS).some((l) => atPx(l[0], px));
    const part = (side) => {
      const r = ref[side];
      const notes = [`${signed((r.px / r.touch - 1) * 1e4, 1)} bp vs touch`];
      if (r.thin) notes.push("thin: rh holds less than that, priced at its deepest level");
      else if (!shown(side, r.px)) notes.push(`past the ${LADDER_ROWS} levels shown`);
      if (!atPx(r.led, r.px)) notes.push(`Binance lead moves it to ${fmt(r.led)}`);
      return `<span><span class="qb-lab">${side}</span> <b>${fmt(r.px)}</b> <i>${notes.join(" · ")}</i></span>`;
    };
    const depth = ref.mult > 0 ? `×${fmt(ref.mult, 1)} clip · ${size(ref.qty)} deep` : "depth off · the touch";
    return `<span class="qb-lab">EWP ref · rh ${depth}</span>${part("bid")}${part("ask")}`;
  }

  function ourMarks(orders) {
    const out = { bid: {}, ask: {} };
    for (const o of orders || []) {
      if (o.ioc) continue;
      const key = o.price.toFixed(2);
      out[o.side][key] = o.role.kind === "exit" ? "mine-exit" : "mine";
    }
    return out;
  }

  function renderFrame() {
    const m = frame.markets[sel];
    if (!m) return;
    const lane = state ? state.markets[sel] : null;
    const age = (d) => (d ? `<span class="age">${(d.age_ms / 1000).toFixed(1)}s</span>` : "");
    $("ladder-title-arcus").innerHTML = `Arcus ${esc(m.symbol)}${age(m.arcus)}`;
    $("ladder-title-rh").innerHTML = `Robinhood ${esc(m.symbol)}${age(m.rh)}`;
    ladder($("ladder-arcus"), m.arcus, ourMarks(m.orders));
    ladder($("ladder-rh"), m.rh, { bid: {}, ask: {} }, m.ref);
    $("ref-detail").innerHTML = refDetail(m.ref, m.rh);
    updateQuoteBar(m, lane);
    renderAutoMakerSides(m, lane);
  }

  function renderAutoMakerSides(m, lane) {
    if (!lane?.params.auto_maker) return;
    const position = lane.position.arcus;
    const orders = m.orders || [];
    $("auto-maker-sides").innerHTML = [["bid", "Buy", "maker_buy"], ["ask", "Sell", "maker_sell"]].map(([side, label, key]) => {
      const gate = m.auto_maker?.[side];
      const order = orders.find((o) => !o.ioc && o.side === side);
      const closing = side === "bid" ? position < 0 : position > 0;
      const reason = !lane.armed ? "Stopped" : order?.state === "Cancelling" ? "Pulling"
        : order?.state === "Open" ? "Resting" : order?.state === "Placing" ? "Posting"
        : !lane.params[key] ? "Maker side off" : lane.exit_only && !closing ? "Exit only"
        : !gate ? "No eligible quote" : gate.gap_bps <= gate.limit_bps + 1e-9 ? "In range" : "Waiting";
      const role = gate?.role.kind === "exit" ? " exit" : gate ? ` EWP${fmt(gate.role.pct, 0)}` : "";
      const gap = gate ? `${fmt(gate.gap_bps)} bp · ` : "";
      const detail = gate ? `EWP quote $${fmt(gate.quote_px)}. External Arcus price $${fmt(gate.book_px)}. Active distance limit ${fmt(gate.limit_bps)} bp.` : "";
      return `<span class="${side}" title="${detail}"><b>${label}${role}</b> ${gap}${reason}</span>`;
    }).join("");
  }

  // The one-line answer to "is our order at the front?": the Arcus touch in
  // bps of the rh mid, both spreads, and each resting order with its distance
  // in ticks from the touch.
  function updateQuoteBar(m, lane) {
    const el = $("quote-bar");
    const [, ab, aa, rb, ra] = m.pt;
    if (ab === null || aa === null || rb === null || ra === null) { el.innerHTML = `<span class="qb off"><b>books</b>waiting</span>`; return; }
    const rm = (rb + ra) / 2, tk = tick();
    const bps = (px) => (px / rm - 1) * 1e4;
    const sgn = (v) => (v >= 0 ? "+" : "") + v.toFixed(1);
    const cell = (lab, val, c) => `<span class="qb${c ? " " + c : ""}"><b>${lab}</b>${val}</span>`;
    let html = cell("book bid", sgn(bps(ab))) + cell("ask", sgn(bps(aa)))
      + cell("spr", ((aa - ab) / rm * 1e4).toFixed(1) + "bp") + cell("rh spr", ((ra - rb) / rm * 1e4).toFixed(1) + "bp")
      + `<span class="qb-sep"></span>`;
    const orders = (m.orders || []).filter((o) => !o.ioc);
    if (lane && !lane.armed && !orders.length) {
      el.innerHTML = html + cell("stopped", "", "off");
      return;
    }
    [["bid", "our buy"], ["ask", "our sell"]].forEach(([side, lab]) => {
      const o = orders.find((x) => x.side === side && x.role.kind === "entry");
      if (!o) { html += cell(lab, "—", "off"); return; }
      const touch = side === "bid" ? ab : aa;
      const behind = Math.round(Math.abs(o.price - touch) / tk);
      const gap = Math.round(Math.abs(o.price - (side === "bid" ? aa : ab)) / tk);
      const [st, c] = behind === 0 && gap === 1 ? ["FRONT", "ok"] : behind === 0 ? [`touch·gap ${gap}t`, "warn"] : [`${behind}t behind`, "bad"];
      html += cell(lab, `${sgn(bps(o.price))} <i>${st}</i>`, c);
    });
    const x = orders.find((o) => o.role.kind === "exit");
    if (x) html += cell("close", sgn(bps(x.price)), "exit");
    if (lane && !lane.armed && lane.wanted.length) {
      html += `<span class="qb-sep"></span>` + cell("wants", lane.wanted.map((q) => `${q.side === "bid" ? "buy" : "sell"} ${sgn(bps(q.price))}`).join(" · "), "want");
    }
    el.innerHTML = html;
  }

  // ---- Live socket

  let socketRetry = 1000;
  function connect() {
    const url = (location.protocol === "https:" ? "wss://" : "ws://") + location.host + API + "live";
    let ws;
    try { ws = new WebSocket(url); } catch { setTimeout(connect, socketRetry); return; }
    ws.onopen = () => { socketRetry = 1000; };
    ws.onmessage = (e) => {
      let msg;
      try { msg = JSON.parse(e.data); } catch { return; }
      if (msg.type === "seed") {
        msg.markets.forEach((m, i) => {
          live[i] = emptyBuf();
          m.points.forEach((p) => pushPoint(live[i], p));
        });
        drawLive(true);
      } else if (msg.type === "frame") {
        frame = msg;
        msg.markets.forEach((m, i) => {
          if (!live[i]) live[i] = emptyBuf();
          pushPoint(live[i], m.pt);
        });
        renderFrame();
        drawLive(false);
      }
    };
    ws.onclose = () => {
      $("live-rate").textContent = "reconnecting";
      setTimeout(connect, socketRetry);
      socketRetry = Math.min(socketRetry * 2, 10_000);
    };
  }

  // ---- History chart

  function wireZoom(u) {
    u.hooks.setSelect = (u.hooks.setSelect || []).concat((p) => {
      if (p.select.width > 0) longZoom = { min: p.posToVal(p.select.left, "x"), max: p.posToVal(p.select.left + p.select.width, "x") };
    });
    u.over.addEventListener("dblclick", () => { longZoom = null; });
  }

  function drawHistory() {
    if (!spreadHist || !state || typeof uPlot === "undefined") return;
    const lines = bandLines();
    const sig = lines.map((l) => l.label).join("|") + "|" + spreadHist.window_s;
    const xfmt = spreadHist.window_s > 14_400 ? dayClock : (x) => clock(x, false);
    const t = spreadHist.t;
    // The first five columns are the books; the reference columns after
    // them are drawn by drawRefs.
    const data = [t, ...spreadHist.cols.slice(0, 5), ...lines.map((l) => t.map(() => l.v))];
    const host = $("chart-long");
    if (!longPlot || sig !== longSig) {
      longPlot?.destroy();
      host.textContent = "";
      longPlot = new uPlot(plotOpts(spreadSeries(lines, false, xfmt), 240, xfmt, true), data, host);
      wireZoom(longPlot);
      longSig = sig;
      fitCharts();
    } else {
      longPlot.setData(data);
      if (longZoom) longPlot.setScale("x", longZoom);
    }
    const step = spreadHist.step_s;
    $("history-note").textContent = `${spreadHist.symbol} · ${step < 60 ? step + " s" : step / 60 + " min"} means · drag to zoom, double-click to reset`;
    drawRefs(xfmt);
  }

  // Each venue's mark and book mid against its own reference (Arcus oracle,
  // Robinhood index), and the reference basis beside the book basis, in bp.
  // Arcus funding is charged on its book against the oracle; rh's on its
  // book against the index. A line breaks while its reference is missing.
  const REF_SERIES = [
    { label: "ARC mark−oracle", stroke: "#b3261e", width: 1.5, col: 5 },
    { label: "ARC book−oracle", stroke: "#b3261e", width: 1, dash: [4, 3], col: 6 },
    { label: "RH mark−index", stroke: "#14632a", width: 1.5, col: 7 },
    { label: "RH book−index", stroke: "#14632a", width: 1, dash: [4, 3], col: 8 },
    { label: "ref basis", stroke: "#7c3aed", width: 2, col: 9 },
    { label: "book basis", stroke: "#3b6fd4", width: 1, col: 2 },
  ];
  let refsPlot = null, refsSig = "";
  function drawRefs(xfmt) {
    const t = spreadHist.t;
    const data = [t, ...REF_SERIES.map((r) => spreadHist.cols[r.col] || t.map(() => null))];
    const host = $("chart-refs");
    const sig = String(spreadHist.window_s);
    if (!refsPlot || sig !== refsSig) {
      refsPlot?.destroy();
      host.textContent = "";
      const series = [{ label: "Time", value: (u, v) => (v === null ? "--" : xfmt(v)) },
        ...REF_SERIES.map((r) => ({ label: r.label, stroke: r.stroke, width: r.width, dash: r.dash, value: valueFmt, points: { show: false } }))];
      refsPlot = new uPlot({
        width: 10, height: 200, series,
        scales: { x: { time: true } },
        axes: [{ values: (u, xs) => xs.map(xfmt), space: 70 }, { size: 44 }],
        legend: { show: true },
        cursor: { drag: { x: true, y: false } },
      }, data, host);
      refsSig = sig;
      fitCharts();
    } else {
      refsPlot.setData(data);
    }
    const known = t.length - (spreadHist.cols[9] || []).filter((v) => v === null).length;
    $("refs-note").textContent = `${spreadHist.symbol} · bp · ${known ? "" : "no reference prices logged in this window yet · "}drag to zoom`;
  }

  async function loadHistory() {
    try {
      const w = $("spread-window").value;
      const response = await fetch(`${API}history?symbol=${encodeURIComponent(symbol())}&window=${w}`, { cache: "no-store" });
      if (!response.ok) return;
      const h = await response.json();
      if (h.symbol !== symbol()) return;
      spreadHist = h;
      drawHistory();
    } catch { /* next round */ }
  }

  // ---- Sizing

  let fitQueued = false;
  function fitCharts() {
    if (fitQueued) return;
    fitQueued = true;
    requestAnimationFrame(() => {
      fitQueued = false;
      const fit = (plot, id, h) => {
        if (!plot) return;
        const w = $(id).clientWidth;
        if (w > 0 && (Math.abs(plot.width - w) > 2 || Math.abs(plot.height - h) > 4)) plot.setSize({ width: w, height: h });
      };
      fit(livePlot, "chart-live", liveHeight());
      fit(autoPlot, "chart-auto-maker", 155);
      fit(longPlot, "chart-long", 240);
      fit(refsPlot, "chart-refs", 200);
      fit(fundingPlot, "chart-funding", 140);
    });
  }
  addEventListener("resize", fitCharts);

  // ---- State poll

  function renderState(s) {
    renderHeader(s);
    renderPortfolio(s);
    renderVenues(s);
    renderTierStrip(s);
    renderEdge(s);
    renderBand(s);
    renderFunding(s);
    renderPositions(s);
    renderPnl(s);
    renderEvents(s);
  }

  async function loadState() {
    try {
      const response = await fetch(API + "state", { cache: "no-store" });
      if (!response.ok) throw new Error(response.statusText);
      const s = await response.json();
      if (!s.markets) return;
      if (state && s.now < state.now) return;
      const first = state === null;
      state = s;
      if (first) {
        const want = decodeURIComponent(location.hash.slice(1)).toUpperCase();
        const i = s.markets.findIndex((m) => m.symbol === want);
        sel = i >= 0 ? i : Math.max(0, s.markets.findIndex((m) => m.armed));
      }
      renderState(s);
      // Refill only when the shown market's params changed, and never under a
      // box being typed in: rebuilding the tier rows took the cursor away.
      const p = market().params, typing = form.contains(document.activeElement) && document.activeElement.matches("input[type=number]");
      if (first || (!dirty && !typing && JSON.stringify(p) !== formParams)) fillForm(p);
      if (first) { loadHistory(); loadFunding(); loadPnl(); loadAllTrades(); loadPickoffs(); drawLive(true); }
      fitCharts();
    } catch (error) {
      const box = $("alert");
      box.hidden = false;
      box.className = "alert bad";
      box.textContent = `Lost the app: ${error.message || error}`;
    }
  }

  loadState();
  setInterval(loadState, 700);
  setInterval(loadHistory, 30_000);
  setInterval(loadFunding, 60_000);
  setInterval(loadPnl, 15_000);
  setInterval(loadPickoffs, 15_000);
  setInterval(loadAllTrades, 15_000);
  document.addEventListener("visibilitychange", loadPnl);
  document.addEventListener("visibilitychange", loadAllTrades);
  connect();
})();
