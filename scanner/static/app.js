// Station page (Section 5). State comes over the WebSocket; keys are read by event.code and sent
// as actions; search, review and the key test are handled here and through the /api endpoints.
"use strict";

const $ = (id) => document.getElementById(id);
let state = null;
let socket = null;
let view = "scan";          // "scan" or "review" while a session is on
let setCode = "";
let search = { open: false, text: "", foil: false, results: [], on: 0, timer: null };
let editor = null;          // the entry being edited in the review
let settingsOpen = false;
let review = null;

// ------------------------------------------------------------------ helpers

function money(cents) {
  return cents == null ? "—" : "$" + (cents / 100).toFixed(2);
}
function el(tag, attrs = {}, ...children) {
  const e = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k === "class") e.className = v;
    else if (k.startsWith("on")) e.addEventListener(k.slice(2), v);
    else e.setAttribute(k, v);
  }
  for (const c of children) e.append(c instanceof Node ? c : document.createTextNode(c == null ? "" : String(c)));
  return e;
}
function show(id, on) { $(id).classList.toggle("hidden", !on); }
async function api(method, path, body) {
  const res = await fetch(path, {
    method, headers: { "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(data.detail || res.statusText);
  return data;
}
function finishName(f) { return f === "FO" ? "Foil" : "Non-foil"; }

// ------------------------------------------------------------------ WebSocket

function connect() {
  const proto = location.protocol === "https:" ? "wss" : "ws";
  socket = new WebSocket(`${proto}://${location.host}/ws`);
  socket.onopen = () => { $("conn").textContent = ""; };
  socket.onclose = () => { $("conn").textContent = "reconnecting…"; setTimeout(connect, 1000); };
  socket.onmessage = (ev) => {
    state = JSON.parse(ev.data);
    const p = state.session && state.session.pending;
    const frame = p ? p.frame : null;
    if (frame !== null && frame !== speed.pendingFrame) speed.shownAt = performance.now();
    speed.pendingFrame = frame;
    render();
    speedShown();
  };
}
function send(action) {
  if (socket && socket.readyState === WebSocket.OPEN) socket.send(JSON.stringify({ action }));
}

// ------------------------------------------------------------------ speed test (M3a)
// The page reports to /api/timings how long a new match takes to show (message to card image
// drawn) and, every 5 s while scanning, the 95th-percentile time between drawn frames.

const speed = { pendingFrame: null, shownAt: null, frames: [], last: null };
function report(step, ms) {
  fetch("/api/timings", { method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ step, ms }) }).catch(() => {});
}
function speedShown() {
  if (speed.shownAt === null) return;
  const img = $("best-image");
  if (img.getAttribute("src") && !img.complete) return;   // reported by the load event
  report("page_show", performance.now() - speed.shownAt);
  speed.shownAt = null;
}
function speedFrame(t) {
  if (speed.last !== null && view === "scan" && state && state.session) speed.frames.push(t - speed.last);
  speed.last = t;
  requestAnimationFrame(speedFrame);
}
setInterval(() => {
  const f = speed.frames.sort((a, b) => a - b);
  if (f.length > 20) report("page_frame", f[Math.floor(f.length * 0.95)]);
  speed.frames = [];
}, 5000);

// ------------------------------------------------------------------ rendering

function render() {
  if (!state) return;
  const mode = $("mode");
  mode.textContent = state.mode === "dev" ? "DEV MODE" : "LIVE";
  mode.className = "badge " + state.mode;
  const s = state.session;
  const onSession = !!s;
  const finished = onSession && s.state === "closed";
  show("start", !onSession);
  show("scan", onSession && !finished && view === "scan");
  show("review", onSession && !finished && view === "review");
  show("finished", finished);
  show("btn-search", onSession && !finished);
  show("btn-scan", onSession && !finished && view === "review");
  show("btn-review", onSession && !finished && view === "scan");
  $("title").textContent = onSession ? `Scanning ${s.set_code}` : "Scanning station";
  if (!onSession) renderStart();
  else if (finished) $("finished-text").textContent = `Intake sheet written: ${s.sheet}. ` +
    "Ingest it from the TUI ([1]) to list it.";
  else if (view === "scan") renderScan(s);
  else if (review === null || review.version !== state.version) loadReview();
}

function renderStart() {
  const st = state.starting;
  const r = state.resume;
  show("resume", !!r && !st);
  show("new", !r && !st);
  show("starting", !!st);
  if (r) {
    const t = r.totals;
    $("resume-text").textContent = `${r.set_code}: ${r.entries} entries, ${t.copies} copies, ${money(t.value_cents)}` +
      (r.stale ? ". Prices are over 24 hours old and will be refreshed." : ".");
  }
  $("set-input").textContent = setCode || "\u00a0";
  const recent = $("recent-sets");
  recent.replaceChildren(...state.recent_sets.map((c) =>
    el("button", { onclick: () => { setCode = c; render(); } }, c)));
  if (st) {
    const titles = { catalog: "Building the catalog and prices…", prices: "Refreshing prices…",
      hashes: "Loading reference hashes…", error: "Could not start" };
    $("starting-title").textContent = titles[st.stage] || "Starting…";
    $("starting-bar").style.width = st.total ? `${(100 * st.done / st.total).toFixed(0)}%` : (st.stage === "error" ? "0" : "15%");
    $("starting-text").textContent = st.error || (st.total ? `Preparing hashes: ${st.done} / ${st.total}` : "");
    show("btn-starting-back", st.stage === "error");
  }
}

const PHASES = { empty: ["Mat empty", "ok"], clearing: ["Checking mat", ""], moving: ["Moving", "warn"],
  settled: ["Matched", "ok"], held: ["Waiting", "warn"], waiting: ["Lift the card", ""] };
const STATUSES = { matched: ["Match", "ok"], ambiguous: ["Check candidates", "warn"],
  no_match: ["No match in this set", "bad"] };

function renderScan(s) {
  const cam = $("camera");
  if (!cam.getAttribute("src")) cam.src = "/stream.mjpg";
  const [pText, pCls] = PHASES[state.phase] || [state.phase, ""];
  $("phase").textContent = state.camera.ended ? `${pText} · deck ended` : pText;
  $("phase").className = "tag " + pCls;
  const t = s.totals;
  $("totals").replaceChildren(
    el("span", {}, el("b", {}, t.copies), " copies"),
    el("span", {}, el("b", {}, t.distinct), " cards"),
    el("span", {}, el("b", {}, money(t.value_cents)), " value"),
    el("span", { class: "dim" }, el("b", {}, t.aside), " set aside"));
  $("recent").replaceChildren(...s.recent.map((e) => el("li", { class: e.kind },
    el("span", { class: "q" }, e.quantity + "×"),
    el("span", { class: "grow" }, e.kind === "aside"
      ? `Set aside${e.name ? ": " + e.name : ""} (${e.reason.replace("_", " ")})`
      : `${e.name} #${e.number}${e.finish === "FO" ? " foil" : ""}${e.search ? " (search)" : ""}`),
    e.warning ? el("span", { class: "w" }, "⚠") : "",
    el("span", { class: "dim" }, e.kind === "confirm" ? money(e.price_cents) : ""))));

  const p = s.pending;
  const status = $("status");
  if (!p) {
    status.textContent = ""; status.className = "tag hidden";
    $("gap").textContent = "";
    $("best-image").removeAttribute("src");
    $("best-name").textContent = state.phase === "waiting" ? "Lift the card off the mat" : "Place a card on the mat";
    $("best-detail").textContent = ""; $("best-finish").textContent = ""; $("best-price").textContent = "";
    $("candidates").replaceChildren();
  } else {
    const [sText, sCls] = STATUSES[p.status] || [p.status, ""];
    status.textContent = sText; status.className = "tag " + sCls;
    const best = p.candidates[0];
    $("gap").textContent = best ? `distance ${best.distance}` + (p.gap != null ? ` · gap ${p.gap}` : "") : "";
    const showCard = p.candidates.length && (p.status !== "no_match" || p.stepped);
    const c = showCard ? p.candidates[p.highlight] : null;
    if (c) {
      if (c.image) $("best-image").src = c.image; else $("best-image").removeAttribute("src");
      $("best-name").textContent = c.name;
      $("best-detail").textContent = `${s.set_code} #${c.number}` + (p.highlight ? ` · candidate ${p.highlight + 1}` : "");
      $("best-finish").textContent = finishName(c.finish);
      $("best-price").textContent = c.sold ? money(c.price_cents) : `Not sold in ${finishName(c.finish).toLowerCase()}`;
      $("best-price").className = c.sold ? "" : "warn";
    } else {
      $("best-image").removeAttribute("src");
      $("best-name").textContent = "No match in this set";
      $("best-detail").textContent = "+ sets it aside · * steps through the closest · search";
      $("best-finish").textContent = finishName(p.foil ? "FO" : "NF");
      $("best-price").textContent = "";
    }
    $("best-finish").className = p.foil ? "foil" : "";
    $("candidates").replaceChildren(...p.candidates.map((cd, i) => el("div",
      { class: "cand" + (showCard && i === p.highlight ? " on" : "") },
      cd.image ? el("img", { src: cd.image, alt: cd.name }) : "", `#${cd.number} · ${cd.distance}`)));
  }
  $("qty").textContent = s.quantity;
  $("qty").className = s.typed ? "typed" : "";
  const msg = $("message");
  if (s.held) { msg.textContent = "Previous card not confirmed: confirm, set aside (+) or discard (Esc) it."; msg.className = "warn"; }
  else if (state.message && Date.now() / 1000 - state.message.at < 8) {
    msg.textContent = state.message.text; msg.className = state.message.level;
  } else { msg.textContent = ""; msg.className = ""; }
}

// ------------------------------------------------------------------ on-page keyboards

function buildKeyboard(container, keys, onKey) {
  container.replaceChildren(...keys.map((k) => {
    const label = { " ": "Space", "⌫": "⌫", "CLR": "Clear" }[k] || k;
    return el("button", { class: k.length > 1 && k !== "⌫" ? "wide2" : "",
      onclick: () => onKey(k) }, label);
  }));
}
const LETTERS = [..."1234567890QWERTYUIOPASDFGHJKL'ZXCVBNM,-"];

function setKey(k) {
  if (k === "⌫") setCode = setCode.slice(0, -1);
  else if (k === "CLR") setCode = "";
  else if (/^[A-Z0-9]$/.test(k) && setCode.length < 8) setCode += k;
  render();
}

// ------------------------------------------------------------------ search

function openSearch() {
  if (!state || !state.session) return;
  search = { open: true, text: "", foil: !!(state.session.pending && state.session.pending.foil),
    results: [], on: 0, timer: null };
  renderSearch(); show("search", true);
}
function closeSearch() {
  const keep = search.keepEditor;
  search.open = false; search.replace = null; search.keepEditor = null;
  show("search", false);
  if (keep && !editor) { editor = keep; renderEditor(); show("editor", true); }
}
function searchKey(k) {
  if (k === "⌫") search.text = search.text.slice(0, -1);
  else if (k === "CLR") search.text = "";
  else search.text += k.toLowerCase();
  clearTimeout(search.timer);
  search.timer = setTimeout(runSearch, 150);
  renderSearch();
}
async function runSearch() {
  if (!search.text.trim()) { search.results = []; renderSearch(); return; }
  try { search.results = await api("GET", "/api/search?q=" + encodeURIComponent(search.text)); }
  catch (e) { search.results = []; }
  search.on = 0; renderSearch();
}
function renderSearch() {
  $("search-input").textContent = search.text || "\u00a0";
  $("search-foil").textContent = search.foil ? "Foil" : "Non-foil";
  $("search-foil").classList.toggle("selected", search.foil);
  $("search-results").replaceChildren(...search.results.map((r, i) => el("div", {
    class: "res" + (i === search.on ? " on" : ""), onclick: () => pick(r) },
    r.image ? el("img", { src: r.image, alt: r.name }) : "", `${r.name} #${r.number}`,
    (search.foil ? r.foil_sold : r.sold) ? "" : el("div", { class: "warn" }, "not sold"))));
}
async function pick(r) {
  try {
    const res = await api("POST", "/api/pick", { scryfall_id: r.scryfall_id, finish: search.foil ? "FO" : "NF" });
    if (res.ok) closeSearch(); else alertIn("search-input", res.message);
  } catch (e) { alertIn("search-input", e.message); }
}
function alertIn(id, text) { $(id).textContent = text; setTimeout(renderSearch, 1500); }

// ------------------------------------------------------------------ review

async function loadReview() {
  const v = state.version;
  try { review = await api("GET", "/api/review"); review.version = v; } catch (e) { return; }
  renderReview();
}
function renderReview() {
  const r = review;
  const t = r.totals;
  $("review-totals").textContent = `${t.copies} copies · ${t.distinct} cards · ${money(t.value_cents)} · ${t.aside} set aside`;
  $("review-flags").textContent = r.flags
    ? `${r.flags} card${r.flags > 1 ? "s" : ""} out of shelf order: move ${r.flags > 1 ? "them" : "it"} as shown before the stack goes in the box.`
    : "The stack is in shelf order.";
  $("review-flags").className = r.flags ? "warn" : "dim";
  show("btn-review-done", r.state === "open");
  show("btn-finish", r.state === "reviewed");
  $("review-table").tBodies[0].replaceChildren(...r.confirmed.map((e, i) => el("tr",
    { class: e.flag ? "flagged" : "", onclick: () => openEditor(e) },
    el("td", {}, i + 1), el("td", {}, e.name + (e.search ? " (search)" : "")), el("td", {}, e.number),
    el("td", {}, finishName(e.finish)), el("td", {}, e.quantity), el("td", {}, money(e.price_cents)),
    el("td", { class: "flag" }, e.flag || ""))));
  $("aside-table").tBodies[0].replaceChildren(...r.aside.map((e, i) => el("tr", { onclick: () => openEditor(e) },
    el("td", {}, i + 1), el("td", {}, e.name ? `${e.name} #${e.number}` : "—"),
    el("td", {}, e.reason.replace("_", " ")), el("td", {}, e.quantity))));
}

function openEditor(e) {
  editor = { entry: e, qty: e.quantity, finish: e.finish, price: e.price_cents == null ? "" : (e.price_cents / 100).toFixed(2),
    priceFresh: true, scryfall_id: e.scryfall_id, label: e.name ? `${e.name} #${e.number}` : "Set-aside card" };
  renderEditor(); show("editor", true);
}
function renderEditor() {
  $("editor-title").textContent = editor.label;
  $("editor-qty").textContent = editor.qty;
  $("editor-finish").textContent = finishName(editor.finish);
  $("editor-price").textContent = editor.price ? "$" + editor.price : "\u00a0";
  $("editor-error").textContent = "";
  const confirmEntry = editor.entry.kind === "confirm";
  show("editor-finish", confirmEntry); show("editor-price", confirmEntry); show("editor-pad", confirmEntry);
}
async function saveEditor() {
  const body = { quantity: editor.qty, finish: editor.finish };
  if (editor.scryfall_id !== editor.entry.scryfall_id) body.scryfall_id = editor.scryfall_id;
  if (editor.entry.kind === "confirm" && editor.price !== "" &&
      Math.round(parseFloat(editor.price) * 100) !== editor.entry.price_cents) {
    body.price_cents = Math.round(parseFloat(editor.price) * 100);
  }
  try { review = await api("POST", `/api/entry/${editor.entry.id}`, body); review.version = -1; }
  catch (e) { $("editor-error").textContent = e.message; return; }
  show("editor", false); editor = null; renderReview();
}
async function removeEntry() {
  try { review = await api("DELETE", `/api/entry/${editor.entry.id}`); review.version = -1; }
  catch (e) { $("editor-error").textContent = e.message; return; }
  show("editor", false); editor = null; renderReview();
}
function priceKey(k) {
  // The first key after opening types a new price instead of adding to the old one.
  if (editor.priceFresh && k !== "⌫") editor.price = "";
  editor.priceFresh = false;
  if (k === "⌫") editor.price = editor.price.slice(0, -1);
  else if (k === "CLR") editor.price = "";
  else if (k === "." && !editor.price.includes(".")) editor.price += ".";
  else if (/\d/.test(k)) editor.price += k;
  renderEditor();
}

// ------------------------------------------------------------------ keys

function keyAction(code) { return state && state.keys ? state.keys[code] : undefined; }

document.addEventListener("keydown", (ev) => {
  if (settingsOpen) {
    ev.preventDefault();
    const action = keyAction(ev.code);
    $("keytest").textContent = `${ev.code}  →  ${action || "(not mapped)"}`;
    for (const tr of $("keymap").rows) tr.classList.toggle("hit", tr.dataset.code === ev.code);
    return;
  }
  const action = keyAction(ev.code);
  if (!action) return;
  ev.preventDefault();
  if (!state || !state.session || state.session.state === "closed") return;
  if (search.open) {
    if (action.startsWith("digit:")) searchKey(action.slice(6));
    else if (action === "backspace") searchKey("⌫");
    else if (action === "clear") searchKey("CLR");
    else if (action === "next" && search.results.length) { search.on = (search.on + 1) % search.results.length; renderSearch(); }
    else if (action === "foil") { search.foil = !search.foil; renderSearch(); }
    else if (action === "confirm" && search.results[search.on]) pick(search.results[search.on]);
    else if (action === "cancel" || action === "search") closeSearch();
    return;
  }
  if (action === "search") { openSearch(); return; }
  if (view !== "scan" || editor) return;
  send(action);
});

// ------------------------------------------------------------------ buttons

function wire() {
  buildKeyboard($("set-keyboard"), [...LETTERS.filter((k) => /[A-Z0-9]/.test(k)), "⌫", "CLR"], setKey);
  buildKeyboard($("search-keyboard"), [...LETTERS, " ", "⌫", "CLR"], searchKey);
  buildKeyboard($("editor-pad"), [..."1234567890", ".", "⌫", "CLR"], priceKey);
  $("btn-start").onclick = async () => {
    try { await api("POST", "/api/session", { set_code: setCode }); view = "scan"; } catch (e) { alert(e.message); }
  };
  $("btn-resume").onclick = async () => {
    try { await api("POST", "/api/session", { resume: true }); view = "scan"; } catch (e) { alert(e.message); }
  };
  $("btn-close-session").onclick = async () => {
    if (confirm("Close the open session without listing it? Its file is kept.")) await api("POST", "/api/session/close");
  };
  $("btn-starting-back").onclick = () => api("POST", "/api/session/leave");
  $("btn-search").onclick = openSearch;
  $("search-close").onclick = closeSearch;
  $("search-foil").onclick = () => { search.foil = !search.foil; renderSearch(); };
  $("btn-review").onclick = () => { view = "review"; review = null; render(); };
  $("btn-scan").onclick = () => { view = "scan"; render(); };
  $("btn-review-done").onclick = async () => {
    try { review = await api("POST", "/api/review/done"); review.version = -1; renderReview(); } catch (e) { alert(e.message); }
  };
  $("btn-finish").onclick = async () => {
    try { await api("POST", "/api/finish"); } catch (e) { alert(e.message); }
  };
  $("btn-new-session").onclick = async () => { view = "scan"; setCode = ""; await api("POST", "/api/session/leave"); };
  document.querySelectorAll("#editor [data-qty]").forEach((b) => {
    b.onclick = () => { editor.qty = Math.min(99, Math.max(1, editor.qty + parseInt(b.dataset.qty, 10))); renderEditor(); };
  });
  $("editor-finish").onclick = () => { editor.finish = editor.finish === "FO" ? "NF" : "FO"; renderEditor(); };
  $("editor-save").onclick = saveEditor;
  $("editor-remove").onclick = removeEntry;
  $("editor-cancel").onclick = () => { show("editor", false); editor = null; };
  $("editor-printing").onclick = () => {
    // Search, then a tap picks the new printing for this entry instead of confirming a card.
    const keep = editor;
    show("editor", false);
    openSearch();
    search.foil = keep.finish === "FO";
    search.keepEditor = keep;
    search.replace = (r) => { keep.scryfall_id = r.scryfall_id; keep.label = `${r.name} #${r.number}`;
      editor = keep; closeSearch(); renderEditor(); show("editor", true); };
    renderSearch();
  };
  $("btn-settings").onclick = () => {
    settingsOpen = true;
    const keys = (state && state.keys) || {};
    $("keymap").tBodies[0].replaceChildren(...Object.entries(keys).map(([code, action]) => {
      const tr = el("tr", {}, el("td", {}, code), el("td", {}, action));
      tr.dataset.code = code;
      return tr;
    }));
    $("keytest").textContent = "—";
    show("settings", true);
  };
  $("settings-close").onclick = () => { settingsOpen = false; show("settings", false); };
}

// A search opened from the editor replaces the entry's printing rather than confirming a card.
const pickConfirm = pick;
pick = async function (r) {
  if (search.replace) { const f = search.replace; search.replace = null; f(r); return; }
  return pickConfirm(r);
};

wire();
$("best-image").addEventListener("load", () => {
  if (speed.shownAt !== null) { report("page_show", performance.now() - speed.shownAt); speed.shownAt = null; }
});
requestAnimationFrame(speedFrame);
connect();
setInterval(() => { if (state && state.session && view === "scan") renderScan(state.session); }, 1000);
