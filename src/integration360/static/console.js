/* Integration 360: the board, in the CP 360 console's style, drawn from this service's own API.
   Three levels with an address each:  #            dashboard: period, tiles, needs attention, the day's board, the grid, search
                                        #p=<id>      pipeline: header, the last 20 dates as dots, duration and bad-record bars, tabs
                                        #p=<id>&d=   run: the three answers, what happened, exceptions, notes
   Everything here is counts, states, codes and identifiers from /integration360; no row value is ever fetched. */
(function () {
  "use strict";
  var API = "/integration360";
  var BOOT = JSON.parse(document.getElementById("boot").textContent || "{}");
  var CH = { event: "Events", file: "Inbound files", api: "API", outbound: "Outbound file" };
  var CH_ORDER = ["event", "file", "api", "outbound"];
  var WORD = { green: "healthy", amber: "warning or late", red: "failed", none: "no run" };
  var RANK = { red: 3, amber: 2, green: 1, none: 0 };
  var MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  var MONTH = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];

  var esc = function (s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); };
  var fmtDay = function (bd) { var p = bd.split("-"); return Number(p[2]) + " " + MON[Number(p[1]) - 1]; };
  var fmtMonth = function (bd) { var p = bd.split("-"); return MONTH[Number(p[1]) - 1] + " " + p[0]; };
  var fmtDur = function (s) { if (s == null) return ""; s = Number(s); return s < 60 ? Math.round(s) + " s" : s < 3600 ? Math.round(s / 60) + " min" : Math.floor(s / 3600) + " h " + Math.round((s % 3600) / 60) + " min"; };
  var hhmm = function (ts) { return ts ? String(ts).slice(11, 16) : ""; };
  var get = function (path) { return fetch(API + path, { headers: { Accept: "application/json" } }).then(function (r) { if (!r.ok) throw new Error(r.status + " " + path); return r.json(); }); };
  var post = function (path, body) { return fetch(API + path, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) }).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); };

  // business dates: the last n weekdays ending on the estate's date (the service's calendar decides what is a business day; weekdays are the page's approximation)
  function businessDates(n, endIso) {
    var out = [], d = new Date(endIso + "T00:00:00");
    while (out.length < n) { var wd = d.getDay(); if (wd !== 0 && wd !== 6) out.unshift(d.toISOString().slice(0, 10)); d.setDate(d.getDate() - 1); }
    return out;
  }
  function periodDates(period, end, all) {
    var i = all.indexOf(end); if (i < 0) i = all.length - 1;
    if (period === "day") return [all[i]];
    if (period === "week") return all.slice(Math.max(0, i - 4), i + 1);
    var m = end.slice(0, 7); return all.filter(function (d) { return d.slice(0, 7) === m && d <= end; });
  }

  // state: the hash is the address
  function readQ() { var q = {}; var h = location.hash.replace(/^#/, ""); if (!h) return q; h.split("&").forEach(function (kv) { var p = kv.split("="); if (p[0]) q[decodeURIComponent(p[0])] = decodeURIComponent(p[1] || ""); }); return q; }
  function go(patch) { var q = readQ(); Object.keys(patch).forEach(function (k) { if (patch[k] === null || patch[k] === undefined || patch[k] === "") delete q[k]; else q[k] = String(patch[k]); }); location.hash = Object.keys(q).map(function (k) { return encodeURIComponent(k) + "=" + encodeURIComponent(q[k]); }).join("&"); }

  var S = { estate: BOOT, hist: null, alerts: null, dates: businessDates(44, BOOT.business_date || new Date().toISOString().slice(0, 10)) };
  var pipes = function () { return (S.estate && S.estate.pipelines) || []; };
  var byId = function (id) { return pipes().filter(function (p) { return p.pipeline_id === id; })[0] || null; };

  // history rows per pipeline per date, from /history (one row per dag and business date, newest first)
  function rowsFor(p) {
    var live = S.hist && S.hist.dags && p.dag_id ? S.hist.dags[p.dag_id] : null;
    var by = {}; (live || []).forEach(function (r) { by[r.business_date] = r; });
    return S.dates.map(function (bd) {
      var r = by[bd]; if (!r) return { business_date: bd, status: "none", bad_rows: 0, failing_checks: 0, warnings: 0, live: false };
      return Object.assign({}, r, { live: true, status: r.status || "none", closed: r.closed || (r.state === "failed" ? "open" : (r.ended_at ? hhmm(r.ended_at) : null)), bad_rows: r.held_rows != null ? r.held_rows : (r.bad_rows || 0) });
    });
  }
  var reporting = function () { return pipes().filter(function (p) { return rowsFor(p).some(function (r) { return r.live; }); }).length; };
  function reasonOf(r, p) {
    if (r.reason) return r.reason;
    if (r.failed_task) return "task " + r.failed_task + " failed" + (r.error_code ? ": " + r.error_code : "");
    if (r.check_names && r.check_names.length) return (r.failing_checks || r.warnings) + " check" + ((r.failing_checks || r.warnings) === 1 ? "" : "s") + ": " + r.check_names.join(", ");
    if (r.status === "amber") return r.state === "running" || r.state === "queued" ? "still running" : "warning";
    return p && p.reason ? p.reason : "";
  }

  function kpis(dates) {
    var set = {}; dates.forEach(function (d) { set[d] = 1; });
    var runs = 0, failed = 0, late = 0, bad = 0, lateLatest = null, recover = [];
    pipes().forEach(function (p) {
      var rows = rowsFor(p), prevRed = null;
      rows.forEach(function (r) {
        if (!set[r.business_date] || r.status === "none") return;
        runs += 1; if (r.status === "red") failed += 1;
        if (r.closed === "open") { late += 1; if (!lateLatest || r.business_date > lateLatest) lateLatest = r.business_date; }
        bad += Number(r.bad_rows || 0);
        if (r.status === "red" && r.ended_at) prevRed = r; else if (r.status === "green" && prevRed && prevRed.ended_at && r.ended_at) { recover.push((new Date(r.ended_at) - new Date(prevRed.ended_at)) / 1000); prevRed = null; }
      });
    });
    recover.sort(function (a, b) { return a - b; });
    var med = recover.length ? recover[Math.floor(recover.length / 2)] : null;
    return { pipelines: pipes().length, live: reporting(), runs: runs, failed: failed, failedPct: runs ? Math.round(failed / runs * 1000) / 10 : 0, late: late, lateLatest: lateLatest, bad: bad, dates: dates.length, recover: med };
  }
  function attention(dates, limit) {
    var set = {}; dates.forEach(function (d) { set[d] = 1; }); var out = [];
    pipes().forEach(function (p) { rowsFor(p).forEach(function (r) { if (set[r.business_date] && (r.status === "red" || r.status === "amber")) out.push({ p: p, r: r, reason: reasonOf(r, p) }); }); });
    return out.sort(function (a, b) { return b.r.business_date.localeCompare(a.r.business_date) || (RANK[b.r.status] - RANK[a.r.status]); }).slice(0, limit);
  }
  function dayBoard(bd) {
    var rows = pipes().map(function (p) { return { p: p, r: rowsFor(p).filter(function (x) { return x.business_date === bd; })[0] }; }).filter(function (x) { return x.r && x.r.status !== "none"; });
    var done = function (xs) { return xs.filter(function (x) { return x.r.status === "green" || x.r.status === "amber"; }).length; };
    return { date: bd, total: rows.length, in: done(rows), outstanding: rows.filter(function (x) { return x.r.status === "red" || x.r.closed === "open"; }).map(function (x) { return x.p.name; }),
      channels: CH_ORDER.map(function (ch) { var xs = rows.filter(function (x) { return x.p.channel === ch; }); return { ch: ch, total: xs.length, in: done(xs) }; }) };
  }

  // a trend of up to 20 values as one SVG: no layout surprises, a tooltip per bar
  function bars(rows, value, redWhen, label) {
    var max = Math.max.apply(null, [1].concat(rows.map(function (r) { return Number(value(r) || 0); })));
    var w = 200 / Math.max(1, rows.length), h = 56;
    return '<svg class="bars" viewBox="0 0 200 ' + h + '" preserveAspectRatio="none" role="img">' + rows.map(function (r, i) {
      var v = Number(value(r) || 0), bh = v ? Math.max(2, Math.round(v / max * (h - 2))) : 2;
      return '<rect x="' + (i * w + 0.6).toFixed(1) + '" y="' + (h - bh) + '" width="' + (w - 1.2).toFixed(1) + '" height="' + bh + '" fill="' + (redWhen(r) ? "#cc3344" : v ? "#5b7bd6" : "#e3e8ef") + '"><title>' + esc(label(r)) + "</title></rect>";
    }).join("") + "</svg>";
  }

  var root = document.getElementById("app");
  var crumbs = function (p, d) {
    var h = '<span class="crumb' + (!p ? " here" : "") + '" data-go="dash">Integration 360</span>';
    if (p) h += '<span class="sep">›</span><span class="crumb' + (!d ? " here" : "") + '" data-go="pipe" data-p="' + esc(p.pipeline_id) + '">' + esc(p.name) + "</span>";
    if (p && d) h += '<span class="sep">›</span><span class="crumb here" style="font-family:var(--mono)">' + esc(d) + "</span>";
    return h;
  };

  function render() {
    var q = readQ(), p = q.p ? byId(q.p) : null;
    if (p && q.d) return renderRun(q, p);
    if (p) return renderPipe(q, p);
    return renderDash(q);
  }

  function renderDash(q) {
    var all = S.dates, end = q.end && all.indexOf(q.end) >= 0 ? q.end : all[all.length - 1], period = q.period || "month";
    var dates = periodDates(period, end, all), k = kpis(dates), att = attention(dates, 12), board = dayBoard(end);
    var label = period === "day" ? fmtDay(end) + " " + end.slice(0, 4) : period === "week" ? "week to " + fmtDay(end) : fmtMonth(end);
    var rows = pipes().filter(function (p) { return (!q.ch || p.channel === q.ch) && (!q.dom || p.domain === q.dom); });
    var tile = function (l, v, s, accent) { return '<div class="tile' + (accent ? " " + accent : "") + '"><div class="l">' + esc(l) + '</div><div class="v">' + esc(v) + '</div><div class="s">' + esc(s) + "</div></div>"; };
    var pill = function (on, l, k2, v) { return '<button class="pill" aria-pressed="' + on + '" data-set="' + k2 + '" data-val="' + esc(v == null ? "" : v) + '">' + esc(l) + "</button>"; };
    var h = '<div class="top">' + crumbs(null) +
      (k.live > 0 ? '<span class="chip">LIVE · ' + k.live + " of " + k.pipelines + " reporting</span>" : '<span class="chip off">no pipeline has reported yet</span>') +
      '<form class="search" id="sf"><input id="sq" type="search" value="' + esc(q.q || "") + '" placeholder="Search a pipeline, DAG, rule, error code, column, file, business date"><button type="submit">Search</button></form>' +
      '<div class="seg">' + ["day", "week", "month"].map(function (pp) { return '<button aria-pressed="' + (period === pp) + '" data-set="period" data-val="' + pp + '">' + pp[0].toUpperCase() + pp.slice(1) + "</button>"; }).join("") + "</div>" +
      '<div class="nav"><button data-shift="-1" aria-label="earlier">‹</button><span>' + esc(label) + '</span><button data-shift="1" aria-label="later">›</button></div></div>';
    // the collection ledger: when the store was last filled, or that the pages read the connectors live while the collection is behind
    var col = S.collection;
    if (col && col.live_fallback) h += '<div class="panel" style="margin-top:10px;padding:9px 14px;border-left:4px solid var(--amber);font-size:12.5px"><b style="color:#9a6a0e">Reading the connectors live.</b> <span style="color:var(--mute)">' + esc(col.reason || "") + '. Run pages for dates the store does not have are read straight from Airflow and the Oracle schemas' + (col.latest && col.latest.requested_by === "airflow" && col.latest.status === "failed" ? "; clear the failed collect_date task in the integration360_collect DAG to fill them in" : "") + ".</span></div>";
    else if (col && col.latest) h += '<div class="u" style="margin-top:8px;font-size:11.5px;color:var(--mute)"><span class="chip" style="margin-right:6px">COLLECTED</span>last collection ' + esc(col.latest.mode + (col.latest.requested_by ? " by " + col.latest.requested_by : "")) + " ended " + esc(String(col.latest.ended_at || "").replace("T", " ").slice(0, 16)) + (col.latest.verdicts != null ? " · " + col.latest.verdicts + " verdicts" : "") + (col.latest.dates && col.latest.dates.length ? " · " + col.latest.dates.length + " business date" + (col.latest.dates.length > 1 ? "s" : "") : "") + "</div>";
    if (q.q) h += '<div class="panel results" id="results"><div class="hd"><b>Results for "' + esc(q.q) + '"</b><span>searching…</span></div></div>';
    h += '<div class="pills"><span class="lab">Channel</span>' + pill(!q.ch, "All", "ch", "") + CH_ORDER.map(function (c) { return pill(q.ch === c, CH[c], "ch", c); }).join("") +
      '<span class="vr"></span><span class="lab">Domain</span>' + pill(!q.dom, "All", "dom", "") + pill(q.dom === "Accounting", "Accounting", "dom", "Accounting") + pill(q.dom === "Non-accounting", "Non-accounting", "dom", "Non-accounting") + "</div>";
    h += '<div class="tiles">' + tile("Pipelines", k.pipelines, k.live + " live · " + (k.pipelines - k.live) + " not yet") +
      tile(period === "day" ? "Runs today" : "Runs this " + period, k.runs, k.dates + " business date" + (k.dates === 1 ? "" : "s")) +
      tile("Failed runs", k.failed, k.failedPct + "% of runs", k.failed ? "red" : "") +
      tile("Dates still open", k.late, k.lateLatest ? "latest " + fmtDay(k.lateLatest) : "every date closed", k.late ? "amber" : "") +
      tile("Bad records", k.bad.toLocaleString(), "held with a reason, nothing dropped") +
      tile("Red to green", k.recover != null ? fmtDur(k.recover) : "n/a", k.recover != null ? "median, this period" : (k.failed ? "no recovery seen yet" : "no failures in the period")) + "</div>";
    h += '<div class="row2"><div class="panel att"><div class="hd"><b>Needs attention</b><span>red and amber in the period, newest first</span></div>' +
      (att.length ? att.map(function (a) { return '<div class="it" data-go="run" data-p="' + esc(a.p.pipeline_id) + '" data-d="' + esc(a.r.business_date) + '"><span class="dot ' + a.r.status + '" style="margin-top:4px"></span><span><b>' + esc(a.p.name) + '</b> <span style="font-size:10.5px;color:var(--mute)">' + esc(CH[a.p.channel]) + " · " + esc(a.p.domain) + '</span><div class="why">' + esc(a.reason) + '</div></span><span class="d">' + esc(fmtDay(a.r.business_date)) + "</span></div>"; }).join("")
        : '<div class="none">Nothing. Every pipeline on its path for the period.</div>') + "</div>" +
      '<div class="panel board"><div class="hd"><b>Business date ' + esc(fmtDay(board.date)) + '</b><span style="color:' + (board.outstanding.length ? "var(--red)" : "var(--teal)") + ';font-weight:700">' + (board.outstanding.length ? "open" : (board.total ? "closed" : "no runs")) + '</span><span>' + board.in + " of " + board.total + " pipelines in</span></div><div class=\"bd\">" +
      board.channels.filter(function (c) { return c.total; }).map(function (c) { return '<div class="ln"><span>' + esc(CH[c.ch]) + "</span><span>" + c.in + " / " + c.total + '</span></div><div class="bar"><i class="' + (c.in === c.total ? "" : "bad") + '" style="width:' + Math.round(c.in / c.total * 100) + '%"></i></div>'; }).join("") +
      (board.outstanding.length ? '<div class="out">Outstanding: ' + esc(board.outstanding.join(" · ")) + "</div>" : "") + (board.total ? "" : '<div class="out">No pipeline has reported for this date.</div>') + "</div></div></div>";
    h += '<div class="panel grid"><div class="hd"><b>Every pipeline, every business date</b><span>' + esc(label) + '</span><span class="legend">' + ["green", "amber", "red", "none"].map(function (s) { return '<span><span class="dot ' + s + '"></span> ' + WORD[s] + "</span>"; }).join("") + '</span></div><div class="sc"><div class="g"><div></div>' +
      '<div class="dh" style="grid-template-columns:repeat(' + dates.length + ',minmax(0,1fr))">' + dates.map(function (d) { return "<span>" + Number(d.slice(8)) + "</span>"; }).join("") + "</div>" +
      rows.map(function (p) { var rs = rowsFor(p); return '<div class="pn" data-go="pipe" data-p="' + esc(p.pipeline_id) + '"><em>' + esc(p.channel) + "</em><span>" + esc(p.name) + '</span></div><div class="cells" style="grid-template-columns:repeat(' + dates.length + ',minmax(0,1fr))">' +
        dates.map(function (bd) { var r = rs.filter(function (x) { return x.business_date === bd; })[0] || { status: "none" }; return '<span class="' + r.status + '" title="' + esc(p.name + " · " + bd + " · " + WORD[r.status]) + '"' + (r.status !== "none" ? ' data-go="run" data-p="' + esc(p.pipeline_id) + '" data-d="' + bd + '"' : "") + "></span>"; }).join("") + "</div>"; }).join("") + "</div></div></div>";
    var srcs = S.estate.sources || {};
    h += '<div class="src"><b>Sources</b><ul>' + Object.keys(srcs).map(function (k2) { var v = srcs[k2]; return '<li class="' + (v.available ? "ok" : "off") + '">' + esc(k2) + (v.via ? " · " + esc(v.via) : "") + (v.reason ? ": " + esc(v.reason) : "") + "</li>"; }).join("") + "</ul></div>";
    root.innerHTML = '<div class="wrap">' + h + "</div>";
    if (q.q) search(q.q);
  }

  function search(text) {
    get("/search?q=" + encodeURIComponent(text)).then(function (res) {
      var box = document.getElementById("results"); if (!box) return;
      var pl = pipes().filter(function (p) { return [p.name, p.dag_id, p.pipeline_id].some(function (v) { return String(v || "").toLowerCase().indexOf(text.toLowerCase()) >= 0; }); });
      var col = function (title, items, draw) { return '<div class="col"><div style="font-size:10.5px;color:var(--mute);font-weight:700;text-transform:uppercase">' + title + "</div>" + (items.length ? items.map(draw).join("") : '<div class="nil">none</div>') + "</div>"; };
      var runs = res.runs || res.run || [], tests = res.tests || res.checks || [], events = res.events || [];
      box.innerHTML = '<div class="hd"><b>Results for "' + esc(text) + '"</b><span>' + pl.length + " pipeline(s) · " + runs.length + " run(s) · " + tests.length + " check(s) · " + events.length + " event(s)</span></div><div class=\"cols\">" +
        col("Pipelines", pl, function (p) { return '<div class="hit" data-go="pipe" data-p="' + esc(p.pipeline_id) + '">' + esc(p.name) + ' <span style="color:var(--mute);font-family:var(--mono);font-size:10.5px">' + esc(p.dag_id) + "</span></div>"; }) +
        col("Runs", runs.slice(0, 20), function (r) { var p = pipes().filter(function (x) { return x.dag_id === r.dag_id; })[0]; return '<div class="hit"' + (p && r.business_date ? ' data-go="run" data-p="' + esc(p.pipeline_id) + '" data-d="' + esc(r.business_date) + '"' : "") + '>' + esc(r.dag_id) + " · " + esc(r.business_date || "") + ' <span class="state ' + (r.state === "failed" ? "red" : "") + '">' + esc(r.state || "") + "</span></div>"; }) +
        col("Checks and events", tests.concat(events).slice(0, 20), function (t) { return '<div class="hit" style="color:var(--text)">' + esc(t.test_name || t.event || t.task_id || "") + ' <span style="color:var(--mute)">' + esc(t.status || t.error_code || "") + " · " + esc(t.business_date || "") + "</span></div>"; }) + "</div>";
    }).catch(function () { var box = document.getElementById("results"); if (box) box.querySelector(".hd span").textContent = "the search did not answer"; });
  }

  function renderPipe(q, p) {
    var rows = rowsFor(p), last20 = rows.slice(-20), live = last20.filter(function (r) { return r.live; });
    var latest = rows.slice().reverse().filter(function (r) { return r.live; })[0];
    var st = latest ? latest.status : (p.status || "none");
    var counts = { green: 0, amber: 0, red: 0 }; live.forEach(function (r) { if (counts[r.status] != null) counts[r.status] += 1; });
    var tab = q.tab || "history";
    var h = '<div class="top">' + crumbs(p) + "</div>" +
      '<div class="panel ph ' + st + '"><h2><span class="dot ' + st + '"></span>' + esc(p.name) + ' <span class="chip plain">' + esc(CH[p.channel]) + '</span><span class="chip plain">' + esc(p.domain) + '</span><span class="chip ' + (st === "green" ? "" : "off") + '">' + esc(WORD[st]) + '</span><span style="margin-left:auto;font-size:11px;color:var(--mute);font-weight:400;font-family:var(--mono)">' + esc(p.dag_id) + (p.sla ? " · SLA " + esc(p.sla) : "") + '</span></h2><div class="why">' + esc(latest ? reasonOf(latest, p) : (p.reason || "not observed yet")) + "</div></div>";
    h += '<div class="trio"><div class="panel"><div class="t">Last 20 business dates</div><div class="u">click a dot to open that run</div><div class="dots">' + last20.map(function (r) { return '<span class="dd"' + (r.live ? ' data-go="run" data-p="' + esc(p.pipeline_id) + '" data-d="' + r.business_date + '"' : "") + ' title="' + esc(r.business_date + " · " + WORD[r.status]) + '"><i class="' + r.status + '"></i>' + Number(r.business_date.slice(8)) + "</span>"; }).join("") + '</div><div class="u" style="margin-top:6px">' + counts.green + " healthy · " + counts.red + " failed · " + counts.amber + " warning" + (live.length ? "" : " · nothing reported yet") + "</div></div>" +
      '<div class="panel"><div class="t">Run duration</div>' + bars(last20, function (r) { return r.duration_s; }, function (r) { return r.status === "red"; }, function (r) { return r.business_date + " · " + (r.duration_s != null ? fmtDur(r.duration_s) : "no run"); }) + '<div class="u">latest ' + esc(latest && latest.duration_s != null ? fmtDur(latest.duration_s) : "n/a") + "</div></div>" +
      '<div class="panel"><div class="t">Bad records</div>' + bars(last20, function (r) { return r.bad_rows; }, function (r) { return Number(r.bad_rows || 0) > 0; }, function (r) { return r.business_date + " · " + Number(r.bad_rows || 0) + " held"; }) + '<div class="u">' + last20.reduce(function (a, r) { return a + Number(r.bad_rows || 0); }, 0).toLocaleString() + " held over the period</div></div></div>";
    h += '<div class="tabs">' + [["history", "History"], ["latest", "Latest run"], ["dag", "DAG"], ["recon", "Reconciliation"], ["about", "About"]].map(function (t) { return '<button aria-pressed="' + (tab === t[0]) + '" data-set="tab" data-val="' + t[0] + '">' + t[1] + "</button>"; }).join("") + "</div>";
    if (tab === "history") {
      var shown = rows.slice().reverse().filter(function (r) { return r.live; });
      h += shown.length ? '<table class="t"><thead><tr><th>Business date</th><th>State</th><th>Duration</th><th>Failed task</th><th>Failing checks</th><th>Bad records</th><th>Date closed</th><th>Note</th></tr></thead><tbody>' +
        shown.map(function (r) { return '<tr class="link" data-go="run" data-p="' + esc(p.pipeline_id) + '" data-d="' + r.business_date + '"><td class="m">' + r.business_date + '</td><td><span class="state ' + r.status + '">' + esc(r.status === "red" ? "failing" : r.status === "amber" ? "warning" : r.status === "green" ? "healthy" : "no run") + '</span></td><td class="m">' + esc(fmtDur(r.duration_s)) + '</td><td class="m">' + esc(r.failed_task || "") + (r.error_code ? " · " + esc(r.error_code) : "") + '</td><td class="m">' + esc((r.check_names || []).join(", ") || (r.failing_checks ? r.failing_checks : "")) + '</td><td class="m">' + esc(r.bad_rows || 0) + '</td><td class="m">' + esc(r.closed === "open" ? "open" : (r.closed || "")) + "</td><td>" + (r.note ? "yes" : "") + "</td></tr>"; }).join("") + "</tbody></table>"
        : '<div class="panel empty" style="margin-top:10px">No run has reached Integration 360 for this pipeline yet. It appears here the first time the pipeline reports through the listener, the callbacks or the pull.</div>';
      root.innerHTML = '<div class="wrap">' + h + "</div>";
    } else if (tab === "latest") {
      root.innerHTML = '<div class="wrap">' + h + '<div id="sub" class="empty">loading…</div></div>';
      if (latest) renderRunBody(p, latest.business_date, document.getElementById("sub")); else document.getElementById("sub").textContent = "Nothing reported yet.";
    } else if (tab === "dag") {
      root.innerHTML = '<div class="wrap">' + h + '<div id="sub" class="empty">loading…</div></div>';
      var bdd = latest ? latest.business_date : S.dates[S.dates.length - 1];
      get("/dag/" + encodeURIComponent(p.dag_id) + "?date=" + bdd).then(function (d) {
        var el = document.getElementById("sub");
        if (!d.available) { el.innerHTML = '<div class="panel empty" style="margin-top:10px">The deployed DAG is not readable: ' + esc(d.reason || "") + ". The designed flow for this pipeline is on the About tab.</div>"; return; }
        el.innerHTML = '<div class="u" style="margin-top:10px;color:var(--mute)">As Airflow runs it (' + esc(d.source === "serialized_dag" ? "serialised DAG in the metadata database" : "REST API task list") + ')' + (d.schedule ? " · schedule " + esc(d.schedule) : "") + " · states from the run for " + esc(bdd) + "</div>" + dagSvg(d) +
          (d.doc ? '<div class="u" style="color:var(--mute);margin:4px 0 8px">' + esc(d.doc) + "</div>" : "") +
          '<table class="t"><thead><tr><th>Task</th><th>Operator</th><th>State</th><th>Tries</th><th>Duration</th><th>Mapped</th><th>Error code</th><th>dbt selector</th><th>Models built</th></tr></thead><tbody>' +
          d.tasks.map(function (t) { return '<tr><td class="m">' + esc(t.task_id) + '</td><td class="m">' + esc(t.task_type) + '</td><td><span class="state ' + stateCls(t.state) + '">' + esc(t.state || "not run") + '</span></td><td class="m">' + esc(t.tries == null ? "" : t.tries) + '</td><td class="m">' + esc(t.duration_s != null ? fmtDur(t.duration_s) : "") + '</td><td class="m">' + esc(t.mapped ? t.mapped + " of " + t.instances : "") + '</td><td class="m">' + esc(t.error_code || "") + '</td><td class="m">' + esc(t.selector || "") + '</td><td class="m">' + esc((t.models || []).join(", ")) + (t.selector && !(t.models || []).length ? '<span style="color:var(--mute)"> (no manifest yet)</span>' : "") + "</td></tr>"; }).join("") + "</tbody></table>";
      }).catch(function () { document.getElementById("sub").innerHTML = '<div class="panel empty">The DAG did not answer.</div>'; });
    } else if (tab === "recon") {
      root.innerHTML = '<div class="wrap">' + h + '<div id="sub" class="empty">loading…</div></div>';
      var bd = latest ? latest.business_date : S.dates[S.dates.length - 1];
      get("/recon?date=" + bd + "&dag_id=" + encodeURIComponent(p.dag_id)).then(function (res) {
        var rs = res.rows || [];
        document.getElementById("sub").innerHTML = rs.length ? '<div class="u" style="margin-top:10px;color:var(--mute)">Business date ' + esc(bd) + ": promised (trailer) · loaded (RAW) · staged · held · passed · merged (stage 2) · landed (target) · target total</div><table class=\"t\"><thead><tr><th>Interface</th><th>Status</th><th>Promised</th><th>Loaded</th><th>Staged</th><th>Held</th><th>Passed</th><th>Merged</th><th>Landed</th><th>Target total</th><th>Gap</th></tr></thead><tbody>" +
          rs.map(function (r) { var n = function (v) { return v == null ? "" : Number(v).toLocaleString(); }; return "<tr><td>" + esc(r.interface) + '</td><td><span class="state ' + (r.ok === false ? "red" : r.ok ? "" : "none") + '">' + esc(r.status || "") + '</span></td><td class="m">' + n(r.promised) + '</td><td class="m">' + n(r.loaded) + '</td><td class="m">' + n(r.staged) + '</td><td class="m">' + n(r.held) + '</td><td class="m">' + n(r.passed) + '</td><td class="m">' + n(r.merged) + '</td><td class="m">' + n(r.landed) + '</td><td class="m">' + n(r.target_total) + '</td><td class="m" style="color:' + (r.load_gap ? "var(--red)" : "var(--mute)") + '">' + n(r.load_gap) + "</td></tr>"; }).join("") + "</tbody></table>"
          : '<div class="panel empty">Nothing to reconcile for ' + esc(bd) + ": the control schema has no registry row for this pipeline's interfaces, or the Oracle reader is not connected.</div>";
      }).catch(function () { document.getElementById("sub").innerHTML = '<div class="panel empty">The reconciliation did not answer.</div>'; });
    } else {
      var kv = function (k2, v) { return "<b>" + esc(k2) + "</b><span>" + (v && v.length ? esc(Array.isArray(v) ? v.join(", ") : v) : '<span style="color:var(--mute)">none</span>') + "</span>"; };
      h += '<div class="panel" style="margin-top:10px;padding:12px 14px"><div class="kv">' + kv("DAG", p.dag_id) + kv("Channel", CH[p.channel]) + kv("Domain", p.domain) + kv("SLA (local time)", p.sla) + kv("Interfaces (files)", p.interfaces) + kv("Staging views", p.staging) + kv("Stage 2 tables", p.intermediate) + kv("Target marts", p.marts) + kv("Event topic", p.topic) + kv("API route", p.route) + kv("Outbound loader", p.loader) + '</div><div class="u" style="margin-top:10px;color:var(--mute)">From config/pipelines.yml: what this pipeline is expected to deliver each business date. Edit the file and run <code>integration360 validate</code> to change it.</div></div>';
      root.innerHTML = '<div class="wrap">' + h + "</div>";
    }
  }

  function stateCls(s) { return s === "failed" || s === "upstream_failed" ? "red" : s === "success" ? "green" : s === "running" || s === "queued" || s === "up_for_retry" ? "amber" : "none"; }
  // the live DAG: one column per level, a rounded box per task coloured by its state, a curve per edge
  function dagSvg(d) {
    var tasks = d.tasks || [], levels = d.levels || 1, cols = [];
    tasks.forEach(function (t) { (cols[t.level] = cols[t.level] || []).push(t); });
    var W = 160, H = 46, GX = 70, GY = 16, rows = Math.max.apply(null, cols.map(function (c) { return (c || []).length; }).concat([1]));
    var width = levels * W + (levels - 1) * GX + 20, height = rows * H + (rows - 1) * GY + 20, pos = {};
    cols.forEach(function (c, i) { (c || []).forEach(function (t, j) { var top = (height - ((c.length) * H + (c.length - 1) * GY)) / 2; pos[t.task_id] = { x: 10 + i * (W + GX), y: top + j * (H + GY) }; }); });
    var fill = { green: "var(--teal)", red: "var(--red)", amber: "var(--amber)", none: "#c9d2dd" };
    var h = '<svg class="dag" viewBox="0 0 ' + width + " " + height + '" style="width:100%;max-width:' + width + 'px;height:auto;display:block;margin:8px 0" role="img" aria-label="DAG with ' + tasks.length + ' tasks">';
    (d.edges || []).forEach(function (e) { var a = pos[e[0]], b = pos[e[1]]; if (!a || !b) return; var x1 = a.x + W, y1 = a.y + H / 2, x2 = b.x, y2 = b.y + H / 2, mx = (x1 + x2) / 2; h += '<path d="M' + x1 + " " + y1 + " C" + mx + " " + y1 + " " + mx + " " + y2 + " " + x2 + " " + y2 + '" fill="none" stroke="var(--border)" stroke-width="1.6"/>'; });
    tasks.forEach(function (t) { var q = pos[t.task_id], c = stateCls(t.state); h += '<g><title>' + esc(t.task_id + " · " + t.task_type + (t.state ? " · " + t.state : " · not run in this date's run") + (t.error_code ? " · " + t.error_code : "") + (t.selector ? " · dbt " + t.selector : "")) + '</title><rect x="' + q.x + '" y="' + q.y + '" width="' + W + '" height="' + H + '" rx="8" fill="var(--panel)" stroke="' + fill[c] + '" stroke-width="2"/><rect x="' + q.x + '" y="' + q.y + '" width="5" height="' + H + '" rx="2" fill="' + fill[c] + '"/><text x="' + (q.x + 12) + '" y="' + (q.y + 19) + '" font-size="11" font-weight="700" font-family="var(--mono)" fill="var(--text)">' + esc(t.task_id.length > 22 ? t.task_id.slice(0, 21) + "…" : t.task_id) + '</text><text x="' + (q.x + 12) + '" y="' + (q.y + 35) + '" font-size="9.5" fill="var(--mute)">' + esc(t.task_type.replace(/Operator$/, "") + (t.mapped ? " ×" + t.instances : "") + (t.state ? " · " + t.state : "")) + "</text></g>"; });
    return h + "</svg>";
  }

  function renderRun(q, p) {
    root.innerHTML = '<div class="wrap"><div class="top">' + crumbs(p, q.d) + '</div><div id="sub" class="empty">loading…</div></div>';
    renderRunBody(p, q.d, document.getElementById("sub"));
  }
  function renderRunBody(p, bd, el) {
    var r = rowsFor(p).filter(function (x) { return x.business_date === bd; })[0] || { status: "none", business_date: bd };
    Promise.all([get("/findings/" + encodeURIComponent(p.dag_id) + "?business_date=" + bd).catch(function () { return { findings: [] }; }),
                 get("/exceptions?date=" + bd).catch(function () { return { exceptions: [] }; }),
                 get("/notes/" + encodeURIComponent(p.dag_id)).catch(function () { return { notes: [] }; }),
                 get("/runs/" + encodeURIComponent(p.dag_id) + "?business_date=" + bd + "&limit=3").catch(function () { return { runs: [] }; })])
      .then(function (res) {
        var findings = res[0].findings || [], exc = (res[1].exceptions || []).filter(function (e) { return e.dag_id ? e.dag_id === p.dag_id : p.channel === "api"; }), notes = (res[2].notes || []).filter(function (n) { return !n.business_date || n.business_date === bd; }), run = (res[3].runs || [])[0];
        var word = function (v) { return v || "unknown"; }, cls = function (v, good) { return !v || v === "unknown" ? "none" : good.indexOf(v) >= 0 ? "green" : (v === "pending" || v === "warning" ? "amber" : "red"); };
        var tile = function (l, v, c) { return '<div class="tile ' + (c === "red" ? "red" : c === "amber" ? "amber" : "") + '"><div class="l">' + l + '</div><div class="v" style="font-size:16px;color:' + (c === "green" ? "var(--teal)" : c === "none" ? "var(--mute)" : "") + '">' + esc(v) + "</div></div>"; };
        var h = '<div class="panel ph ' + r.status + '"><h2><span class="dot ' + r.status + '"></span>' + esc(p.name) + ' · <span style="font-family:var(--mono);font-size:14px">' + esc(bd) + '</span><span class="chip ' + (r.status === "green" ? "" : "off") + '">' + esc(WORD[r.status]) + '</span></h2><div class="why">' + esc(r.live ? reasonOf(r, p) : "nothing reported for this date") + "</div></div>";
        h += '<div class="verd">' + tile("Complete", word(r.completeness), cls(r.completeness, ["complete"])) + tile("On time", word(r.timeliness), cls(r.timeliness, ["on_time", "on time"])) + tile("Correct", word(r.correctness), cls(r.correctness, ["passing", "clean"])) + tile("Date", r.closed === "open" ? "still open" : (r.closed ? "closed " + r.closed : "n/a"), r.closed === "open" ? "amber" : (r.closed ? "green" : "none")) + "</div>";
        h += '<div class="sec panel" style="padding:12px 14px"><h3>What happened</h3><div class="kv">' +
          "<b>Run</b><span>" + esc(run ? (run.state || "") + (run.started_at ? " · started " + hhmm(run.started_at) : "") + (run.ended_at ? " · ended " + hhmm(run.ended_at) : "") + (r.duration_s != null ? " · " + fmtDur(r.duration_s) : "") : "no run record") + "</span>" +
          "<b>Failed task</b><span>" + esc(r.failed_task ? r.failed_task + (r.error_code ? " · " + r.error_code : "") : "none") + "</span>" +
          "<b>Failing checks</b><span>" + (findings.filter(function (f) { return f.status === "fail" || f.status === "error" || f.status === "failed"; }).length || "none") + "</span>" +
          "<b>Held rows</b><span>" + esc(r.bad_rows || 0) + "</span></div>" +
          (run && run.tasks && run.tasks.length ? '<table class="t"><thead><tr><th>Task</th><th>State</th><th>Try</th><th>Error code</th><th>Class</th><th>Detail</th></tr></thead><tbody>' + run.tasks.map(function (t) { return "<tr><td class=\"m\">" + esc(t.task_id) + (t.map_index != null && t.map_index >= 0 ? "[" + t.map_index + "]" : "") + '</td><td><span class="state ' + (t.state === "failed" ? "red" : t.state === "success" ? "" : "none") + '">' + esc(t.state) + '</span></td><td class="m">' + esc(t.try_number || "") + '</td><td class="m">' + esc(t.error_code || "") + "</td><td>" + esc(t.error_class || "") + "</td><td>" + esc(t.error_detail || "") + "</td></tr>"; }).join("") + "</tbody></table>" : "") + "</div>";
        if (findings.length) h += '<div class="sec"><h3>Checks</h3><table class="t"><thead><tr><th>Check</th><th>Model</th><th>Column</th><th>Status</th><th>Failures</th><th>Detail</th></tr></thead><tbody>' + findings.map(function (f) { return "<tr><td class=\"m\">" + esc(f.test_name || f.test_key || "") + '</td><td class="m">' + esc(f.model_name || "") + '</td><td class="m">' + esc(f.column_name || "") + '</td><td><span class="state ' + (f.status === "pass" ? "" : f.status === "warn" ? "amber" : "red") + '">' + esc(f.status) + '</span></td><td class="m">' + esc(f.failures == null ? "" : f.failures) + "</td><td>" + esc(f.error_detail || f.message || "") + "</td></tr>"; }).join("") + "</tbody></table></div>";
        if (exc.length) h += '<div class="sec"><h3>Exceptions for the date</h3><table class="t"><thead><tr><th>Class</th><th>Code</th><th>Where</th><th>Status</th><th>Rows</th><th>Meaning</th><th>What to do</th></tr></thead><tbody>' + exc.map(function (e) { return '<tr><td><span class="state ' + (e.cls === "reject" || e.cls === "technical" ? "red" : "amber") + '">' + esc(e.cls) + '</span></td><td class="m">' + esc(e.code || "") + '</td><td class="m">' + esc(e.what || "") + "</td><td>" + esc(e.status || "") + '</td><td class="m">' + esc(e.count == null ? "" : e.count) + "</td><td>" + esc(e.meaning || "") + "</td><td>" + esc(e.fix || "") + "</td></tr>"; }).join("") + "</tbody></table></div>";
        h += '<div class="sec panel note"><h3 style="margin:0 0 6px">Notes</h3>' + (notes.length ? notes.map(function (n) { return '<div style="padding:6px 0;border-bottom:1px solid var(--bg)"><b>' + esc(n.root_cause || "") + "</b>" + (n.action ? " · " + esc(n.action) : "") + ' <span style="color:var(--mute);font-size:11px">' + esc(n.author || "") + " " + esc(String(n.created_at || "").slice(0, 16)) + "</span></div>"; }).join("") : '<div style="color:var(--mute)">No note yet.</div>') +
          '<form id="nf" style="margin-top:8px"><textarea id="nc" placeholder="Root cause"></textarea><textarea id="na" placeholder="Action taken, or to take" style="margin-top:6px"></textarea><button type="submit">Save note</button><span class="saved" id="ns"></span></form></div>';
        el.innerHTML = h;
        var nf = document.getElementById("nf");
        if (nf) nf.addEventListener("submit", function (ev) {
          ev.preventDefault();
          post("/note", { dag_id: p.dag_id, business_date: bd, root_cause: document.getElementById("nc").value, action: document.getElementById("na").value, author: "" })
            .then(function () { document.getElementById("ns").textContent = "saved"; renderRunBody(p, bd, el); })
            .catch(function () { document.getElementById("ns").textContent = "not saved: the API did not answer"; });
        });
      });
  }

  // one listener for every click: the data attributes say where to go
  root.addEventListener("click", function (ev) {
    var t = ev.target.closest("[data-go],[data-set],[data-shift]"); if (!t) return;
    if (t.dataset.go === "dash") return go({ p: null, d: null, tab: null });
    if (t.dataset.go === "pipe") return go({ p: t.dataset.p, d: null, tab: null });
    if (t.dataset.go === "run") return go({ p: t.dataset.p, d: t.dataset.d, tab: null });
    if (t.dataset.set) return go(Object.fromEntries([[t.dataset.set, t.dataset.val || null]]));
    if (t.dataset.shift) {
      var q = readQ(), all = S.dates, end = q.end && all.indexOf(q.end) >= 0 ? q.end : all[all.length - 1], i = all.indexOf(end), dir = Number(t.dataset.shift), period = q.period || "month";
      if (period === "day") return go({ end: all[Math.max(0, Math.min(all.length - 1, i + dir))] });
      if (period === "week") return go({ end: all[Math.max(0, Math.min(all.length - 1, i + dir * 5))] });
      var months = []; all.forEach(function (d) { if (months.indexOf(d.slice(0, 7)) < 0) months.push(d.slice(0, 7)); });
      var m = months[Math.max(0, Math.min(months.length - 1, months.indexOf(end.slice(0, 7)) + dir))], inM = all.filter(function (d) { return d.slice(0, 7) === m; });
      return go({ end: inM[inM.length - 1] });
    }
  });
  root.addEventListener("submit", function (ev) { if (ev.target.id === "sf") { ev.preventDefault(); go({ q: document.getElementById("sq").value.trim() || null }); } });
  window.addEventListener("hashchange", render);

  render();
  Promise.all([get("/history?days=44").catch(function () { return null; }), get("/alerts").catch(function () { return null; }), get("/collection").catch(function () { return null; })]).then(function (res) { S.hist = res[0]; S.alerts = res[1]; S.collection = res[2]; render(); });
  setInterval(function () { get("/history?days=44").then(function (h) { S.hist = h; render(); }).catch(function () {}); }, 60000);
})();
