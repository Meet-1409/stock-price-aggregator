/* app.js -- renders the 10 x 4 grid and applies deltas.
 *
 * The client keeps no price model of its own. Every cell's value and its
 * update time come from the server, which is the only place that decides what
 * counts as a change. The one thing computed locally is the "age" label, which
 * ticks once a second off the server-supplied timestamp -- so a cell that has
 * not moved visibly gets older instead of silently resetting.
 */

(function () {
  "use strict";

  var ws = null, reconnect = 500;
  var meta = null;
  var cells = {};            // "SYMBOL|source" -> {ltp, updated_ms, ...}
  var nodes = {};            // "SYMBOL|source" -> {ltp: td, time: td}
  var spreadNodes = {};
  var totalUpdates = 0;
  var rateWindow = [];
  var clockOffset = 0;       // serverNow - clientNow

  var el = {
    grid: document.getElementById("grid"),
    thead: document.getElementById("thead"),
    tbody: document.getElementById("tbody"),
    sourcebar: document.getElementById("sourcebar"),
    tickCount: document.getElementById("tickCount"),
    rate: document.getElementById("rate"),
    clients: document.getElementById("clients"),
    dot: document.getElementById("dot"),
    statusText: document.getElementById("statusText")
  };

  /* ------------------------------------------------------------ helpers */

  function pad(n) { return (n < 10 ? "0" : "") + n; }

  function esc(s) {
    return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) {
      return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c];
    });
  }

  function money(n) {
    return n == null ? "—" :
      n.toLocaleString("en-IN", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  }

  function hhmmss(ms) {
    var d = new Date(ms);
    return pad(d.getHours()) + ":" + pad(d.getMinutes()) + ":" + pad(d.getSeconds());
  }

  function age(ms) {
    var secs = Math.max(0, Math.round((Date.now() + clockOffset - ms) / 1000));
    if (secs < 60) return secs + "s ago";
    if (secs < 3600) return Math.floor(secs / 60) + "m ago";
    return Math.floor(secs / 3600) + "h ago";
  }

  function key(symbol, source) { return symbol + "|" + source; }

  /* ------------------------------------------------------------ socket */

  function connect() {
    var proto = location.protocol === "https:" ? "wss:" : "ws:";
    ws = new WebSocket(proto + "//" + location.host + "/ws");

    ws.onopen = function () {
      reconnect = 500;
      setStatus(true, "live");
    };
    ws.onclose = function () {
      setStatus(false, "reconnecting…");
      setTimeout(connect, reconnect);
      reconnect = Math.min(reconnect * 2, 8000);
    };
    ws.onmessage = function (ev) {
      var msg;
      try { msg = JSON.parse(ev.data); } catch (e) { return; }
      handle(msg);
    };
  }

  function setStatus(on, text) {
    el.dot.className = "dot" + (on ? " on" : "");
    el.statusText.textContent = text;
  }

  function handle(msg) {
    if (msg.type === "init") {
      meta = msg.meta;
      clockOffset = meta.server_time_ms - Date.now();
      buildTable();
      renderSources(msg.sources);
      applyUpdates(msg.snapshot, true);
      applySpreads(msg.spreads);
      return;
    }
    if (msg.type === "tick") {
      applyUpdates(msg.updates, false);
      applySpreads(msg.spreads);
      return;
    }
    if (msg.type === "health") {
      renderSources(msg.sources);
      el.clients.textContent = msg.clients;
      return;
    }
  }

  /* ------------------------------------------------------------ table */

  function buildTable() {
    var groups = document.createElement("tr");
    groups.className = "groups";
    groups.innerHTML = '<th class="sticky-left" rowspan="2">Stock</th>';
    meta.sources.forEach(function (s) {
      groups.innerHTML += '<th colspan="2">' + esc(s.label) + "</th>";
    });
    groups.innerHTML += '<th rowspan="2">Spread</th>';

    var cols = document.createElement("tr");
    cols.className = "cols";
    meta.sources.forEach(function () {
      cols.innerHTML += "<th>LTP</th><th>Updated</th>";
    });

    el.thead.innerHTML = "";
    el.thead.appendChild(groups);
    el.thead.appendChild(cols);

    el.tbody.innerHTML = "";
    nodes = {};
    spreadNodes = {};

    meta.symbols.forEach(function (row) {
      var tr = document.createElement("tr");

      var head = document.createElement("td");
      head.className = "sticky-left";
      head.innerHTML = '<div class="sym"><b>' + esc(row.symbol) + "</b><span>" +
        esc(row.name) + "</span></div>";
      tr.appendChild(head);

      meta.sources.forEach(function (s) {
        var ltp = document.createElement("td");
        ltp.className = "ltp pending";
        ltp.textContent = "—";

        var time = document.createElement("td");
        time.className = "time";
        time.textContent = "waiting";

        tr.appendChild(ltp);
        tr.appendChild(time);
        nodes[key(row.symbol, s.key)] = { ltp: ltp, time: time };
      });

      var spread = document.createElement("td");
      spread.className = "spread";
      spread.textContent = "—";
      tr.appendChild(spread);
      spreadNodes[row.symbol] = spread;

      el.tbody.appendChild(tr);
    });
  }

  function renderSources(sources) {
    if (!sources) return;
    el.sourcebar.innerHTML = "";
    sources.forEach(function (s) {
      var div = document.createElement("div");
      div.className = "src" + (s.healthy ? "" : " down");
      div.innerHTML = '<span class="led"></span><b>' + esc(s.label) + "</b>" +
        (s.healthy ? "" : "<span>· " + esc(s.error || "unavailable") + "</span>");
      el.sourcebar.appendChild(div);
    });
  }

  /* ------------------------------------------------------------ updates */

  function applyUpdates(updates, initial) {
    if (!updates || !updates.length) return;

    updates.forEach(function (u) {
      var k = key(u.symbol, u.source);
      var node = nodes[k];
      if (!node) return;

      var previous = cells[k];
      cells[k] = u;

      node.ltp.classList.remove("pending");
      node.ltp.innerHTML = money(u.ltp) +
        (u.change_pct == null ? "" :
          '<span class="chg ' + (u.change_pct >= 0 ? "up" : "down") + '">' +
          (u.change_pct >= 0 ? "+" : "") + u.change_pct.toFixed(2) + "%</span>");

      node.time.textContent = hhmmss(u.updated_ms) + " · " + age(u.updated_ms);
      node.time.dataset.ts = u.updated_ms;

      if (!initial && previous && previous.ltp != null && u.ltp !== previous.ltp) {
        flash(node.ltp, u.ltp > previous.ltp ? "flash-up" : "flash-down");
      }
    });

    if (!initial) {
      totalUpdates += updates.length;
      el.tickCount.textContent = totalUpdates.toLocaleString();
      rateWindow.push({ t: Date.now(), n: updates.length });
    }
  }

  function flash(node, cls) {
    // Restarting the animation requires a reflow between removal and re-add,
    // otherwise a rapid second change is swallowed by the running animation.
    node.classList.remove("flash-up", "flash-down");
    void node.offsetWidth;
    node.classList.add(cls);
  }

  function applySpreads(spreads) {
    if (!spreads) return;
    Object.keys(spreads).forEach(function (symbol) {
      var node = spreadNodes[symbol];
      if (!node) return;
      var s = spreads[symbol];
      node.innerHTML = "<b>" + money(s.spread) + "</b> <span>(" +
        s.spread_bps.toFixed(1) + " bps)</span>";
    });
  }

  /* ------------------------------------------------------------ tickers */

  // Refresh the "age" labels once a second, so a cell that has not changed
  // visibly ages instead of appearing freshly updated.
  setInterval(function () {
    Object.keys(nodes).forEach(function (k) {
      var node = nodes[k].time;
      var ts = node.dataset.ts;
      if (!ts) return;
      node.textContent = hhmmss(+ts) + " · " + age(+ts);
      node.classList.toggle("stale", Date.now() + clockOffset - ts > 15000);
    });
  }, 1000);

  // Rolling updates/sec over a 5 second window.
  setInterval(function () {
    var cutoff = Date.now() - 5000;
    rateWindow = rateWindow.filter(function (e) { return e.t >= cutoff; });
    var total = rateWindow.reduce(function (a, e) { return a + e.n; }, 0);
    el.rate.textContent = (total / 5).toFixed(1);
  }, 1000);

  connect();
})();
