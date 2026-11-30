/* Astro console.
 *
 * Served by the Pi's own nginx, talking to the Pi's own mosquitto over
 * websockets. Nothing here is site-specific: the broker is derived from the
 * address you loaded the page from, so the identical file works at Dangar and
 * at the cabin without configuration. That is the point - two Node-RED flows
 * drift apart, one file in the repo cannot.
 *
 * Archive and render are not Pi operations (the archive lives on the LXD and
 * ffmpeg runs there), so those are published as MQTT commands for Node-RED,
 * which already subscribes to this broker.
 */
(function () {
  "use strict";

  var $ = function (id) { return document.getElementById(id); };
  var PREFIX = "astrophoto";
  var host = location.hostname;
  var WS = "ws://" + host + ":9001";

  $("site").textContent = host;

  /* ── state ─────────────────────────────────────────────────────────────── */
  var PARAMS = {};        // profile name -> its parameters, exactly as the bridge holds them
  var BUILTIN = [];
  /* What a capture will actually use: a stored profile by name, plus the
     fields edited here. The profile travels by NAME, so everything the form
     has no field for (the ramp above all) reaches the bridge intact. */
  var CURRENT = { name: null, p: {} };
  var CAM = null;
  var CAPTURING = false;

  var FIELD_IDS = ["exp", "iso", "frm", "ivl", "dur"];
  /* form field -> the key the bridge uses */
  var KEY = { exp: "exposure", iso: "iso", frm: "frames", ivl: "interval", dur: "duration" };
  var FORM_KEYS = ["exposure", "iso", "frames", "interval", "duration"];
  var RAMP_KEYS = ["iso_start", "iso_end", "exposure_start", "exposure_end", "ramp_duration"];

  /* "1/500" -> 0.002, "20" -> 20, "" -> null. The bridge works in seconds. */
  function num(v) {
    if (v === undefined || v === null) return null;
    var t = String(v).trim();
    if (t === "") return null;
    if (t.indexOf("/") > 0) {
      var a = t.split("/");
      return Number(a[1]) ? Number(a[0]) / Number(a[1]) : NaN;
    }
    return Number(t);
  }
  function near(a, b) { return a === b || (a != null && b != null && Math.abs(a - b) <= 0.02 * Math.abs(b)); }
  function trim2(x) { return String(Math.round(x * 100) / 100); }

  function el(id) { return $(id); }
  function fields() { return FIELD_IDS.map(function (f) { return [f, $(f)]; }); }

  function toast(m) {
    var t = $("toast");
    t.textContent = m; t.hidden = false;
    clearTimeout(toast._t);
    toast._t = setTimeout(function () { t.hidden = true; }, 2600);
  }

  /* ── mqtt ──────────────────────────────────────────────────────────────── */
  var client = mqtt.connect(WS, {
    reconnectPeriod: 3000,
    connectTimeout: 8000,
    clientId: "console_" + Math.random().toString(16).slice(2, 10)
  });

  function pub(topic, obj) {
    client.publish(PREFIX + "/" + topic, JSON.stringify(obj || {}));
  }

  client.on("connect", function () {
    $("conn").textContent = "connected";
    $("conn").classList.add("ok");
    client.subscribe(PREFIX + "/status");
    client.subscribe(PREFIX + "/event/#");
    /* The Pi has no clock of its own. Give it this device's; it takes it
       only if it has not already synchronised from the internet. */
    pub("command/time", { epoch: Date.now() / 1000 });
    pub("query/profiles");
    pub("query/status");
    pub("query/camera");
    pub("query/exposures");
    pub("query/isos");
    loadSessions();
  });

  client.on("reconnect", function () {
    $("conn").textContent = "reconnecting…";
    $("conn").classList.remove("ok");
  });
  client.on("close", function () {
    $("conn").textContent = "disconnected";
    $("conn").classList.remove("ok");
  });
  client.on("error", function (e) {
    $("conn").textContent = "error: " + (e && e.message ? e.message : e);
    $("conn").classList.remove("ok");
  });

  client.on("message", function (topic, buf) {
    var sub = topic.slice(PREFIX.length + 1), d;
    try { d = JSON.parse(buf.toString()); } catch (e) { return; }

    if (sub === "status") {
      /* "waiting" is the gap between two frames of a run: still busy. */
      CAPTURING = d.state === "capturing" || d.state === "waiting";
      setState(d);
    } else if (sub === "event/profiles") {
      PARAMS = d.params || {};
      BUILTIN = d.builtin || [];
      fillProfileList();
    } else if (sub === "event/camera") {
      CAM = d;
      showCamera(d);
      fillLadders();
    } else if (sub === "event/exposures") {
      fillSelect($("exp"), d.exposures || d.speeds || []);
    } else if (sub === "event/isos") {
      fillSelect($("iso"), d.isos || []);
    } else if (sub === "event/frame") {
      CAPTURING = true;
      setState({ state: "capturing", frame: d.frame, total: d.total });
    } else if (sub === "event/complete") {
      CAPTURING = false;
      setState({});
      toast(d.frames + " frame" + (d.frames === 1 ? "" : "s") + " complete" +
            (d.frames_failed ? " (" + d.frames_failed + " failed)" : ""));
      loadSessions();
    } else if (sub === "event/aborted") {
      CAPTURING = false;
      setState({});
      toast("Aborted at frame " + d.frame);
      loadSessions();
    } else if (sub === "event/preview") {
      showShot(d.path);
    } else if (sub === "event/battery") {
      $("c-batt").textContent = d.level;
    } else if (sub === "event/error") {
      var e = $("err");
      e.hidden = false; e.className = "msg bad";
      e.textContent = d.message;
      /* An error is not always the end of a run ("Already capturing" is not).
         Ask the bridge what is true instead of assuming idle. */
      pub("query/status");
    } else if (sub === "event/info") {
      toast(d.message);
    }
  });

  function setState(d) {
    var text = "Idle";
    if (CAPTURING) {
      var where = d && d.frame && d.total ? " " + d.frame + " / " + d.total : "";
      text = (d && d.state === "waiting" ? "Waiting · frame" + where + " done" : "Capturing" + where);
    }
    $("state").textContent = text;
    $("state").classList.toggle("on", CAPTURING);
    /* Abort is never disabled: if this page has the state wrong, the one
       button that must work is this one. Sent while idle it does nothing. */
    $("abort").disabled = false;
    $("fire").disabled = CAPTURING;
    if (d && d.camera) $("c-body").textContent = d.camera;
    if (d && d.free_gb != null) $("c-free").textContent = d.free_gb + " GB";
  }

  function showCamera(d) {
    $("c-body").textContent = d.camera || "—";
    if (d.min_exposure != null) {
      $("c-exp").textContent = fmtExp(d.min_exposure) + " – " + fmtExp(d.max_exposure);
    }
    if (d.min_iso != null) $("c-iso").textContent = d.min_iso + " – " + d.max_iso;
  }

  function fmtExp(v) {
    v = Number(v);
    if (v > 0 && v < 1) return "1/" + Math.round(1 / v);
    return String(v);
  }

  function showShot(path) {
    var file = String(path).split("/").pop();
    var wrap = $("shotwrap");
    wrap.innerHTML = "";
    var img = new Image();
    img.className = "shot";
    img.alt = file;
    img.src = "/" + file + "?t=" + Date.now();
    img.onerror = function () { wrap.textContent = "Preview not readable: " + file; };
    wrap.appendChild(img);
  }

  /* ── profiles ──────────────────────────────────────────────────────────── */
  function isSeq(p) {
    var iv = parseFloat(p.interval) || 0;
    return iv > 0 && ((parseFloat(p.duration) || 0) > 0 || (parseInt(p.frames, 10) || 0) > 0);
  }

  function fillProfileList() {
    var sel = $("profile"), keep = sel.value;
    sel.innerHTML = "";
    var groups = { "Single & burst": [], "Timelapse": [] };
    Object.keys(PARAMS).sort().forEach(function (n) {
      groups[isSeq(PARAMS[n]) ? "Timelapse" : "Single & burst"].push(n);
    });
    Object.keys(groups).forEach(function (g) {
      if (!groups[g].length) return;
      var og = document.createElement("optgroup");
      og.label = g;
      groups[g].forEach(function (n) {
        var o = document.createElement("option");
        o.value = n; o.textContent = n;
        og.appendChild(o);
      });
      sel.appendChild(og);
    });
    if (keep && PARAMS[keep]) sel.value = keep;
    if (!CURRENT.name) {
      CURRENT = { name: sel.value, p: copy(PARAMS[sel.value] || {}) };
    }
    fill();
    refreshForm();
    refreshCurrent();
  }

  function copy(o) { var n = {}; for (var k in o) n[k] = o[k]; return n; }

  function fillSelect(sel, values) {
    if (!values.length) return;
    var keep = sel.value;
    sel.innerHTML = "";
    var none = document.createElement("option");
    none.value = ""; none.textContent = "—";     /* a ramped profile sets none */
    sel.appendChild(none);
    values.forEach(function (v) {
      var o = document.createElement("option");
      o.value = String(v); o.textContent = String(v);
      sel.appendChild(o);
    });
    if (keep) sel.value = keep;
  }

  /* Fallback ladders if the bridge does not answer the queries. Kept coarse on
     purpose - the authoritative list comes from the camera. */
  function fillLadders() {
    if ($("exp").options.length < 2) {
      fillSelect($("exp"), ["1/4000","1/1000","1/500","1/250","1/125","1/60",
                            "0.01","0.5","1","2","4","8","15","20","30","60","120","300"]);
    }
    if ($("iso").options.length < 2) {
      fillSelect($("iso"), [100,200,400,800,1600,3200,6400,12800,32000]);
    }
  }

  /* What the form shows for a stored value. Duration is stored in seconds
     and shown in minutes; everything else is shown as stored. */
  function profileValue(p, f) {
    var v = p[KEY[f]];
    if (v === undefined || v === null || v === "") return "";
    if (f === "dur") return trim2(Number(v) / 60);
    return String(v);
  }

  function fill() {
    var p = PARAMS[$("profile").value] || {};
    fields().forEach(function (pair) {
      var f = pair[0], input = pair[1], want = profileValue(p, f);
      if (input.tagName === "SELECT" && want) {
        /* The ladder says "1/500", the profile says 0.002: match by value. */
        var hit = null, n = num(want);
        Array.prototype.forEach.call(input.options, function (o) {
          if (!hit && o.value !== "" && near(num(o.value), n)) hit = o.value;
        });
        if (!hit) {
          var o = document.createElement("option");
          o.value = want; o.textContent = f === "exp" ? fmtExp(want) : want;
          input.appendChild(o);
          hit = want;
        }
        want = hit;
      }
      input.value = want;
      $("l-" + f).classList.remove("edited");
    });
    $("savename").value = $("profile").value;
    $("savebar").hidden = true;
    showRamp(p);
  }

  function hasRamp(p) {
    return (p.iso_start && p.iso_end) || (p.exposure_start && p.exposure_end);
  }

  function showRamp(p) {
    var r = $("ramp"), bits = [];
    if (p.iso_start && p.iso_end) bits.push("ISO " + p.iso_start + " → " + p.iso_end);
    if (p.exposure_start && p.exposure_end) bits.push(fmtExp(p.exposure_start) + " s → " + fmtExp(p.exposure_end) + " s");
    r.hidden = !bits.length;
    if (bits.length) {
      r.textContent = "Ramp: " + bits.join(", ") +
        (p.ramp_duration ? " over " + human(Number(p.ramp_duration) / 60) + ", then hold." : " across the whole run.") +
        " The ramp sets exposure and ISO; it is kept when you load, shoot or save this profile.";
    }
  }

  /* The form, in the bridge's own units: seconds and plain numbers. */
  function formValues() {
    var o = {};
    fields().forEach(function (pair) {
      var n = num(pair[1].value);
      if (n === null) return;
      o[KEY[pair[0]]] = pair[0] === "dur" ? n * 60 : n;
    });
    return o;
  }

  function sameParams(a, b) {
    return FORM_KEYS.every(function (k) {
      var x = num(a[k]), y = num(b[k]);
      return (x === null && y === null) || near(x, y);
    });
  }

  /* The whole parameter set a save or a capture stands for: the stored
     profile (ramp and all) with the form laid over it. A field emptied in
     the form removes that key. */
  function effective(name) {
    var stored = PARAMS[name] || {}, out = copy(stored), f = formValues();
    /* A run ends by frames or by duration. If you changed one and left the
       other as the profile had it, the one you changed is the one you mean:
       a single-shot profile's "1 frame" must not cut a typed two-hour
       duration down to one frame. The bridge applies the same rule. */
    var changed = function (k) {
      var x = num(f[k]), y = num(stored[k]);
      return !((x === null && y === null) || near(x, y));
    };
    if (changed("duration") && !changed("frames")) delete f.frames;
    else if (changed("frames") && !changed("duration")) delete f.duration;
    FORM_KEYS.forEach(function (k) {
      if (f[k] === undefined) delete out[k];
      else if (!changed(k)) out[k] = stored[k];   /* "1/60" on the ladder is the profile's 0.0167 */
      else out[k] = f[k];
    });
    return out;
  }

  /* What to send for a capture: the profile by name plus only what differs.
     If a field of the stored profile was emptied, the name cannot express
     that, so the full set is sent instead (ramp keys included). */
  function capturePayload(cur) {
    var stored = PARAMS[cur.name];
    if (!stored) return copy(cur.p);
    var emptied = FORM_KEYS.some(function (k) { return stored[k] != null && cur.p[k] === undefined; });
    if (emptied) return copy(cur.p);
    var out = { profile: cur.name };
    FORM_KEYS.forEach(function (k) {
      if (cur.p[k] !== undefined && !near(num(cur.p[k]), num(stored[k]))) out[k] = cur.p[k];
    });
    return out;
  }

  function edits() {
    var p = PARAMS[$("profile").value] || {}, f = formValues(), any = false;
    fields().forEach(function (pair) {
      var k = KEY[pair[0]], x = num(f[k]), y = num(p[k]);
      var diff = !((x === null && y === null) || near(x, y));
      $("l-" + pair[0]).classList.toggle("edited", diff);
      if (diff) any = true;
    });
    if ($("savebar").hidden && any) $("savename").value = $("profile").value;
    $("savebar").hidden = !any;
    return any;
  }

  function human(m) {
    m = Math.round(Number(m) * 10) / 10;
    if (m < 60) return m + " min";
    var h = Math.floor(m / 60), r = Math.round(m % 60);
    return h + "h" + (r ? " " + r + "m" : "");
  }

  /* interval + a bound = a sequence. The only rule, and the same one the
     bridge enforces - shown here before you commit rather than as an error.
     p is in the bridge's units: duration in SECONDS. */
  function describe(p) {
    var iv = num(p.interval) || 0,
        du = num(p.duration) || 0,
        fr = parseInt(p.frames, 10) || 0;
    if (iv > 0 && !du && !fr) return { bad: "An interval needs frames or a duration, or it would run forever." };
    if (du > 0 && !iv) return { bad: "A duration needs an interval — how long between frames?" };
    if (iv > 0) {
      var n = fr || Math.ceil(du / iv), mins = n * iv / 60;
      return { what: n + " frames over " + human(mins), tl: true,
               text: "A frame every " + iv + "s for " + human(mins) + " — " + n + " frames." +
                     (hasRamp(p) ? " Ramped." : "") };
    }
    var f = fr || 1;
    return { what: f + " frame" + (f === 1 ? "" : "s"),
             text: (f === 1 ? "One" : f) + " frame" + (f === 1 ? "" : "s") +
                   " at " + (p.exposure != null ? fmtExp(p.exposure) : "?") + "s, ISO " + (p.iso || "?") + "." };
  }

  function refreshForm() {
    var name = $("profile").value;
    var dirty = edits(), d = describe(effective(name)), m = $("msg");
    m.className = "msg";
    if (d.bad) { m.className = "msg warn"; m.textContent = d.bad; $("load").disabled = true; }
    else { m.textContent = d.text; $("load").disabled = false; }

    var loaded = name === CURRENT.name && sameParams(effective(name), CURRENT.p);
    var lm = $("loadmsg");
    lm.hidden = loaded || !!d.bad;
    if (!lm.hidden) lm.textContent = "Not the current profile — press Load to shoot with this.";
    $("load").textContent = dirty ? "Load these settings" : "Load as current profile";

    var nm = ($("savename").value || "").trim().toLowerCase().replace(/\s+/g, "-");
    var btn = $("save");
    if (!nm) { btn.textContent = "Save"; btn.disabled = true; }
    else if (PARAMS[nm]) { btn.textContent = "Save to " + nm; btn.disabled = false; }
    else { btn.textContent = "Create " + nm; btn.disabled = false; }
  }

  function refreshCurrent() {
    var d = describe(CURRENT.p);
    var modified = CURRENT.name && PARAMS[CURRENT.name] && !sameParams(CURRENT.p, PARAMS[CURRENT.name]);
    var ramp = hasRamp(CURRENT.p);
    $("s-prof").textContent = (CURRENT.name || "—") + (modified ? " (modified)" : "");
    $("s-what").textContent = d.what || "—";
    $("s-exp").textContent = ramp && CURRENT.p.exposure_start
      ? fmtExp(CURRENT.p.exposure_start) + "s → " + fmtExp(CURRENT.p.exposure_end) + "s"
      : (CURRENT.p.exposure != null ? fmtExp(CURRENT.p.exposure) + "s" : "—");
    $("s-iso").textContent = ramp && CURRENT.p.iso_start
      ? CURRENT.p.iso_start + " → " + CURRENT.p.iso_end
      : (CURRENT.p.iso != null ? CURRENT.p.iso : "—");
    $("fire").textContent = d.tl ? "Start timelapse" : "Capture";
    $("fire").disabled = !!d.bad || CAPTURING;
  }

  $("profile").addEventListener("change", function () { fill(); refreshForm(); });
  FIELD_IDS.forEach(function (f) {
    $(f).addEventListener("input", function () { refreshForm(); });
    $(f).addEventListener("change", function () { refreshForm(); });
  });
  $("savename").addEventListener("input", refreshForm);

  $("reset").addEventListener("click", function () { fill(); refreshForm(); });

  $("save").addEventListener("click", function () {
    var n = ($("savename").value || "").trim().toLowerCase().replace(/\s+/g, "-");
    if (!n) { $("savename").focus(); return; }
    /* Everything the profile on screen stands for, ramp included. Always
       profile/add: profile/save ignores what it is sent and stores the
       bridge's active settings under the name instead. */
    var p = effective($("profile").value), isNew = !PARAMS[n];
    /* the prefix is only a label; the parameters decide what it does */
    if (isNew && isSeq(p) && n.indexOf("timelapse-") !== 0) n = "timelapse-" + n;
    var payload = copy(p); payload.name = n;
    pub("command/profile/add", payload);
    PARAMS[n] = p;
    toast((isNew ? "Created " : "Saved to ") + n);
    fillProfileList();
    $("profile").value = n;
    fill(); refreshForm();
    pub("query/profiles");
  });

  $("load").addEventListener("click", function () {
    var name = $("profile").value, p = effective(name);
    CURRENT = { name: name, p: p };
    /* If it matches the stored profile, tell the bridge too, so a bare
       /astro capture from Telegram uses the same thing. Edited values are
       sent with the capture itself instead. */
    if (PARAMS[name] && sameParams(p, PARAMS[name])) pub("command/profile/load", { name: name });
    refreshCurrent(); refreshForm();
    toast("Loaded " + name);
  });

  $("fire").addEventListener("click", function () {
    $("err").hidden = true;
    pub("command/capture", capturePayload(CURRENT));
    toast("Capture requested");
  });
  $("preview").addEventListener("click", function () {
    $("err").hidden = true;
    pub("command/preview", {});
    toast("Preview requested");
  });
  $("focus").addEventListener("click", function () {
    $("err").hidden = true;
    /* One frame at the focus-check settings; the Pi answers with a full-size
       crop around the brightest point and a sharpness number. */
    pub("command/capture", { profile: "focus-check", focus: true });
    toast("Focus check requested");
  });
  $("abort").addEventListener("click", function () {
    pub("command/abort", {});
    toast("Abort sent");
  });
  $("shutdown").addEventListener("click", function () {
    if (window.confirm("Shut the Pi down? You will need to cut and restore its power to start it again.")) {
      pub("command/power", { action: "shutdown" });
    }
  });
  $("reboot").addEventListener("click", function () {
    if (window.confirm("Restart the Pi? It takes about a minute.")) pub("command/power", { action: "reboot" });
  });
  $("batt").addEventListener("click", function () {
    $("c-batt").textContent = "asking… (up to 20 s)";
    pub("query/battery");
  });

  /* ── sessions ──────────────────────────────────────────────────────────────
     Read from nginx's JSON autoindex of /shots, so the console does not need a
     bridge round-trip to know what is on this Pi. Frames are grouped by run:
     the YYYYMMDD_HHMMSS in their filename, the id /astro render takes.

     Archiving is not offered here. It is done by Node-RED on the site server
     from a Telegram command, and nothing on this Pi can start it; the old
     Archive button published a query that did nothing and then called the
     run archived. The table shows the night to give that command instead. */
  function loadSessions() {
    fetch("/list/?t=" + Date.now())
      .then(function (r) { return r.ok ? r.json() : []; })
      .then(function (list) { render(group(list)); })
      .catch(function () { render([]); });
  }

  /* Nights run noon to noon and are named for the morning they end, as the
     bridge does it. */
  function nightOf(date, hhmmss) {
    var d = new Date(Date.UTC(+date.slice(0, 4), +date.slice(4, 6) - 1, +date.slice(6, 8)));
    if (hhmmss >= "120000") d.setUTCDate(d.getUTCDate() + 1);
    return d.toISOString().slice(0, 10).replace(/-/g, "");
  }

  function group(list) {
    var by = {};
    list.forEach(function (f) {
      if (!f.name || f.type !== "file") return;
      if (!/\.(arw|fits?|fit)$/i.test(f.name)) return;
      var m = f.name.match(/^(.*_(\d{8})_(\d{6}))_(\d{4})_/);
      if (!m) return;
      var id = m[2] + "_" + m[3];
      if (!by[id]) by[id] = { id: id, stem: m[1], night: nightOf(m[2], m[3]), frames: 0, last: 0 };
      by[id].frames++;
      by[id].last = Math.max(by[id].last, +m[4]);
    });
    return Object.keys(by).sort().reverse().map(function (k) { return by[k]; });
  }

  function link(label, href) {
    var a = document.createElement("a");
    a.textContent = label; a.href = href; a.target = "_blank"; a.rel = "noopener";
    return a;
  }

  function pad4(n) { return ("000" + n).slice(-4); }

  function render(sessions) {
    var pb = $("photo-rows"), tb = $("tl-rows");
    pb.innerHTML = ""; tb.innerHTML = "";
    var photos = sessions.filter(function (s) { return s.frames <= 1; });
    var lapses = sessions.filter(function (s) { return s.frames > 1; });

    if (!photos.length) pb.innerHTML = '<tr><td colspan="3" class="empty">No photos on this Pi.</td></tr>';
    photos.forEach(function (s) {
      var tr = document.createElement("tr");
      tr.innerHTML = '<td class="id">' + s.id + '</td><td class="status">' + s.night + "</td>";
      var td = document.createElement("td"); td.className = "act";
      td.appendChild(link("Preview", "/" + s.stem + "_" + pad4(s.last) + "_1_preview.jpg"));
      tr.appendChild(td); pb.appendChild(tr);
    });

    if (!lapses.length) tb.innerHTML = '<tr><td colspan="4" class="empty">No timelapses on this Pi.</td></tr>';
    lapses.forEach(function (s) {
      var tr = document.createElement("tr");
      tr.innerHTML = '<td class="id">' + s.id + '</td><td>' + s.frames +
                     '</td><td class="status">' + s.night + "</td>";
      var td = document.createElement("td"); td.className = "act";
      td.appendChild(link("Last frame", "/" + s.stem + "_" + pad4(s.last) + "_1_preview.jpg"));
      tr.appendChild(td); tb.appendChild(tr);
    });
  }

  fillLadders();
  setState({});
})();
