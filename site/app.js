(function () {
  "use strict";
  const $ = (id) => document.getElementById(id);
  const EXAMPLE = [
    '{"event_id":"evt-001","key":"orders","event_time":"2026-12-01T00:00:10Z","value":10}',
    '{"event_id":"evt-002","key":"orders","event_time":"2026-12-01T00:01:10Z","value":20}',
    '{"event_id":"evt-003","key":"orders","event_time":"2026-12-01T00:00:40Z","value":50}',
    '{"event_id":"evt-004","key":"orders","event_time":"2026-12-01T00:02:15Z","value":40}',
    '{"event_id":"evt-005","key":"orders","event_time":"2026-12-01T00:00:45Z","value":999}',
    '{"event_id":"evt-006","key":"orders","event_time":"2026-12-01 00:03:00","value":1}',
  ].join("\n");
  const FILES = ["__init__.py", "core.py", "batch.py"];
  const PY = `
import json
from js import __ewe_text, __ewe_cfg
from eventwindow.batch import run_text
from eventwindow.core import EngineConfig
cfg = __ewe_cfg.to_py()
try:
    out = run_text(__ewe_text, EngineConfig(**{k: int(v) for k, v in cfg.items()}))
    result = json.dumps(out)
except ValueError as error:
    result = json.dumps({"error": str(error)})
result
`;
  let pyodide;

  function cell(text, cls) {
    const td = document.createElement("td");
    if (cls) { const s = document.createElement("span"); s.className = "tag " + cls; s.textContent = text; td.appendChild(s); }
    else td.textContent = text;
    return td;
  }
  function rows(tbody, items, empty) {
    tbody.textContent = "";
    if (!items.length) { const tr = document.createElement("tr"); const td = cell(empty); td.colSpan = 9; td.style.color = "var(--mute)"; tr.appendChild(td); tbody.appendChild(tr); return; }
    for (const cells of items) { const tr = document.createElement("tr"); cells.forEach((c) => tr.appendChild(c)); tbody.appendChild(tr); }
  }
  const css = (status) => status.startsWith("accepted (late") ? "late" : status === "too late" ? "toolate" : status;
  const short = (t) => (t || "").replace("T", " ").replace("Z", "");

  function render(out) {
    const s = out.summary;
    $("stats").textContent = "";
    [["accepted", s.accepted_events], ["duplicates", s.duplicate_events], ["too late", s.late_events], ["rejected", s.rejected_records], ["windows", s.completed_windows]].forEach(([k, v]) => {
      const d = document.createElement("div"); d.className = "stat"; const b = document.createElement("b"); b.textContent = v; d.append(b, k); $("stats").appendChild(d); });
    rows($("trace"), out.trace.map((t) => [cell(t.line), cell(t.status, css(t.status)), cell(short(t.watermark) || "none yet")]), "No input.");
    rows($("windows"), out.windows.map((w) => [cell(w.key), cell(short(w.window_start)), cell(short(w.window_end)), cell(w.count), cell(w.total)]), "No windows.");
    const problems = [...out.rejected_records.map((r) => [cell(r.line), cell(r.reason, "rejected")]), ...out.late_events.map((r) => [cell(r.line), cell(r.reason + " (" + r.event.event_id + ")", "toolate")])]
      .sort((a, b) => Number(a[0].textContent) - Number(b[0].textContent));
    rows($("problems"), problems, "None.");
  }

  async function run() {
    window.__ewe_text = $("input").value;
    window.__ewe_cfg = { window_seconds: $("window").value, out_of_order_seconds: $("ooo").value, allowed_lateness_seconds: $("late").value };
    const parsed = JSON.parse(await pyodide.runPythonAsync(PY));
    if (parsed.error) { $("msg").textContent = parsed.error; $("msg").className = "msg err"; return; }
    $("msg").textContent = `Processed ${parsed.summary.input_records} rows. Final watermark: ${short(parsed.summary.watermark) || "none"}.`; $("msg").className = "msg";
    render(parsed);
  }

  async function boot() {
    $("input").value = EXAMPLE;
    $("example").addEventListener("click", () => { $("input").value = EXAMPLE; $("window").value = 60; $("ooo").value = 20; $("late").value = 15; if (pyodide) run(); });
    pyodide = await loadPyodide();
    pyodide.FS.mkdirTree("/eventwindow_src/eventwindow");
    for (const f of FILES) {
      const res = await fetch("py/eventwindow/" + f);
      if (!res.ok) throw new Error("Could not load " + f);
      pyodide.FS.writeFile("/eventwindow_src/eventwindow/" + f, await res.text());
    }
    pyodide.runPython("import sys; sys.path.insert(0, '/eventwindow_src')");
    $("run").disabled = false; $("run").textContent = "Run engine";
    $("run").addEventListener("click", () => run().catch((e) => { $("msg").textContent = String(e); $("msg").className = "msg err"; }));
    await run();
  }
  boot().catch((e) => { $("msg").textContent = "Could not start the engine: " + e.message; $("msg").className = "msg err"; });
})();
