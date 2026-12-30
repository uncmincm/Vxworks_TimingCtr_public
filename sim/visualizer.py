import json
from pathlib import Path
from typing import Dict, List

from .engine import SimulationResult
from .models import units_to_ms


def _serialize_result(res: SimulationResult) -> Dict:
    return {
        "mode": res.mode,
        "duration_ms": res.duration_ms,
        "steady_start_ms": res.steady_start_ms,
        "tasks": [
            {
                "id": t.task_id,
                "name": t.name,
                "period_ms": t.period_ms,
                "wcet_ms": t.wcet_ms,
                "priority": t.priority,
                "anchor": t.anchor,
                "init_off": res.initial_offsets.get(t.task_id, 0),
                "final_off": res.final_offsets.get(t.task_id, 0),
                "spike_time_ms": t.spike_time_ms,
                "spike_wcet_ms": t.spike_wcet_ms,
            }
            for t in res.tasks
        ],
        "slices": [
            [
                round(units_to_ms(s.start_u), 2),
                round(units_to_ms(s.end_u), 2),
                s.running_task_id,
                s.active_task_ids,
            ]
            for s in res.slices
            if s.running_task_id is not None or len(s.active_task_ids) > 0
        ],
        "concurrency_per_ms": res.concurrency_per_ms,
        "offset_events": [
            {
                "t": round(units_to_ms(e.time_u), 2),
                "task_id": e.task_id,
                "old": e.old_offset_ms,
                "new": e.new_offset_ms,
                "target": e.target_offset_ms,
            }
            for e in res.offset_events
        ],
        "summary": res.summary,
        "steady_summary": res.steady_summary,
        "per_task_summary": {str(k): v for k, v in res.per_task_summary.items()},
        "per_task_steady_summary": {str(k): v for k, v in res.per_task_steady_summary.items()},
    }


def generate_html_report(
    results: List[SimulationResult],
    output_path: Path,
    title: str = "VxWorks Single-Core Task Manager & Schedule Map Simulator",
) -> Path:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    payload = [_serialize_result(r) for r in results]
    data_json = json.dumps(payload, ensure_ascii=False)

    html = f"""<!DOCTYPE html>
<html lang="ko">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>{title}</title>
<style>
  :root {{
    --bg: #0f172a; --panel: #1e293b; --border: #334155;
    --text: #e2e8f0; --muted: #94a3b8;
    --ok: #38bdf8; --warn: #f59e0b; --danger: #ef4444; --accent: #a855f7; --green: #22c55e;
  }}
  * {{ box-sizing: border-box; }}
  body {{
    margin: 0; padding: 20px; background: var(--bg); color: var(--text);
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
  }}
  h1 {{ margin: 0 0 6px 0; font-size: 20px; }}
  .subtitle {{ color: var(--muted); font-size: 13px; margin-bottom: 18px; }}
  .panel {{
    background: var(--panel); border: 1px solid var(--border);
    border-radius: 10px; padding: 14px 16px; margin-bottom: 16px;
  }}
  table {{ width: 100%; border-collapse: collapse; font-size: 13px; }}
  th, td {{ padding: 8px 10px; border-bottom: 1px solid var(--border); text-align: right; }}
  th:first-child, td:first-child {{ text-align: left; }}
  th {{ color: var(--muted); font-weight: 600; }}
  .tabs {{ display: flex; gap: 8px; flex-wrap: wrap; align-items: center; margin-bottom: 12px; }}
  button {{
    background: #0f172a; color: var(--text); border: 1px solid var(--border);
    padding: 7px 14px; border-radius: 6px; cursor: pointer; font-size: 13px;
  }}
  button.active {{ background: #2563eb; border-color: #3b82f6; color: #fff; font-weight: 600; }}
  button:hover:not(.active) {{ border-color: #64748b; }}
  .controls {{
    display: flex; gap: 12px; flex-wrap: wrap; align-items: center;
    font-size: 13px; color: var(--muted); margin-bottom: 10px;
  }}
  .legend {{ display: flex; gap: 16px; flex-wrap: wrap; font-size: 12px; margin-bottom: 10px; }}
  .leg-item {{ display: flex; align-items: center; gap: 6px; }}
  .swatch {{ width: 14px; height: 14px; border-radius: 3px; display: inline-block; }}
  canvas {{ width: 100%; display: block; background: #0b1120; border-radius: 6px; border: 1px solid var(--border); }}
  .section-title {{ font-size: 14px; font-weight: 600; margin: 12px 0 6px 0; }}
  .badge-good {{ color: var(--green); font-weight: 600; }}
  .badge-bad {{ color: var(--danger); font-weight: 600; }}
  #tooltip {{
    position: fixed; pointer-events: none; background: rgba(15,23,42,0.95);
    border: 1px solid #475569; padding: 6px 10px; border-radius: 6px;
    font-size: 12px; display: none; z-index: 99; white-space: pre;
  }}
</style>
</head>
<body>
  <h1>{title}</h1>
  <div class="subtitle">싱글코어 고정 우선순위 선점형 RTOS 시뮬레이션 — 겹침 구간 색상 표시 및 동시 경합 태스크 수 그래프</div>

  <div class="panel">
    <div class="section-title" style="margin-top:0">모드별 핵심 평가지표(KPI) 비교</div>
    <table id="kpiTable"></table>
  </div>

  <div class="panel">
    <div class="tabs" id="modeTabs"></div>
    <div class="controls">
      <span>구간 보기:</span>
      <button onclick="setWindow(0, 100)">0~100ms</button>
      <button onclick="setWindow(0, 200)">0~200ms</button>
      <button onclick="setWindow(200, 400)">200~400ms</button>
      <button onclick="setWindow(400, 600)">400~600ms</button>
      <button onclick="setWindow(600, 800)">600~800ms</button>
      <button onclick="setWindow(800, 1000)">800~1000ms</button>
      <button onclick="setWindow(0, currentData().duration_ms)">전체</button>
      <span id="winLabel" style="margin-left:auto;color:#e2e8f0"></span>
    </div>
    <div class="controls">
      <label>시작(ms): <input type="range" id="startSlider" min="0" max="900" value="0" step="10" oninput="onSlider()"></label>
      <label>폭(ms): <input type="range" id="spanSlider" min="50" max="1000" value="200" step="50" oninput="onSlider()"></label>
    </div>

    <div class="legend">
      <div class="leg-item"><span class="swatch" style="background:#38bdf8"></span>단독 실행 (겹침 없음)</div>
      <div class="leg-item"><span class="swatch" style="background:#f59e0b"></span>2개 태스크 겹침 (실행 중)</div>
      <div class="leg-item"><span class="swatch" style="background:rgba(245,158,11,0.35);border:1px solid #f59e0b"></span>2개 겹침 (대기/선점됨)</div>
      <div class="leg-item"><span class="swatch" style="background:#ef4444"></span>3개+ 다중 충돌 (실행 중)</div>
      <div class="leg-item"><span class="swatch" style="background:rgba(239,68,68,0.35);border:1px solid #ef4444"></span>3개+ 다중 충돌 (대기/선점됨)</div>
      <div class="leg-item"><span class="swatch" style="background:#a855f7"></span>태스크 매니저 오프셋 조정 시점</div>
    </div>

    <div class="section-title">1) 태스크 실행 타임라인 (Gantt Chart — 겹침 색상 하이라이트)</div>
    <canvas id="ganttCanvas" height="320"></canvas>

    <div class="section-title">2) 시간축별 동시 겹침 태스크 개수 (Concurrent Active Tasks / ms)</div>
    <canvas id="overlapCanvas" height="170"></canvas>
  </div>

  <div id="tooltip"></div>

<script>
const DATA = {data_json};
const MODE_LABELS = {{
  baseline: "Baseline (Offset = 0)",
  random: "Random Offset",
  uniform: "Uniform (T/N)",
  release_spread: "Release-Spread (주기 기반)",
  static_opt: "Static Schedule Map (제안-정적)",
  online_adaptive: "Online Adaptive (제안-동적)"
}};

let activeIdx = 0;
let winStart = 0;
let winSpan = Math.min(200, DATA[0].duration_ms);

function currentData() {{ return DATA[activeIdx]; }}

function buildKpiTable() {{
  const tbl = document.getElementById("kpiTable");
  const base = DATA[0].summary;
  let html = `<tr>
    <th>모드</th>
    <th>CPU 점유율</th>
    <th>총 겹침 시간(ms)</th>
    <th>3개+ 다중충돌(ms)</th>
    <th>겹침 Job 비율</th>
    <th>최대 동시겹침</th>
    <th>선점 횟수</th>
    <th>최대 WCRT(ms)</th>
    <th>최대 지연(ms)</th>
    <th>데드라인 미스</th>
    <th>오프셋 조정</th>
  </tr>`;
  DATA.forEach((d, idx) => {{
    const s = d.summary;
    const overlapDelta = idx > 0 && base.overlap_time_ms > 0
      ? ` <span class="badge-good">(${{Math.round((s.overlap_time_ms - base.overlap_time_ms)/base.overlap_time_ms*100)}}%)</span>`
      : "";
    const wcrtDelta = idx > 0 && base.max_wcrt_ms > 0
      ? ` <span class="badge-good">(${{Math.round((s.max_wcrt_ms - base.max_wcrt_ms)/base.max_wcrt_ms*100)}}%)</span>`
      : "";
    html += `<tr>
      <td><b>${{MODE_LABELS[d.mode] || d.mode}}</b></td>
      <td>${{s.cpu_utilization_pct}}%</td>
      <td>${{s.overlap_time_ms}}${{overlapDelta}}</td>
      <td>${{s.multi3_time_ms}}</td>
      <td>${{s.overlapped_job_pct}}%</td>
      <td>${{s.peak_concurrent}}개</td>
      <td>${{s.total_preemptions}}</td>
      <td>${{s.max_wcrt_ms}}${{wcrtDelta}}</td>
      <td>${{s.max_release_delay_ms}}</td>
      <td class="${{s.deadline_misses > 0 ? 'badge-bad' : 'badge-good'}}">${{s.deadline_misses}}</td>
      <td>${{s.offset_adjustments}}회</td>
    </tr>`;
  }});
  tbl.innerHTML = html;
}}

function buildTabs() {{
  const box = document.getElementById("modeTabs");
  box.innerHTML = "";
  DATA.forEach((d, i) => {{
    const btn = document.createElement("button");
    btn.textContent = MODE_LABELS[d.mode] || d.mode;
    if (i === activeIdx) btn.className = "active";
    btn.onclick = () => {{ activeIdx = i; buildTabs(); drawAll(); }};
    box.appendChild(btn);
  }});
}}

function setWindow(s, e) {{
  const dur = currentData().duration_ms;
  winStart = Math.max(0, Math.min(s, dur - 50));
  winSpan = Math.max(50, Math.min(e - winStart, dur - winStart));
  document.getElementById("startSlider").max = Math.max(0, dur - 50);
  document.getElementById("startSlider").value = winStart;
  document.getElementById("spanSlider").max = dur;
  document.getElementById("spanSlider").value = winSpan;
  drawAll();
}}

function onSlider() {{
  const dur = currentData().duration_ms;
  winStart = parseInt(document.getElementById("startSlider").value, 10);
  winSpan = parseInt(document.getElementById("spanSlider").value, 10);
  if (winStart + winSpan > dur) winStart = Math.max(0, dur - winSpan);
  drawAll();
}}

function drawAll() {{
  const d = currentData();
  const winEnd = Math.min(d.duration_ms, winStart + winSpan);
  document.getElementById("winLabel").textContent = `표시 구간: ${{winStart}}ms ~ ${{winEnd}}ms (총 ${{d.duration_ms}}ms)`;
  drawGantt(d, winStart, winEnd);
  drawOverlap(d, winStart, winEnd);
}}

function drawGantt(d, t0, t1) {{
  const canvas = document.getElementById("ganttCanvas");
  const dpr = window.devicePixelRatio || 1;
  const rowH = 34;
  const topPad = 24, botPad = 24, leftPad = 175, rightPad = 16;
  const cssW = canvas.clientWidth || 1000;
  const cssH = topPad + d.tasks.length * rowH + botPad;
  canvas.style.height = cssH + "px";
  canvas.width = Math.floor(cssW * dpr);
  canvas.height = Math.floor(cssH * dpr);

  const ctx = canvas.getContext("2d");
  ctx.scale(dpr, dpr);
  ctx.clearRect(0, 0, cssW, cssH);

  const plotW = cssW - leftPad - rightPad;
  const xOf = t => leftPad + ((t - t0) / (t1 - t0)) * plotW;

  // Grid & time ticks
  const step = (t1 - t0) <= 100 ? 10 : ((t1 - t0) <= 300 ? 20 : 50);
  ctx.strokeStyle = "#1e293b";
  ctx.fillStyle = "#94a3b8";
  ctx.font = "11px monospace";
  for (let t = Math.ceil(t0 / step) * step; t <= t1; t += step) {{
    const x = xOf(t);
    ctx.beginPath(); ctx.moveTo(x, topPad); ctx.lineTo(x, cssH - botPad); ctx.stroke();
    ctx.fillText(t + "ms", x - 12, cssH - 8);
  }}

  // Row backgrounds & labels
  const rowMap = {{}};
  d.tasks.forEach((task, i) => {{
    rowMap[task.id] = i;
    const y = topPad + i * rowH;
    ctx.fillStyle = i % 2 === 0 ? "rgba(30,41,59,0.35)" : "rgba(15,23,42,0.2)";
    ctx.fillRect(leftPad, y, plotW, rowH - 2);

    ctx.fillStyle = "#e2e8f0";
    ctx.font = "12px monospace";
    const anchorTag = task.anchor ? "★" : "";
    ctx.fillText(`${{anchorTag}}${{task.name}} (T=${{task.period_ms}},C=${{task.wcet_ms}})`, 8, y + 14);
    ctx.fillStyle = "#94a3b8";
    ctx.font = "10px monospace";
    ctx.fillText(`P=${{task.priority}}  φ:${{task.init_off}}→${{task.final_off}}ms`, 8, y + 27);
  }});

  // Draw slices
  for (const s of d.slices) {{
    const [st, en, runId, activeIds] = s;
    if (en <= t0 || st >= t1) continue;
    const cs = Math.max(st, t0);
    const ce = Math.min(en, t1);
    const x = xOf(cs);
    const w = Math.max(1.2, xOf(ce) - x);
    const cnt = activeIds.length;

    for (const tid of activeIds) {{
      const row = rowMap[tid];
      if (row === undefined) continue;
      const y = topPad + row * rowH + 4;
      const h = rowH - 10;
      const isRunning = (tid === runId);

      if (cnt === 1) {{
        ctx.fillStyle = "#38bdf8";
      }} else if (cnt === 2) {{
        ctx.fillStyle = isRunning ? "#f59e0b" : "rgba(245, 158, 11, 0.32)";
      }} else {{
        ctx.fillStyle = isRunning ? "#ef4444" : "rgba(239, 68, 68, 0.32)";
      }}
      ctx.fillRect(x, y, w, h);

      if (!isRunning && cnt >= 2) {{
        ctx.strokeStyle = cnt === 2 ? "#f59e0b" : "#ef4444";
        ctx.lineWidth = 0.8;
        ctx.strokeRect(x, y, w, h);
      }}
    }}
  }}

  // Draw offset shift events
  ctx.strokeStyle = "rgba(168, 85, 247, 0.7)";
  ctx.setLineDash([3, 3]);
  ctx.lineWidth = 1;
  for (const ev of d.offset_events) {{
    if (ev.t < t0 || ev.t > t1) continue;
    const x = xOf(ev.t);
    ctx.beginPath(); ctx.moveTo(x, topPad); ctx.lineTo(x, cssH - botPad); ctx.stroke();
  }}
  ctx.setLineDash([]);
}}

function drawOverlap(d, t0, t1) {{
  const canvas = document.getElementById("overlapCanvas");
  const dpr = window.devicePixelRatio || 1;
  const topPad = 16, botPad = 24, leftPad = 175, rightPad = 16;
  const cssW = canvas.clientWidth || 1000;
  const cssH = 170;
  canvas.style.height = cssH + "px";
  canvas.width = Math.floor(cssW * dpr);
  canvas.height = Math.floor(cssH * dpr);

  const ctx = canvas.getContext("2d");
  ctx.scale(dpr, dpr);
  ctx.clearRect(0, 0, cssW, cssH);

  const plotW = cssW - leftPad - rightPad;
  const plotH = cssH - topPad - botPad;
  const maxY = Math.max(4, d.summary.peak_concurrent || 4);
  const xOf = t => leftPad + ((t - t0) / (t1 - t0)) * plotW;
  const yOf = v => topPad + plotH - (v / maxY) * plotH;

  // Horizontal Y grid
  ctx.strokeStyle = "#1e293b";
  ctx.fillStyle = "#94a3b8";
  ctx.font = "11px monospace";
  for (let v = 0; v <= maxY; v++) {{
    const y = yOf(v);
    ctx.beginPath(); ctx.moveTo(leftPad, y); ctx.lineTo(cssW - rightPad, y); ctx.stroke();
    ctx.fillText(v + "개", leftPad - 34, y + 4);
  }}

  // Warning threshold line at 2
  ctx.strokeStyle = "rgba(245, 158, 11, 0.45)";
  ctx.setLineDash([4, 4]);
  ctx.beginPath(); ctx.moveTo(leftPad, yOf(2)); ctx.lineTo(cssW - rightPad, yOf(2)); ctx.stroke();
  ctx.setLineDash([]);

  // Bars per ms
  const msStart = Math.floor(t0);
  const msEnd = Math.min(d.concurrency_per_ms.length, Math.ceil(t1));
  const barW = Math.max(1.2, plotW / (t1 - t0));

  for (let ms = msStart; ms < msEnd; ms++) {{
    const v = d.concurrency_per_ms[ms];
    if (v <= 0) continue;
    const x = xOf(ms);
    const y = yOf(v);
    ctx.fillStyle = v === 1 ? "#38bdf8" : (v === 2 ? "#f59e0b" : "#ef4444");
    ctx.fillRect(x, y, barW, (topPad + plotH) - y);
  }}

  // X ticks
  const step = (t1 - t0) <= 100 ? 10 : ((t1 - t0) <= 300 ? 20 : 50);
  ctx.fillStyle = "#94a3b8";
  for (let t = Math.ceil(t0 / step) * step; t <= t1; t += step) {{
    ctx.fillText(t + "ms", xOf(t) - 12, cssH - 6);
  }}

  // Interactive hover tooltip
  canvas.onmousemove = (e) => {{
    const rect = canvas.getBoundingClientRect();
    const mx = e.clientX - rect.left;
    const tip = document.getElementById("tooltip");
    if (mx < leftPad || mx > cssW - rightPad) {{ tip.style.display = "none"; return; }}
    const ms = Math.floor(t0 + ((mx - leftPad) / plotW) * (t1 - t0));
    if (ms >= 0 && ms < d.concurrency_per_ms.length) {{
      const v = d.concurrency_per_ms[ms];
      tip.textContent = `시각: ${{ms}}ms\\n동시 경합 태스크: ${{v}}개` + (v >= 2 ? " (겹침 발생!)" : " (안전)");
      tip.style.left = (e.clientX + 12) + "px";
      tip.style.top = (e.clientY - 28) + "px";
      tip.style.display = "block";
    }}
  }};
  canvas.onmouseleave = () => {{ document.getElementById("tooltip").style.display = "none"; }};
}}

buildKpiTable();
buildTabs();
setWindow(0, Math.min(200, DATA[0].duration_ms));
window.addEventListener("resize", drawAll);
</script>
</body>
</html>
"""
    output_path.write_text(html, encoding="utf-8")
    return output_path
