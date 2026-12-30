"""In-browser simulation entrypoints for the static GitHub Pages (Pyodide) demo.

Pure Python standard library only. Mirrors `run_sim.py` presets and
`web_server.py` bundle/CSV formatting without touching the local filesystem.
"""

import csv
import io
import json
import random
from typing import Dict, List

from sim.engine import SimulationResult, SingleCoreRTOSEngine
from sim.models import KernelOverheadConfig, TaskSpec
from sim.task_manager import TaskManager
from sim.visualizer import _serialize_result

LAST_RESULTS: List[SimulationResult] = []
LAST_META: Dict = {}

_UNITS = {
    "total_jobs": "count",
    "cpu_utilization_pct": "%",
    "overlap_time_ms": "ms",
    "multi3_time_ms": "ms",
    "overlapped_job_pct": "%",
    "multi3_jobs": "count",
    "peak_concurrent": "tasks",
    "total_preemptions": "count",
    "max_wcrt_ms": "ms",
    "lowest_prio_wcrt_ms": "ms",
    "avg_release_delay_ms": "ms",
    "max_release_delay_ms": "ms",
    "avg_release_jitter_ms": "ms",
    "max_release_jitter_ms": "ms",
    "contention_jitter_avg_ms": "ms",
    "contention_jitter_max_ms": "ms",
    "phase_shift_disp_max_ms": "ms",
    "anchor_max_jitter_ms": "ms",
    "max_period_dev_pct": "%",
    "init_convergence_ms": "ms",
    "spike_reconvergence_ms": "ms",
    "kernel_overhead_ms": "ms",
    "mgr_bg_cpu_ms": "ms",
    "deadline_misses": "count",
    "offset_adjustments": "count",
}


def build_control_preset(jitter: float, enable_spike: bool = True) -> List[TaskSpec]:
    """Realistic VxWorks control board task set (harmonic periods + asymmetric WCET)."""
    return [
        TaskSpec(
            task_id=0, name="T0_ServoCtrl", period_ms=10, wcet_ms=1.6,
            priority=10, anchor=True, jitter_ratio=jitter * 0.5,
        ),
        TaskSpec(
            task_id=1, name="T1_SensorFuse", period_ms=20, wcet_ms=3.2,
            priority=20, anchor=False, jitter_ratio=jitter,
            spike_time_ms=450 if enable_spike else None,
            spike_wcet_ms=5.0 if enable_spike else None,
        ),
        TaskSpec(
            task_id=2, name="T2_NavFilter", period_ms=20, wcet_ms=2.8,
            priority=30, anchor=False, jitter_ratio=jitter,
        ),
        TaskSpec(
            task_id=3, name="T3_CanComm", period_ms=50, wcet_ms=4.5,
            priority=40, anchor=False, jitter_ratio=jitter,
        ),
        TaskSpec(
            task_id=4, name="T4_BIT_Diag", period_ms=50, wcet_ms=4.0,
            priority=50, anchor=False, jitter_ratio=jitter,
        ),
        TaskSpec(
            task_id=5, name="T5_Telemetry", period_ms=100, wcet_ms=6.5,
            priority=60, anchor=False, jitter_ratio=jitter,
        ),
    ]


def build_random_preset(
    num_tasks: int,
    target_util: float,
    jitter: float,
    seed: int,
    mixed_periods: bool = False,
) -> List[TaskSpec]:
    """Generate N random periodic tasks with controlled total CPU utilization."""
    rng = random.Random(seed)
    period_pool = [10, 20, 25, 40, 50, 100]
    if mixed_periods:
        period_pool += [13, 17, 23, 30, 37]

    periods = sorted(rng.choice(period_pool) for _ in range(num_tasks))

    weights = [rng.uniform(0.5, 2.0) for _ in range(num_tasks)]
    w_sum = sum(weights)
    utils = [target_util * (w / w_sum) for w in weights]

    tasks: List[TaskSpec] = []
    for i, (per, u) in enumerate(zip(periods, utils)):
        wcet = max(0.5, round(per * u, 1))
        wcet = min(wcet, round(per * 0.45, 1))
        tasks.append(
            TaskSpec(
                task_id=i,
                name=f"Task_{i:02d}",
                period_ms=per,
                wcet_ms=wcet,
                priority=(i + 1) * 10,
                anchor=(i == 0),
                jitter_ratio=jitter,
            )
        )
    return tasks


def run_simulation_bundle_json(params_json: str) -> str:
    """Run all 6 modes and return the serialized JSON payload."""
    global LAST_RESULTS, LAST_META

    params = json.loads(params_json) if params_json else {}
    preset = params.get("preset", "control")
    num_tasks = max(2, min(16, int(params.get("num_tasks", 6))))
    utilization = max(0.2, min(0.95, float(params.get("utilization", 0.70))))
    duration_ms = max(200, min(3000, int(params.get("duration", 1000))))
    jitter = max(0.0, min(0.4, float(params.get("jitter", 0.15))))
    seed = int(params.get("seed", 42))
    mixed = bool(params.get("mixed", False))
    enable_spike = bool(params.get("spike", True))
    proportional_step = bool(params.get("proportional_step", True))
    kernel_overhead = bool(params.get("kernel_overhead", True))
    ov_cfg = KernelOverheadConfig(enabled=kernel_overhead)

    if preset == "control":
        tasks = build_control_preset(jitter=jitter, enable_spike=enable_spike)
    else:
        tasks = build_random_preset(
            num_tasks=num_tasks,
            target_util=utilization,
            jitter=jitter,
            seed=seed,
            mixed_periods=mixed,
        )

    modes = [
        "baseline",
        "random",
        "uniform",
        "release_spread",
        "static_opt",
        "online_adaptive",
    ]
    results: List[SimulationResult] = []
    for mode in modes:
        mgr = TaskManager(
            tasks,
            mode=mode,
            check_interval_ms=150,
            max_step_ms=1,
            proportional_step=proportional_step,
            seed=seed,
        )
        engine = SingleCoreRTOSEngine(
            tasks, mgr, duration_ms=duration_ms, seed=seed, overhead=ov_cfg
        )
        results.append(engine.run())

    LAST_RESULTS = results
    LAST_META = {
        "preset": preset,
        "num_tasks": len(tasks),
        "utilization": utilization,
        "duration_ms": duration_ms,
        "jitter": jitter,
        "seed": seed,
        "mixed": mixed,
        "spike": enable_spike,
        "proportional_step": proportional_step,
        "kernel_overhead": kernel_overhead,
    }
    return json.dumps(
        {
            "meta": LAST_META,
            "results": [_serialize_result(r) for r in results],
        }
    )


def get_numbers_csv_text() -> str:
    """Build CSV text for the most recent in-browser simulation run."""
    if not LAST_RESULTS:
        run_simulation_bundle_json("{}")

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(
        ["metric_name", "value", "unit", "mode", "window", "source", "conditions"]
    )
    cond = (
        f"preset={LAST_META.get('preset')};N={LAST_META.get('num_tasks')};"
        f"dur={LAST_META.get('duration_ms')}ms;jitter={LAST_META.get('jitter')};"
        f"seed={LAST_META.get('seed')};mixed={LAST_META.get('mixed')};"
        f"spike={LAST_META.get('spike')};kernel_ov={LAST_META.get('kernel_overhead')}"
    )
    for r in LAST_RESULTS:
        for k, v in r.summary.items():
            writer.writerow(
                [k, v, _UNITS.get(k, ""), r.mode, f"full(0-{r.duration_ms}ms)", "pyodide_demo", cond]
            )
        for k, v in r.steady_summary.items():
            writer.writerow(
                [k, v, _UNITS.get(k, ""), r.mode, f"steady({r.steady_start_ms}-{r.duration_ms}ms)", "pyodide_demo", cond]
            )
    return buf.getvalue()
