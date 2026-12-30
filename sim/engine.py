import math
import random
from dataclasses import dataclass
from typing import Dict, List, Optional

from .models import (
    UNITS_PER_MS,
    US_PER_UNIT,
    JobRecord,
    KernelOverheadConfig,
    OffsetChangeEvent,
    TaskSpec,
    TimelineSlice,
    ms_to_units,
    units_to_ms,
)
from .task_manager import TaskManager


@dataclass
class SimulationResult:
    mode: str
    duration_ms: int
    steady_start_ms: int
    tasks: List[TaskSpec]
    jobs: List[JobRecord]
    slices: List[TimelineSlice]
    concurrency_per_ms: List[int]  # Peak concurrent active tasks in each 1ms bucket
    offset_events: List[OffsetChangeEvent]
    initial_offsets: Dict[int, int]
    final_offsets: Dict[int, int]
    summary: Dict[str, float]
    steady_summary: Dict[str, float]
    per_task_summary: Dict[int, Dict[str, float]]
    per_task_steady_summary: Dict[int, Dict[str, float]]


class SingleCoreRTOSEngine:
    """Single-core fixed-priority preemptive RTOS simulator (10us resolution)."""

    def __init__(
        self,
        tasks: List[TaskSpec],
        manager: TaskManager,
        duration_ms: int = 1000,
        seed: int = 42,
        overhead: Optional[KernelOverheadConfig] = None,
    ):
        self.tasks = list(tasks)
        self.task_map = {t.task_id: t for t in tasks}
        self.manager = manager
        self.duration_ms = duration_ms
        self.duration_u = ms_to_units(duration_ms)
        self.rng = random.Random(seed)
        self.overhead = overhead or KernelOverheadConfig(enabled=False)

    def _sample_exec_u(self, task: TaskSpec, time_u: int) -> int:
        base_ms = task.wcet_ms
        if task.spike_time_ms is not None and task.spike_wcet_ms is not None:
            if time_u >= ms_to_units(task.spike_time_ms):
                base_ms = task.spike_wcet_ms
        elif (
            task.ramp_start_ms is not None
            and task.ramp_end_ms is not None
            and task.ramp_target_wcet_ms is not None
        ):
            t_ms = units_to_ms(time_u)
            if t_ms >= task.ramp_end_ms:
                base_ms = task.ramp_target_wcet_ms
            elif t_ms > task.ramp_start_ms:
                frac = (t_ms - task.ramp_start_ms) / max(1e-6, task.ramp_end_ms - task.ramp_start_ms)
                base_ms = task.wcet_ms + frac * (task.ramp_target_wcet_ms - task.wcet_ms)

        if task.jitter_ratio > 0:
            low = max(0.1, base_ms * (1.0 - task.jitter_ratio))
            high = base_ms * (1.0 + task.jitter_ratio * 0.35)
            sampled = self.rng.triangular(low, high, base_ms * 0.92)
        else:
            sampled = base_ms
        return max(1, ms_to_units(sampled))

    def run(self) -> SimulationResult:
        initial_offsets = dict(self.manager.current_offsets)

        # Next release time for each task (supports S3 delayed activation_time_ms)
        next_release_u: Dict[int, int] = {}
        for t in self.tasks:
            off_ms = self.manager.current_offsets[t.task_id]
            if t.activation_time_ms > 0:
                if self.manager.mode == "static_oracle":
                    next_release_u[t.task_id] = ms_to_units(t.activation_time_ms + off_ms)
                else:
                    # Non-oracle modes start delayed S3 task at activation_time_ms (offset 0)
                    next_release_u[t.task_id] = ms_to_units(t.activation_time_ms)
                    self.manager.current_offsets[t.task_id] = t.activation_time_ms % t.period_ms
                    self.manager.target_offsets[t.task_id] = t.activation_time_ms % t.period_ms
            else:
                next_release_u[t.task_id] = ms_to_units(off_ms)
        job_counter: Dict[int, int] = {t.task_id: 0 for t in self.tasks}

        ready_jobs: List[JobRecord] = []
        completed_jobs: List[JobRecord] = []
        slices: List[TimelineSlice] = []
        concurrency_per_ms = [0] * self.duration_ms

        current_running: Optional[JobRecord] = None
        last_task_id: Optional[int] = None
        slice_start_u = 0
        slice_running_id: Optional[int] = None
        slice_active_ids: List[int] = []

        # Kernel overhead states (in US_PER_UNIT = 5us units)
        ov_enabled = self.overhead.enabled
        isr_base_u = max(0, int(round(self.overhead.isr_base_us / US_PER_UNIT)))
        isr_per_u = max(0, int(round(self.overhead.isr_per_timer_us / US_PER_UNIT)))
        cs_cost_u = max(0, int(round(self.overhead.context_switch_us / US_PER_UNIT)))
        mgr_job_u = ms_to_units(self.overhead.mgr_reopt_exec_ms)

        kernel_busy_u = 0  # Remaining ISR / context-switch ticks blocking tasks
        mgr_bg_u = 0       # Lowest-priority background Task Manager work
        isr_ticks_log: List[int] = []
        cs_ticks_log: List[int] = []
        mgr_ticks_log: List[int] = []

        for t in range(self.duration_u):
            # 1. Release periodic tasks scheduled at tick `t`
            expired_now = 0
            for task in self.tasks:
                tid = task.task_id
                if t == next_release_u[tid]:
                    expired_now += 1
                    idx = job_counter[tid]
                    job_counter[tid] += 1
                    exec_u = self._sample_exec_u(task, t)
                    job = JobRecord(
                        task_id=tid,
                        job_index=idx,
                        release_u=t,
                        deadline_u=t + task.period_u,
                        exec_needed_u=exec_u,
                    )
                    ready_jobs.append(job)

                    # Ask Task Manager for optional gradual phase shift on next period
                    shift_ms = self.manager.get_next_phase_shift_ms(tid, t)
                    next_interval_u = max(ms_to_units(1), task.period_u + ms_to_units(shift_ms))
                    next_release_u[tid] = t + next_interval_u

            # Timer ISR Storm: runs at interrupt level, blocking ALL tasks (including Anchor)
            if ov_enabled and expired_now > 0:
                isr_u = isr_base_u + expired_now * isr_per_u
                kernel_busy_u += isr_u
                isr_ticks_log.append((t, isr_u))

            # 2. If CPU is currently in ISR or Context Switch overhead, tasks wait
            if kernel_busy_u > 0:
                kernel_busy_u -= 1
                active_ids = sorted({j.task_id for j in ready_jobs})
                concurrent = len(ready_jobs)
                for j in ready_jobs:
                    if concurrent > j.max_concurrent:
                        j.max_concurrent = concurrent
                ms_idx = t // UNITS_PER_MS
                if ms_idx < self.duration_ms and concurrent > concurrency_per_ms[ms_idx]:
                    concurrency_per_ms[ms_idx] = concurrent
                # Keep slice recording coherent (no task running during ISR/CS)
                if t > 0 and (None != slice_running_id or active_ids != slice_active_ids):
                    slices.append(
                        TimelineSlice(
                            start_u=slice_start_u,
                            end_u=t,
                            running_task_id=slice_running_id,
                            active_task_ids=list(slice_active_ids),
                        )
                    )
                    slice_start_u = t
                    slice_running_id = None
                    slice_active_ids = list(active_ids)
                continue

            # 3. Fixed-priority preemptive selection (lower priority value = higher priority)
            if ready_jobs:
                ready_jobs.sort(key=lambda j: (self.task_map[j.task_id].priority, j.release_u))
                chosen = ready_jobs[0]

                # Context switch overhead when switching to a different task
                if ov_enabled and cs_cost_u > 0 and last_task_id != chosen.task_id:
                    if current_running is not None and current_running is not chosen and current_running in ready_jobs:
                        current_running.preempted_count += 1
                    last_task_id = chosen.task_id
                    current_running = chosen
                    cs_ticks_log.append((t, cs_cost_u))
                    kernel_busy_u += cs_cost_u - 1  # Consume 1 tick right now
                    active_ids = sorted({j.task_id for j in ready_jobs})
                    concurrent = len(ready_jobs)
                    for j in ready_jobs:
                        if concurrent > j.max_concurrent:
                            j.max_concurrent = concurrent
                    ms_idx = t // UNITS_PER_MS
                    if ms_idx < self.duration_ms and concurrent > concurrency_per_ms[ms_idx]:
                        concurrency_per_ms[ms_idx] = concurrent
                    continue

                if current_running is not None and current_running is not chosen and current_running in ready_jobs:
                    current_running.preempted_count += 1

                current_running = chosen
                last_task_id = chosen.task_id
                if chosen.start_u is None:
                    chosen.start_u = t
                    self.manager.on_job_start(chosen, t)

                active_ids = sorted({j.task_id for j in ready_jobs})
                concurrent = len(ready_jobs)
                for j in ready_jobs:
                    if concurrent > j.max_concurrent:
                        j.max_concurrent = concurrent
                    if concurrent > 1:
                        for other in ready_jobs:
                            if other.task_id != j.task_id:
                                j.overlapped_tasks.add(other.task_id)
            else:
                current_running = None
                last_task_id = None
                active_ids = []
                concurrent = 0
                # Lowest-priority background Task Manager re-optimization runs only during CPU Idle
                if ov_enabled and mgr_bg_u > 0:
                    mgr_bg_u -= 1
                    mgr_ticks_log.append(t)

            # Record peak concurrency in 1ms bucket
            ms_idx = t // UNITS_PER_MS
            if ms_idx < self.duration_ms and concurrent > concurrency_per_ms[ms_idx]:
                concurrency_per_ms[ms_idx] = concurrent

            # Record timeline slice whenever running or active set changes
            run_id = current_running.task_id if current_running is not None else None
            if t > 0 and (run_id != slice_running_id or active_ids != slice_active_ids):
                slices.append(
                    TimelineSlice(
                        start_u=slice_start_u,
                        end_u=t,
                        running_task_id=slice_running_id,
                        active_task_ids=list(slice_active_ids),
                    )
                )
                slice_start_u = t
                slice_running_id = run_id
                slice_active_ids = list(active_ids)
            elif t == 0:
                slice_running_id = run_id
                slice_active_ids = list(active_ids)

            # 4. Execute 1 sub-tick unit on the single CPU
            if current_running is not None:
                current_running.exec_done_u += 1
                if current_running.exec_done_u >= current_running.exec_needed_u:
                    current_running.end_u = t + 1
                    ready_jobs.remove(current_running)
                    completed_jobs.append(current_running)
                    reopt_ran = self.manager.on_job_end(current_running, t + 1)
                    if ov_enabled and reopt_ran:
                        mgr_bg_u += mgr_job_u
                    current_running = None

        # Close final slice
        if slice_start_u < self.duration_u:
            slices.append(
                TimelineSlice(
                    start_u=slice_start_u,
                    end_u=self.duration_u,
                    running_task_id=slice_running_id,
                    active_task_ids=list(slice_active_ids),
                )
            )

        steady_start_ms = self.duration_ms // 2
        steady_start_u = ms_to_units(steady_start_ms)
        summary, per_task_summary = self._compute_summary(
            completed_jobs, slices, concurrency_per_ms, 0, self.duration_u,
            isr_ticks_log, cs_ticks_log, mgr_ticks_log,
        )
        steady_summary, per_task_steady_summary = self._compute_summary(
            completed_jobs, slices, concurrency_per_ms, steady_start_u, self.duration_u,
            isr_ticks_log, cs_ticks_log, mgr_ticks_log,
        )
        # Save internal logs on result for multi-window evaluation (N-03)
        res = SimulationResult(
            mode=self.manager.mode,
            duration_ms=self.duration_ms,
            steady_start_ms=steady_start_ms,
            tasks=self.tasks,
            jobs=completed_jobs,
            slices=slices,
            concurrency_per_ms=concurrency_per_ms,
            offset_events=list(self.manager.offset_events),
            initial_offsets=initial_offsets,
            final_offsets=dict(self.manager.current_offsets),
            summary=summary,
            steady_summary=steady_summary,
            per_task_summary=per_task_summary,
            per_task_steady_summary=per_task_steady_summary,
        )
        self._last_logs = (completed_jobs, slices, concurrency_per_ms, isr_ticks_log, cs_ticks_log, mgr_ticks_log)
        return res

    def summarize_window(self, start_ms: int, end_ms: int) -> Dict[str, float]:
        """Compute summary KPIs for an arbitrary [start_ms, end_ms) window after run()."""
        jobs, slices, conc, isr_log, cs_log, mgr_log = self._last_logs
        s, _ = self._compute_summary(
            jobs, slices, conc, ms_to_units(start_ms), ms_to_units(end_ms),
            isr_log, cs_log, mgr_log,
        )
        return s

    def _compute_summary(
        self,
        jobs: List[JobRecord],
        slices: List[TimelineSlice],
        concurrency_per_ms: List[int],
        win_start_u: int,
        win_end_u: int,
        isr_ticks_log=None,
        cs_ticks_log=None,
        mgr_ticks_log=None,
    ):
        win_jobs = [j for j in jobs if j.release_u >= win_start_u and j.release_u < win_end_u]
        total_jobs = len(win_jobs)
        if total_jobs == 0:
            return {}, {}

        overlapped_jobs = sum(1 for j in win_jobs if j.max_concurrent > 1)
        multi3_jobs = sum(1 for j in win_jobs if j.max_concurrent >= 3)
        missed_jobs = sum(1 for j in win_jobs if j.deadline_missed)
        total_preemptions = sum(j.preempted_count for j in win_jobs)

        max_wcrt_ms = max(units_to_ms(j.response_u) for j in win_jobs)
        avg_delay_ms = sum(units_to_ms(j.release_delay_u) for j in win_jobs) / total_jobs
        max_delay_ms = max(units_to_ms(j.release_delay_u) for j in win_jobs)

        # Per-task jitter metrics (N-07: separated Contention Jitter vs Phase-Shift Displacement)
        per_task: Dict[int, Dict[str, float]] = {}
        all_comb_jitters: List[float] = []
        all_cont_jitters: List[float] = []
        all_phase_disps: List[float] = []
        anchor_cont_jitters: List[float] = []
        max_period_dev_pct = 0.0

        for task in self.tasks:
            tid = task.task_id
            t_jobs = sorted(
                (j for j in win_jobs if j.task_id == tid and j.start_u is not None),
                key=lambda x: x.job_index,
            )
            comb_jitters_ms: List[float] = []
            cont_jitters_ms: List[float] = []
            phase_disps_ms: List[float] = []
            rel_devs_pct: List[float] = []
            for k in range(1, len(t_jobs)):
                prev_j, cur_j = t_jobs[k - 1], t_jobs[k]
                if cur_j.job_index == prev_j.job_index + 1:
                    inter_start_u = cur_j.start_u - prev_j.start_u
                    inter_rel_u = cur_j.release_u - prev_j.release_u

                    # Combined jitter: |(s_k - s_{k-1}) - T_i|
                    j_comb_ms = abs(units_to_ms(inter_start_u - task.period_u))
                    comb_jitters_ms.append(j_comb_ms)

                    # Contention jitter (N-07): |(s_k - s_{k-1}) - (r_k - r_{k-1})|
                    j_cont_ms = abs(units_to_ms(inter_start_u - inter_rel_u))
                    cont_jitters_ms.append(j_cont_ms)

                    # Phase-shift displacement (N-07): |(r_k - r_{k-1}) - T_i|
                    disp_ms = abs(units_to_ms(inter_rel_u - task.period_u))
                    phase_disps_ms.append(disp_ms)

                    dev_pct = abs(inter_rel_u - task.period_u) / task.period_u * 100.0
                    rel_devs_pct.append(dev_pct)
                    if dev_pct > max_period_dev_pct:
                        max_period_dev_pct = dev_pct

            all_comb_jitters.extend(comb_jitters_ms)
            all_cont_jitters.extend(cont_jitters_ms)
            all_phase_disps.extend(phase_disps_ms)
            if task.anchor:
                anchor_cont_jitters.extend(cont_jitters_ms)

            def _stats(vals: List[float]):
                if not vals:
                    return 0.0, 0.0, 0.0
                m = sum(vals) / len(vals)
                s = math.sqrt(sum((x - m) ** 2 for x in vals) / len(vals))
                return m, s, max(vals)

            j_mean, j_std, j_max = _stats(comb_jitters_ms)
            cj_mean, cj_std, cj_max = _stats(cont_jitters_ms)
            pdisp_max = max(phase_disps_ms, default=0.0)

            t_wcrt = max((units_to_ms(j.response_u) for j in t_jobs), default=0.0)
            t_delay_max = max((units_to_ms(j.release_delay_u) for j in t_jobs), default=0.0)
            t_ovlp = sum(1 for j in t_jobs if j.max_concurrent > 1)
            per_task[tid] = {
                "jobs": len(t_jobs),
                "wcrt_max_ms": round(t_wcrt, 2),
                "start_delay_max_ms": round(t_delay_max, 2),
                "jitter_mean_ms": round(j_mean, 2),
                "jitter_std_ms": round(j_std, 2),
                "jitter_max_ms": round(j_max, 2),
                "contention_jitter_mean_ms": round(cj_mean, 2),
                "contention_jitter_std_ms": round(cj_std, 2),
                "contention_jitter_max_ms": round(cj_max, 2),
                "phase_shift_disp_max_ms": round(pdisp_max, 2),
                "period_dev_max_pct": round(max(rel_devs_pct, default=0.0), 1),
                "overlapped_jobs": t_ovlp,
            }

        avg_jitter_ms = sum(all_comb_jitters) / len(all_comb_jitters) if all_comb_jitters else 0.0
        max_jitter_ms = max(all_comb_jitters) if all_comb_jitters else 0.0
        cont_jitter_avg_ms = sum(all_cont_jitters) / len(all_cont_jitters) if all_cont_jitters else 0.0
        cont_jitter_max_ms = max(all_cont_jitters) if all_cont_jitters else 0.0
        phase_shift_disp_max_ms = max(all_phase_disps) if all_phase_disps else 0.0
        anchor_max_jitter_ms = max(anchor_cont_jitters) if anchor_cont_jitters else 0.0

        lowest_prio_task = max(self.tasks, key=lambda x: (x.priority, x.task_id))
        lowest_prio_wcrt_ms = per_task.get(lowest_prio_task.task_id, {}).get("wcrt_max_ms", 0.0)

        # Convergence timing (based on offset shift events)
        spike_times = [t.spike_time_ms for t in self.tasks if t.spike_time_ms is not None]
        first_spike_u = ms_to_units(min(spike_times)) if spike_times else None
        all_events = self.manager.offset_events
        if all_events:
            if first_spike_u is not None:
                pre_spike = [e.time_u for e in all_events if e.time_u < first_spike_u]
                post_spike = [e.time_u for e in all_events if e.time_u >= first_spike_u]
                init_conv_ms = units_to_ms(max(pre_spike)) if pre_spike else 0.0
                spike_reconv_ms = (
                    units_to_ms(max(post_spike) - first_spike_u) if post_spike else 0.0
                )
            else:
                init_conv_ms = units_to_ms(max(e.time_u for e in all_events))
                spike_reconv_ms = 0.0
        else:
            init_conv_ms = 0.0
            spike_reconv_ms = 0.0

        # Clip slices to [win_start_u, win_end_u)
        overlap_u = 0
        multi3_u = 0
        busy_u = 0
        for s in slices:
            cs = max(s.start_u, win_start_u)
            ce = min(s.end_u, win_end_u)
            if ce <= cs:
                continue
            dur = ce - cs
            if s.running_task_id is not None:
                busy_u += dur
            if len(s.active_task_ids) >= 2:
                overlap_u += dur
            if len(s.active_task_ids) >= 3:
                multi3_u += dur

        win_dur_u = max(1, win_end_u - win_start_u)
        ms_s = win_start_u // UNITS_PER_MS
        ms_e = win_end_u // UNITS_PER_MS
        win_conc = concurrency_per_ms[ms_s:ms_e]
        peak_concurrent = max(win_conc) if win_conc else 0

        win_shifts = sum(
            1 for e in self.manager.offset_events if win_start_u <= e.time_u < win_end_u
        )
        isr_u_sum = sum(u for ts, u in (isr_ticks_log or []) if win_start_u <= ts < win_end_u)
        cs_u_sum = sum(u for ts, u in (cs_ticks_log or []) if win_start_u <= ts < win_end_u)
        mgr_u_sum = sum(1 for ts in (mgr_ticks_log or []) if win_start_u <= ts < win_end_u)

        summary = {
            "total_jobs": total_jobs,
            "cpu_utilization_pct": round(100.0 * busy_u / win_dur_u, 1),
            "overlap_time_ms": round(units_to_ms(overlap_u), 1),
            "multi3_time_ms": round(units_to_ms(multi3_u), 1),
            "overlapped_job_pct": round(100.0 * overlapped_jobs / total_jobs, 1),
            "multi3_jobs": multi3_jobs,
            "peak_concurrent": peak_concurrent,
            "total_preemptions": total_preemptions,
            "max_wcrt_ms": round(max_wcrt_ms, 2),
            "lowest_prio_wcrt_ms": round(lowest_prio_wcrt_ms, 2),
            "avg_release_delay_ms": round(avg_delay_ms, 2),
            "max_release_delay_ms": round(max_delay_ms, 2),
            "avg_release_jitter_ms": round(avg_jitter_ms, 2),
            "max_release_jitter_ms": round(max_jitter_ms, 2),
            "contention_jitter_avg_ms": round(cont_jitter_avg_ms, 2),
            "contention_jitter_max_ms": round(cont_jitter_max_ms, 2),
            "phase_shift_disp_max_ms": round(phase_shift_disp_max_ms, 2),
            "anchor_max_jitter_ms": round(anchor_max_jitter_ms, 2),
            "max_period_dev_pct": round(max_period_dev_pct, 1),
            "init_convergence_ms": round(init_conv_ms, 1),
            "spike_reconvergence_ms": round(spike_reconv_ms, 1),
            "kernel_overhead_ms": round(units_to_ms(isr_u_sum + cs_u_sum), 2),
            "mgr_bg_cpu_ms": round(units_to_ms(mgr_u_sum), 2),
            "deadline_misses": missed_jobs,
            "offset_adjustments": win_shifts,
        }
        return summary, per_task
