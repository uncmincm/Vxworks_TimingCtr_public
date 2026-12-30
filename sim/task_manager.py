import math
import random
from collections import deque
from typing import Dict, List, Optional, Tuple

from .models import (
    UNITS_PER_MS,
    JobRecord,
    OffsetChangeEvent,
    TaskSpec,
    ms_to_units,
    units_to_ms,
)


def _lcm(a: int, b: int) -> int:
    return abs(a * b) // math.gcd(a, b)


class TaskManager:
    """Centralized VxWorks-style Task Manager.

    - Collects start/end timing & contention reports from all periodic tasks.
    - Builds a tick-level Schedule Map over [0, W) using period + execution time.
    - Optimizes task offsets statically (boot) and/or dynamically (gradual phase shift).
    """

    def __init__(
        self,
        tasks: List[TaskSpec],
        mode: str = "static_opt",  # "baseline" | "random" | "uniform" | "release_spread" | "static_opt" | "online_adaptive"
        check_interval_ms: int = 150,
        max_step_ms: int = 1,
        proportional_step: bool = True,
        hysteresis_ratio: float = 0.15,
        max_window_ms: int = 300,
        seed: int = 42,
        trial_trig_ratio: float = 0.20,
        trial_k_trig: int = 5,
        trial_delta_min_ms: float = 0.5,
        trial_r_min: float = 0.05,
        trial_wcrt_guard_ms: float = 0.5,
        trial_cooldown_ms: int = 1000,
        trial_abort_ratio: float = 0.90,
    ):
        self.tasks: Dict[int, TaskSpec] = {}
        self.task_list: List[TaskSpec] = []
        # For static_oracle, all tasks (including delayed S3 tasks) are known at boot.
        # For all other modes, only tasks active at t=0 are known at boot (strict causality).
        for t in tasks:
            if mode == "static_oracle" or t.activation_time_ms == 0:
                self.tasks[t.task_id] = t
                self.task_list.append(t)
        self.all_tasks: Dict[int, TaskSpec] = {t.task_id: t for t in tasks}
        self.mode = mode
        self.check_interval_u = ms_to_units(check_interval_ms)
        self.max_step_ms = max_step_ms
        self.proportional_step = proportional_step
        self.hysteresis_ratio = hysteresis_ratio
        self.max_window_ms = max_window_ms
        self.seed = seed

        # Current & target offsets in integer ms (SysTick resolution)
        self.current_offsets: Dict[int, int] = {
            t.task_id: (t.initial_offset_ms % t.period_ms) for t in tasks
        }
        self.target_offsets: Dict[int, int] = dict(self.current_offsets)

        # Runtime profiling buffers (recent execution times per task)
        self.recent_exec_u: Dict[int, deque] = {
            t.task_id: deque(maxlen=12) for t in tasks
        }
        self.recent_overlaps: int = 0
        self.last_check_u: int = 0
        self.offset_events: List[OffsetChangeEvent] = []
        self.reopt_count: int = 0

        # `online_trial` (try-and-rollback) parameters & state machine
        self.trial_trig_ratio = trial_trig_ratio
        self.trial_k_trig = trial_k_trig
        self.trial_delta_min_u = ms_to_units(trial_delta_min_ms)
        self.trial_r_min = trial_r_min
        self.trial_wcrt_guard_u = ms_to_units(trial_wcrt_guard_ms)
        self.trial_cooldown_u = ms_to_units(trial_cooldown_ms)
        self.trial_abort_ratio = trial_abort_ratio
        self.trial_state: str = "STABLE"
        self.trial_state_start_u: int = 0
        self.trial_saved_offsets: Dict[int, int] = {}
        self.trial_ref_exec_u: Dict[int, int] = {t.task_id: t.wcet_u for t in tasks}
        self.trial_base_lp_resps_u: List[int] = []
        self.trial_base_max_wcrt_u: int = 0
        self.trial_base_misses: int = 0
        self.trial_cand_lp_resps_u: List[int] = []
        self.trial_cand_max_wcrt_u: int = 0
        self.trial_cand_misses: int = 0
        self.trial_entries: int = 0
        self.trial_commits: int = 0
        self.trial_rollbacks: int = 0
        self.trial_aborts: int = 0

        # Initial offset setup depending on mode
        if self.mode == "baseline":
            for t in tasks:
                self.current_offsets[t.task_id] = 0
                self.target_offsets[t.task_id] = 0
        elif self.mode == "random":
            rng = random.Random(self.seed + 1009)
            for t in tasks:
                off = 0 if t.anchor else rng.randint(0, t.period_ms - 1)
                self.current_offsets[t.task_id] = off
                self.target_offsets[t.task_id] = off
        elif self.mode == "uniform":
            n = max(1, len(tasks))
            for idx, t in enumerate(tasks):
                off = 0 if t.anchor else int(round((idx * t.period_ms) / n)) % t.period_ms
                self.current_offsets[t.task_id] = off
                self.target_offsets[t.task_id] = off
        elif self.mode == "release_spread":
            # Period-only dissimilar release spreading (ignores execution duration C_i)
            opt = self.compute_release_spread_offsets()
            self.current_offsets.update(opt)
            self.target_offsets.update(opt)
        elif self.mode == "doa":
            opt = self.compute_doa_offsets(weighted=False)
            self.current_offsets.update(opt)
            self.target_offsets.update(opt)
        elif self.mode == "doa_u":
            opt = self.compute_doa_offsets(weighted=True)
            self.current_offsets.update(opt)
            self.target_offsets.update(opt)
        elif self.mode == "ll_count":
            opt = self.compute_least_loaded_offsets(weight="count", granularity_ms=1)
            self.current_offsets.update(opt)
            self.target_offsets.update(opt)
        elif self.mode == "ll_wcet":
            opt = self.compute_least_loaded_offsets(weight="wcet", granularity_ms=1)
            self.current_offsets.update(opt)
            self.target_offsets.update(opt)
        elif self.mode == "static_opt":
            opt = self.compute_schedule_map_offsets(
                use_observed=False, cd_passes=2, use_priority_weight=True
            )
            self.current_offsets.update(opt)
            self.target_offsets.update(opt)
        elif self.mode == "static_oracle":
            # Oracle upper-bound reference for post-change window [2000, 3000):
            # knows all tasks (including S3) and post-change WCETs at boot.
            opt = self.compute_schedule_map_offsets(
                use_observed=False, cd_passes=2, use_priority_weight=True, use_oracle_wcet=True
            )
            self.current_offsets.update(opt)
            self.target_offsets.update(opt)
        elif self.mode.startswith("static_cd"):
            # Ablation modes: static_cd<K>_w<0|1> (e.g., static_cd0_w0, static_cd2_w1)
            parts = self.mode.split("_")
            cd_k = int(parts[1].replace("cd", ""))
            use_w = parts[2] == "w1"
            opt = self.compute_schedule_map_offsets(
                use_observed=False, cd_passes=cd_k, use_priority_weight=use_w
            )
            self.current_offsets.update(opt)
            self.target_offsets.update(opt)
        elif self.mode == "online_adaptive":
            # Cold-start online adaptive: starts from initial_offset (0) and adapts at runtime
            for t in tasks:
                self.current_offsets[t.task_id] = t.initial_offset_ms % t.period_ms
                self.target_offsets[t.task_id] = self.current_offsets[t.task_id]
        elif self.mode in (
            "online_from_static",
            "online_jump",
            "online_trial_gradual",
            "online_trial_jump",
        ):
            # Warm-start online adaptive / immediate jump / try-and-rollback
            opt = self.compute_schedule_map_offsets(
                use_observed=False, cd_passes=2, use_priority_weight=True
            )
            self.current_offsets.update(opt)
            self.target_offsets.update(opt)

    def get_estimated_exec_u(
        self, task_id: int, use_observed: bool = True, use_oracle_wcet: bool = False
    ) -> int:
        """Return profiled execution time (observed max in window) or nominal WCET.

        Strictly causal: only uses jobs that have already completed at or before `now`.
        `use_oracle_wcet=True` is ONLY used by `static_oracle`.
        """
        if use_oracle_wcet:
            t = self.tasks[task_id]
            if t.post_wcet_ms is not None:
                return max(1, ms_to_units(t.post_wcet_ms))
            if t.spike_wcet_ms is not None:
                return max(1, ms_to_units(t.spike_wcet_ms))
            if t.ramp_target_wcet_ms is not None:
                return max(1, ms_to_units(t.ramp_target_wcet_ms))
            return t.wcet_u
        if use_observed and len(self.recent_exec_u[task_id]) >= 1:
            return max(self.recent_exec_u[task_id])
        return self.tasks[task_id].wcet_u

    def _compute_window_ms(self) -> int:
        h = 1
        for t in self.task_list:
            h = _lcm(h, t.period_ms)
            if h > self.max_window_ms:
                return max(self.max_window_ms, max(x.period_ms for x in self.task_list) * 2)
        return max(h, max(x.period_ms for x in self.task_list))

    def _evaluate_schedule_cost(
        self,
        offsets_ms: Dict[int, int],
        exec_u_map: Dict[int, int],
        window_u: int,
    ) -> float:
        """Evaluate total overlap + contention cost on a 0.1ms-step Schedule Map."""
        scale = max(1, UNITS_PER_MS // 10)
        map_w = max(1, window_u // scale)
        slot_load = [0] * map_w
        for t in self.task_list:
            off_m = (offsets_ms[t.task_id] % t.period_ms) * 10
            per_m = t.period_ms * 10
            c_m = max(1, (exec_u_map[t.task_id] + scale - 1) // scale)
            rel = off_m
            while rel < map_w:
                for d in range(c_m):
                    slot_load[(rel + d) % map_w] += 1
                rel += per_m

        cost = 0.0
        for load in slot_load:
            if load > 1:
                cost += (load - 1) ** 2
        return cost

    def compute_doa_offsets(self, weighted: bool = False) -> Dict[int, int]:
        """Dissimilar Offset Assignment (`doa`) and utilization-weighted variant (`doa_u`).

        Spec: docs/n02_spec.md §2 (Grenier, Goossens, Navet, RTNS 2006 §2.3 & §4).
        Deviations/interpretations vs original paper (documented per spec §1 & §2.2):
        - Candidate offsets are integer ms (SysTick g=1ms) in [0, T_i).
        - Anchor tasks are pre-assigned to offset 0 before pair processing.
        - Ties in pair sort key break by (i, j) task index order; first task in pair is smaller index.
        - Unassigned pair picks first task via Random(seed + 2027).
        """
        rng = random.Random(self.seed + 2027)
        assigned: Dict[int, int] = {}
        for t in self.task_list:
            if t.anchor:
                assigned[t.task_id] = 0

        n = len(self.task_list)
        pairs: List[Tuple[float, int, int]] = []
        for i in range(n):
            ti = self.task_list[i]
            for j in range(i + 1, n):
                tj = self.task_list[j]
                g = math.gcd(ti.period_ms, tj.period_ms)
                if weighted:
                    score = ((ti.wcet_ms / ti.period_ms) + (tj.wcet_ms / tj.period_ms)) * g
                else:
                    score = float(g)
                pairs.append((-score, i, j))
        pairs.sort()

        for _, i, j in pairs:
            ti = self.task_list[i]
            tj = self.task_list[j]
            id_i, id_j = ti.task_id, tj.task_id
            in_i = id_i in assigned
            in_j = id_j in assigned
            if in_i and in_j:
                continue
            half_g = math.gcd(ti.period_ms, tj.period_ms) // 2
            if in_i and not in_j:
                assigned[id_j] = (assigned[id_i] + half_g) % tj.period_ms
            elif in_j and not in_i:
                assigned[id_i] = (assigned[id_j] + half_g) % ti.period_ms
            else:
                assigned[id_i] = rng.randrange(0, ti.period_ms)
                assigned[id_j] = (assigned[id_i] + half_g) % tj.period_ms

        for t in self.task_list:
            if t.task_id not in assigned:
                assigned[t.task_id] = 0
        return assigned

    def compute_least_loaded_offsets(
        self, weight: str = "count", granularity_ms: int = 1
    ) -> Dict[int, int]:
        """Least Loaded offset assignment: `ll_count` (CAN, ERTS 2008 §2.4) & `ll_wcet` (ECU, TIE 2012 §III-B1).

        Spec: docs/n02_spec.md §3.
        Deviations/interpretations vs original papers (documented per spec §1 & §3.2):
        - Window W uses `_compute_window_ms()` (identical to hyperperiod for harmonic sets).
        - Anchor tasks are stamped at slot 0 before non-anchor tasks.
        - `ll_wcet` adds full C_k to the single release slot (not spread across multiple slots).
        - Circular contiguous runs of minimum-load slots within [0, T_k/g); ties break by smallest
          run start index; midpoint is `run[(len(run) - 1) // 2]`.
        """
        window_ms = self._compute_window_ms()
        n_slots = max(1, window_ms // granularity_ms)
        load = [0.0] * n_slots
        chosen: Dict[int, int] = {}

        def _stamp(slot_idx: int, t_slots: int, w: float) -> None:
            pos = slot_idx
            while pos < n_slots:
                load[pos] += w
                pos += t_slots

        # 1. Stamp Anchor tasks at offset 0 first
        indexed = list(enumerate(self.task_list))
        for _, t in indexed:
            if t.anchor:
                chosen[t.task_id] = 0
                t_slots = max(1, t.period_ms // granularity_ms)
                w = 1.0 if weight == "count" else float(t.wcet_ms)
                _stamp(0, t_slots, w)

        # 2. Sort non-anchor tasks per spec §3.1
        non_anchors = [(idx, t) for idx, t in indexed if not t.anchor]
        if weight == "wcet":
            non_anchors.sort(key=lambda x: (x[1].period_ms, -x[1].wcet_ms, x[0]))
        else:
            non_anchors.sort(key=lambda x: (x[1].period_ms, x[0]))

        eps = 1e-9
        for _, t in non_anchors:
            t_slots = max(1, t.period_ms // granularity_ms)
            cand_loads = load[:t_slots]
            min_l = min(cand_loads)
            is_min = [abs(v - min_l) <= eps for v in cand_loads]

            if all(is_min):
                best_run = list(range(t_slots))
            else:
                runs: List[Tuple[int, List[int]]] = []
                for s in range(t_slots):
                    if is_min[s] and not is_min[(s - 1) % t_slots]:
                        run: List[int] = []
                        cur = s
                        while is_min[cur]:
                            run.append(cur)
                            cur = (cur + 1) % t_slots
                            if cur == s:
                                break
                        runs.append((s, run))
                # Longest run; tie-break by smallest start index `s`
                runs.sort(key=lambda item: (-len(item[1]), item[0]))
                best_run = runs[0][1]

            chosen_slot = best_run[(len(best_run) - 1) // 2]
            chosen[t.task_id] = chosen_slot * granularity_ms
            w = 1.0 if weight == "count" else float(t.wcet_ms)
            _stamp(chosen_slot, t_slots, w)

        return chosen

    def compute_release_spread_offsets(self) -> Dict[int, int]:
        """Period-only release-time spreading (ignores execution time C_i).

        Places tasks in shortest-period order and picks integer-tick offsets that
        avoid simultaneous release ticks and maximize symmetric distance to neighboring
        release instants (approximating classical period-only dissimilar offset assignment).
        """
        window_ms = self._compute_window_ms()
        release_cnt = [0] * window_ms
        chosen: Dict[int, int] = {}

        anchors = [t for t in self.task_list if t.anchor]
        non_anchors = [t for t in self.task_list if not t.anchor]
        if not anchors and non_anchors:
            non_anchors.sort(key=lambda t: (t.period_ms, t.priority))
            anchors.append(non_anchors.pop(0))

        for t in anchors:
            off = self.current_offsets[t.task_id] % t.period_ms
            chosen[t.task_id] = off
            for r in range(off, window_ms, t.period_ms):
                release_cnt[r] += 1

        non_anchors.sort(key=lambda t: (t.period_ms, t.priority))
        for t in non_anchors:
            best_off = 0
            best_cost = float("inf")
            for cand in range(t.period_ms):
                col_cost = 0.0
                dist_cost = 0.0
                occ = 0
                for r in range(cand, window_ms, t.period_ms):
                    occ += 1
                    if release_cnt[r] > 0:
                        col_cost += (release_cnt[r] ** 2) * 1000.0
                    # Symmetric nearest release distance (ignores C_i)
                    nearest = t.period_ms
                    for d in range(1, min(t.period_ms, 25) + 1):
                        if release_cnt[(r - d) % window_ms] > 0 or release_cnt[(r + d) % window_ms] > 0:
                            nearest = d
                            break
                    dist_cost += 1.0 / (nearest + 0.5)
                total = col_cost + dist_cost / max(1, occ)
                if total < best_cost:
                    best_cost = total
                    best_off = cand
            chosen[t.task_id] = best_off
            for r in range(best_off, window_ms, t.period_ms):
                release_cnt[r] += 1

        return chosen

    def compute_schedule_map_offsets(
        self,
        use_observed: bool = True,
        cd_passes: int = 2,
        use_priority_weight: bool = True,
        use_oracle_wcet: bool = False,
    ) -> Dict[int, int]:
        """Schedule Map v2: optional priority-weighted overlap + K-pass Coordinate Descent.

        - cd_passes=0, use_priority_weight=False reproduces v1 (1-pass greedy only).
        - cd_passes=2, use_priority_weight=True reproduces v2 (`static_opt`).
        """
        window_ms = self._compute_window_ms()
        scale = max(1, UNITS_PER_MS // 10)  # 0.1ms map slots
        map_w = max(1, window_ms * 10)
        slot_load = [0] * map_w
        slot_pw = [0.0] * map_w  # Priority-weighted occupancy

        exec_m_map = {
            t.task_id: max(
                1,
                (
                    self.get_estimated_exec_u(
                        t.task_id, use_observed=use_observed, use_oracle_wcet=use_oracle_wcet
                    )
                    + scale
                    - 1
                )
                // scale,
            )
            for t in self.task_list
        }

        max_p = max((t.priority for t in self.task_list), default=100)
        min_p = min((t.priority for t in self.task_list), default=10)
        p_span = max(1, max_p - min_p)
        prio_w = {
            t.task_id: (1.0 + 1.5 * ((max_p - t.priority) / p_span)) if use_priority_weight else 0.0
            for t in self.task_list
        }

        chosen: Dict[int, int] = {}

        anchors = [t for t in self.task_list if t.anchor]
        non_anchors = [t for t in self.task_list if not t.anchor]
        if not anchors and non_anchors:
            non_anchors.sort(key=lambda t: (t.priority, t.period_ms))
            anchors.append(non_anchors.pop(0))

        for t in anchors:
            off_ms = self.current_offsets[t.task_id] % t.period_ms
            chosen[t.task_id] = off_ms
            self._stamp_task_weighted(
                slot_load, slot_pw, map_w, off_ms * 10, t.period_ms * 10,
                exec_m_map[t.task_id], prio_w[t.task_id], +1,
            )

        # Initial greedy pass (high priority, short period, long exec first)
        non_anchors.sort(key=lambda t: (t.priority, t.period_ms, -exec_m_map[t.task_id]))
        for t in non_anchors:
            best_off = self._find_best_offset_for_task(
                t, slot_load, slot_pw, map_w, exec_m_map[t.task_id], prio_w[t.task_id],
                use_priority_weight=use_priority_weight,
            )
            chosen[t.task_id] = best_off
            self._stamp_task_weighted(
                slot_load, slot_pw, map_w, best_off * 10, t.period_ms * 10,
                exec_m_map[t.task_id], prio_w[t.task_id], +1,
            )

        # Coordinate Descent refinement passes (0 = v1 greedy only; 2 = v2 default)
        if cd_passes > 0:
            refine_order = sorted(
                non_anchors, key=lambda t: (-exec_m_map[t.task_id], -t.priority)
            )
            for _ in range(cd_passes):
                changed = False
                for t in refine_order:
                    old_off = chosen[t.task_id]
                    per_m = t.period_ms * 10
                    c_m = exec_m_map[t.task_id]
                    pw = prio_w[t.task_id]

                    self._stamp_task_weighted(
                        slot_load, slot_pw, map_w, old_off * 10, per_m, c_m, pw, -1
                    )
                    new_off = self._find_best_offset_for_task(
                        t, slot_load, slot_pw, map_w, c_m, pw,
                        use_priority_weight=use_priority_weight,
                    )
                    chosen[t.task_id] = new_off
                    self._stamp_task_weighted(
                        slot_load, slot_pw, map_w, new_off * 10, per_m, c_m, pw, +1
                    )
                    if new_off != old_off:
                        changed = True
                if not changed:
                    break

        return chosen

    @staticmethod
    def _find_best_offset_for_task(
        t: TaskSpec,
        slot_load: List[int],
        slot_pw: List[float],
        map_w: int,
        c_m: int,
        pw: float,
        use_priority_weight: bool = True,
    ) -> int:
        per_m = t.period_ms * 10
        best_off = 0
        best_cost = float("inf")

        for cand_ms in range(t.period_ms):
            off_m = cand_ms * 10
            overlap_cost = 0.0
            margin_cost = 0.0
            occ = 0

            rel = off_m
            while rel < map_w:
                occ += 1
                for d in range(c_m):
                    idx = (rel + d) % map_w
                    ld = slot_load[idx]
                    if ld > 0:
                        if use_priority_weight:
                            overlap_cost += (ld * ld) * (1000.0 + 350.0 * slot_pw[idx])
                        else:
                            overlap_cost += (ld * ld) * 1000.0

                bwd_gap = 0
                scan_limit = min(per_m, 50)
                for d in range(1, scan_limit + 1):
                    if slot_load[(rel - d) % map_w] > 0:
                        break
                    bwd_gap += 1

                end_idx = (rel + c_m) % map_w
                fwd_gap = 0
                for d in range(0, scan_limit):
                    if slot_load[(end_idx + d) % map_w] > 0:
                        break
                    fwd_gap += 1

                min_gap = min(bwd_gap, fwd_gap)
                margin_cost += (
                    2.0 / (min_gap + 1.0)
                    + 0.5 / (bwd_gap + 1.0)
                    + 0.5 / (fwd_gap + 1.0)
                )
                rel += per_m

            total_cost = overlap_cost + (margin_cost / max(1, occ))
            if total_cost < best_cost:
                best_cost = total_cost
                best_off = cand_ms

        return best_off

    @staticmethod
    def _stamp_task_weighted(
        slot_load: List[int],
        slot_pw: List[float],
        map_w: int,
        off_m: int,
        per_m: int,
        c_m: int,
        pw: float,
        sign: int,
    ) -> None:
        rel = off_m
        while rel < map_w:
            for d in range(c_m):
                idx = (rel + d) % map_w
                slot_load[idx] += sign
                slot_pw[idx] += sign * pw
            rel += per_m

    # --- Runtime callbacks from the RTOS Engine ---

    def on_job_start(self, job: JobRecord, time_u: int) -> None:
        """Called when a task actually begins executing on the CPU."""
        pass

    def on_job_end(self, job: JobRecord, time_u: int) -> bool:
        """Called when a task finishes execution; returns True if re-optimization ran."""
        # Dynamic task discovery for S3 (only after newly activated task actually runs)
        discovered_new = False
        if job.task_id not in self.tasks and job.task_id in self.all_tasks:
            t_new = self.all_tasks[job.task_id]
            self.tasks[job.task_id] = t_new
            self.task_list.append(t_new)
            self.recent_overlaps += 1  # Trigger evaluation on next check
            discovered_new = True

        self.recent_exec_u[job.task_id].append(job.exec_needed_u)
        if job.max_concurrent > 1 or job.preempted_count > 0:
            self.recent_overlaps += 1

        if self.mode in ("online_trial_gradual", "online_trial_jump"):
            return self._step_online_trial(job, time_u, discovered_new)

        if self.mode in ("online_adaptive", "online_from_static", "online_jump"):
            if self.mode == "online_jump" and discovered_new:
                self.last_check_u = time_u
                return self._maybe_reoptimize(time_u)
            if time_u - self.last_check_u >= self.check_interval_u:
                self.last_check_u = time_u
                return self._maybe_reoptimize(time_u)
        return False

    def _trial_obs_window_u(self) -> int:
        h = 1
        for t in self.task_list:
            h = (h * t.period_ms) // math.gcd(h, t.period_ms)
            if h > 300:
                h = 300
                break
        return ms_to_units(max(2 * h, 400))

    @staticmethod
    def _p95_u(vals: List[int]) -> int:
        if not vals:
            return 0
        s = sorted(vals)
        idx = min(len(s) - 1, math.ceil(0.95 * len(s)) - 1)
        return s[idx]

    def _snapshot_ref_exec(self) -> None:
        for t in self.task_list:
            buf = self.recent_exec_u.get(t.task_id)
            if buf and len(buf) >= 3:
                s = sorted(buf)
                self.trial_ref_exec_u[t.task_id] = s[len(s) // 2]
            else:
                self.trial_ref_exec_u[t.task_id] = t.wcet_u

    def _all_migrated(self) -> bool:
        return all(
            self.current_offsets[t.task_id] == self.target_offsets[t.task_id]
            for t in self.task_list
            if not t.anchor
        )

    def _step_online_trial(self, job: JobRecord, time_u: int, discovered_new: bool) -> bool:
        """Try-and-rollback state machine (Exp-19)."""
        obs_u = self._trial_obs_window_u()
        lp_tid = max(self.task_list, key=lambda t: (t.priority, t.task_id)).task_id

        if self.trial_state == "STABLE":
            triggered = discovered_new
            if not triggered:
                buf = self.recent_exec_u.get(job.task_id)
                if buf and len(buf) >= self.trial_k_trig:
                    recent_k = list(buf)[-self.trial_k_trig :]
                    med_u = sorted(recent_k)[len(recent_k) // 2]
                    ref_u = self.trial_ref_exec_u.get(job.task_id, self.tasks[job.task_id].wcet_u)
                    if ref_u > 0 and abs(med_u - ref_u) >= ref_u * self.trial_trig_ratio:
                        triggered = True
            if triggered:
                self.trial_saved_offsets = dict(self.current_offsets)
                self.trial_base_lp_resps_u = []
                self.trial_base_max_wcrt_u = 0
                self.trial_base_misses = 0
                self.trial_state = "MEASURE_BASE"
                self.trial_state_start_u = time_u
                self.trial_entries += 1
            return False

        if self.trial_state == "MEASURE_BASE":
            if job.release_u >= self.trial_state_start_u:
                if job.response_u > self.trial_base_max_wcrt_u:
                    self.trial_base_max_wcrt_u = job.response_u
                if job.deadline_missed:
                    self.trial_base_misses += 1
                if job.task_id == lp_tid:
                    self.trial_base_lp_resps_u.append(job.response_u)

            if time_u - self.trial_state_start_u >= obs_u:
                cand = self.compute_schedule_map_offsets(use_observed=True)
                self.reopt_count += 1
                changed = any(
                    cand.get(t.task_id, 0) != self.current_offsets[t.task_id]
                    for t in self.task_list
                    if not t.anchor
                )
                if not changed:
                    self._snapshot_ref_exec()
                    self.trial_state = "COOLDOWN"
                    self.trial_state_start_u = time_u
                    return True
                self.target_offsets.update(cand)
                self.trial_state = "TRIAL_MIGRATE"
                self.trial_state_start_u = time_u
                return True
            return False

        if self.trial_state in ("TRIAL_MIGRATE", "MEASURE_TRIAL"):
            # Abort Guard: response_u > 0.9 * D_i or any deadline miss -> immediate ROLLBACK
            t_job = self.tasks.get(job.task_id)
            if t_job is not None and (
                job.deadline_missed or job.response_u > int(t_job.period_u * self.trial_abort_ratio)
            ):
                self.trial_aborts += 1
                self.target_offsets.update(self.trial_saved_offsets)
                self.trial_state = "ROLLBACK"
                self.trial_state_start_u = time_u
                return False

            if self.trial_state == "TRIAL_MIGRATE":
                if self._all_migrated():
                    self.trial_cand_lp_resps_u = []
                    self.trial_cand_max_wcrt_u = 0
                    self.trial_cand_misses = 0
                    self.trial_state = "MEASURE_TRIAL"
                    self.trial_state_start_u = time_u
                return False

            # MEASURE_TRIAL
            if job.release_u >= self.trial_state_start_u:
                if job.response_u > self.trial_cand_max_wcrt_u:
                    self.trial_cand_max_wcrt_u = job.response_u
                if job.deadline_missed:
                    self.trial_cand_misses += 1
                if job.task_id == lp_tid:
                    self.trial_cand_lp_resps_u.append(job.response_u)

            if time_u - self.trial_state_start_u >= obs_u:
                base_p95 = self._p95_u(self.trial_base_lp_resps_u)
                cand_p95 = self._p95_u(self.trial_cand_lp_resps_u)
                accept = (
                    self.trial_cand_misses <= self.trial_base_misses
                    and base_p95 > 0
                    and cand_p95 > 0
                    and (
                        (
                            cand_p95 <= base_p95 - self.trial_delta_min_u
                            and cand_p95 <= int(base_p95 * (1.0 - self.trial_r_min))
                            and self.trial_cand_max_wcrt_u
                            <= self.trial_base_max_wcrt_u + self.trial_wcrt_guard_u
                        )
                        or (
                            self.trial_cand_max_wcrt_u
                            <= self.trial_base_max_wcrt_u - self.trial_delta_min_u
                            and self.trial_cand_max_wcrt_u
                            <= int(self.trial_base_max_wcrt_u * (1.0 - self.trial_r_min))
                            and cand_p95 <= base_p95 + self.trial_wcrt_guard_u
                        )
                    )
                )
                if accept:
                    self.trial_commits += 1
                    self._snapshot_ref_exec()
                    self.trial_state = "COOLDOWN"
                    self.trial_state_start_u = time_u
                else:
                    self.trial_rollbacks += 1
                    self.target_offsets.update(self.trial_saved_offsets)
                    self.trial_state = "ROLLBACK"
                    self.trial_state_start_u = time_u
            return False

        if self.trial_state == "ROLLBACK":
            if self._all_migrated():
                self._snapshot_ref_exec()
                self.trial_state = "COOLDOWN"
                self.trial_state_start_u = time_u
            return False

        if self.trial_state == "COOLDOWN":
            if time_u - self.trial_state_start_u >= self.trial_cooldown_u:
                self._snapshot_ref_exec()
                self.trial_state = "STABLE"
                self.trial_state_start_u = time_u
            return False

        return False

    def _maybe_reoptimize(self, time_u: int) -> bool:
        """Low-priority periodic check with stabilized hysteresis & migration guard."""
        if self.recent_overlaps == 0:
            return False

        # Do not re-trigger while a previous gradual migration is still in progress
        if any(
            self.current_offsets[t.task_id] != self.target_offsets[t.task_id]
            for t in self.task_list
            if not t.anchor
        ):
            self.recent_overlaps = 0
            return False

        window_ms = self._compute_window_ms()
        window_u = ms_to_units(window_ms)
        exec_u_map = {
            t.task_id: self.get_estimated_exec_u(t.task_id, use_observed=True)
            for t in self.task_list
        }

        cur_cost = self._evaluate_schedule_cost(self.current_offsets, exec_u_map, window_u)
        if cur_cost <= 0.0:
            self.recent_overlaps = 0
            return False

        new_targets = self.compute_schedule_map_offsets(use_observed=True)
        new_cost = self._evaluate_schedule_cost(new_targets, exec_u_map, window_u)

        # Dual Hysteresis: both >= 15% relative reduction AND >= 8 slots (0.8ms) absolute drop
        min_abs_drop = 8.0
        improved = (
            new_cost <= cur_cost * (1.0 - self.hysteresis_ratio)
            and (cur_cost - new_cost) >= min_abs_drop
        )
        self.recent_overlaps = 0

        if improved:
            self.target_offsets.update(new_targets)
            self.reopt_count += 1
        return True  # Re-optimization check ran on CPU

    def get_next_phase_shift_ms(self, task_id: int, time_u: int) -> int:
        """Gradual Phase Shift (or immediate jump) for next period."""
        if self.mode not in (
            "online_adaptive",
            "online_from_static",
            "online_jump",
            "online_trial_gradual",
            "online_trial_jump",
        ):
            return 0
        if self.mode in ("online_trial_gradual", "online_trial_jump"):
            if self.trial_state not in ("TRIAL_MIGRATE", "ROLLBACK"):
                return 0
        if task_id not in self.tasks:
            return 0
        t = self.tasks[task_id]
        if t.anchor:
            return 0

        cur = self.current_offsets[task_id] % t.period_ms
        tgt = self.target_offsets[task_id] % t.period_ms
        if cur == tgt:
            return 0

        # Shortest circular direction mod period_ms
        if self.mode in ("online_jump", "online_trial_jump"):
            # Immediate jump without slew-rate bound
            step_limit = t.period_ms
        else:
            # Period-proportional step: up to 10% of period (at least max_step_ms)
            step_limit = (
                max(self.max_step_ms, t.period_ms // 10)
                if self.proportional_step
                else self.max_step_ms
            )
        fwd = (tgt - cur) % t.period_ms
        bwd = (cur - tgt) % t.period_ms
        if fwd <= bwd:
            step = min(step_limit, fwd)
        else:
            step = -min(step_limit, bwd)

        new_off = (cur + step) % t.period_ms
        self.current_offsets[task_id] = new_off
        self.offset_events.append(
            OffsetChangeEvent(
                time_u=time_u,
                task_id=task_id,
                old_offset_ms=cur,
                new_offset_ms=new_off,
                target_offset_ms=tgt,
                reason="immediate_jump" if self.mode == "online_jump" else "gradual_shift",
            )
        )
        return step
