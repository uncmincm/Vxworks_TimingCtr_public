from dataclasses import dataclass, field
from typing import List, Optional, Set

# Internal simulation time unit: 1 unit = 0.005 ms (5 us, 200 units = 1 ms)
# Ensures exact integer representation for {5, 10, 20, 25, 50} us kernel overheads.
UNITS_PER_MS = 200
US_PER_UNIT = 1000 // UNITS_PER_MS


@dataclass
class KernelOverheadConfig:
    """Realistic VxWorks single-core kernel overhead parameters (in microseconds)."""

    enabled: bool = False
    isr_base_us: int = 10          # Base SysTick ISR entry/exit latency (us)
    isr_per_timer_us: int = 25     # Per-expiring-timer callback + semGive cost (us)
    context_switch_us: int = 20    # Task context switch cost (us)
    mgr_reopt_exec_ms: float = 1.2 # Background Task Manager re-optimization CPU cost (ms)


def ms_to_units(ms: float) -> int:
    return int(round(ms * UNITS_PER_MS))


def units_to_ms(units: int) -> float:
    return units / UNITS_PER_MS


@dataclass
class TaskSpec:
    """Periodic task specification (VxWorks-style: lower priority number = higher priority)."""

    task_id: int
    name: str
    period_ms: int          # Period in integer ms (SysTick multiples)
    wcet_ms: float          # Nominal / worst-case execution time in ms
    priority: int           # Lower value = higher priority
    anchor: bool = False    # If True, offset stays fixed (e.g., core control loop)
    initial_offset_ms: int = 0
    jitter_ratio: float = 0.15  # Random execution time variation (+/- ratio around nominal)
    spike_time_ms: Optional[int] = None   # Optional runtime load spike start time
    spike_wcet_ms: Optional[float] = None  # Execution time after spike
    activation_time_ms: int = 0            # For S3: delayed task activation time (ms)
    ramp_start_ms: Optional[int] = None    # For S4: linear ramp start time (ms)
    ramp_end_ms: Optional[int] = None      # For S4: linear ramp end time (ms)
    ramp_target_wcet_ms: Optional[float] = None  # For S4: execution time at/after ramp_end_ms
    post_wcet_ms: Optional[float] = None   # Oracle-only final nominal WCET (never read by online/static_opt)

    @property
    def period_u(self) -> int:
        return ms_to_units(self.period_ms)

    @property
    def wcet_u(self) -> int:
        return max(1, ms_to_units(self.wcet_ms))


@dataclass
class JobRecord:
    """Completed (or active) job execution record reported to the Task Manager."""

    task_id: int
    job_index: int
    release_u: int
    deadline_u: int
    exec_needed_u: int
    start_u: Optional[int] = None
    end_u: Optional[int] = None
    exec_done_u: int = 0
    preempted_count: int = 0
    max_concurrent: int = 1
    overlapped_tasks: Set[int] = field(default_factory=set)

    @property
    def response_u(self) -> int:
        if self.end_u is None:
            return 0
        return self.end_u - self.release_u

    @property
    def release_delay_u(self) -> int:
        if self.start_u is None:
            return 0
        return self.start_u - self.release_u

    @property
    def deadline_missed(self) -> bool:
        if self.end_u is None:
            return False
        return self.end_u > self.deadline_u


@dataclass
class TimelineSlice:
    """Single contiguous interval on the single-core CPU."""

    start_u: int
    end_u: int
    running_task_id: Optional[int]
    active_task_ids: List[int]  # All released & unfinished tasks (running + waiting)


@dataclass
class OffsetChangeEvent:
    """Logged whenever the Task Manager adjusts a task's offset at runtime."""

    time_u: int
    task_id: int
    old_offset_ms: int
    new_offset_ms: int
    target_offset_ms: int
    reason: str
