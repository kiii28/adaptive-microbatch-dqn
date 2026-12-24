from __future__ import annotations
from dataclasses import dataclass, field

ACTION_SPACE_MS: tuple[int, ...] = (250, 500, 1000, 2000, 5000)


def quantize_interval(target_ms: float, actions: tuple[int, ...] = ACTION_SPACE_MS) -> int:
    """Pilih interval mikro-batch diskret terdekat dari action space."""
    return min(actions, key=lambda a: abs(a - target_ms))


@dataclass
class StaticPolicy:
    """Baseline interval tetap."""
    interval_ms: int = 1000
    name: str = field(init=False)

    def __post_init__(self) -> None:
        if self.interval_ms not in ACTION_SPACE_MS:
            raise ValueError(f"interval_ms {self.interval_ms} tidak ada di {ACTION_SPACE_MS}")
        self.name = f"static_{self.interval_ms}ms"

    def reset(self) -> None:
        pass

    def select_interval(self, state: dict) -> int:
        return self.interval_ms


@dataclass
class RuleBasedPolicy:
    """Baseline heuristik berbasis ambang dengan histeresis."""
    l_max_ms: float = 2500.0
    actions: tuple[int, ...] = ACTION_SPACE_MS
    idx: int = 2  # mulai dari 1000 ms
    low_hold: int = 0
    low_hold_steps: int = 2
    name: str = "rule_based"

    def reset(self) -> None:
        self.idx = 2
        self.low_hold = 0

    def select_interval(self, state: dict) -> int:
        rate = float(state.get("arrival_rate_rps", 0.0))
        lag = float(state.get("queue_lag", 0.0))
        lat_p95 = float(state.get("p95_latency_ms", state.get("last_latency_ms", 0.0)))

        # Prioritas 1: Pelanggaran SLA atau backlog kritis -> turunkan agresif
        if lat_p95 > self.l_max_ms or lag > max(2000.0, rate * 1.0):
            self.idx = max(0, self.idx - 2)
            self.low_hold = 0
        # Prioritas 2: Mendekati SLA (85%), backlog naik, atau laju tinggi -> turunkan 1 tingkat
        elif (
            lat_p95 > 0.85 * self.l_max_ms
            or lag > max(600.0, rate * 0.45)
            or rate >= 4500.0
        ):
            self.idx = max(0, self.idx - 1)
            self.low_hold = 0
        # Prioritas 3: Beban sedang -> batasi maks 2000 ms agar antrean tidak melompati SLA
        elif rate > 1200.0 and self.actions[self.idx] > 2000:
            self.idx = max(0, self.idx - 1)
            self.low_hold = 0
        # Prioritas 4: Beban ringan & latensi aman (wajib bertahan N langkah) -> naikkan interval
        elif rate <= 1200.0 and lag < 250.0 and lat_p95 < 0.65 * self.l_max_ms:
            self.low_hold += 1
            if self.low_hold >= self.low_hold_steps:
                self.idx = min(len(self.actions) - 1, self.idx + 1)
                self.low_hold = 0
        elif rate <= 3000.0 and lag < 500.0 and lat_p95 < 0.48 * self.l_max_ms:
            self.low_hold += 1
            if self.low_hold >= self.low_hold_steps:
                cap_idx = min(len(self.actions) - 1, 3)  # maks 2000 ms
                if self.idx < cap_idx:
                    self.idx += 1
                self.low_hold = 0
        else:
            self.low_hold = 0

        return self.actions[self.idx]


@dataclass
class PIDPolicy:
    """Baseline PID kontinu (anti-deadzone kuantisasi), EMA, anti-windup, dan dwell."""
    l_max_ms: float = 2500.0
    setpoint_ratio: float = 0.65  # target 1625 ms (margin aman 35% di bawah SLA 2500 ms)
    kp: float = 0.65
    ki: float = 0.08
    kd: float = 0.15
    ema_alpha: float = 0.65
    min_up_hold_steps: int = 2
    integral_limit: float = 1.5
    actions: tuple[int, ...] = ACTION_SPACE_MS
    integral: float = 0.0
    prev_error: float = 0.0
    u_ms: float = 1000.0
    ema_ms: float | None = None
    steps_since_change: int = 99
    name: str = "pid"

    def reset(self) -> None:
        self.integral = 0.0
        self.prev_error = 0.0
        self.u_ms = 1000.0
        self.ema_ms = None
        self.steps_since_change = 99

    def select_interval(self, state: dict) -> int:
        setpoint_ms = self.l_max_ms * self.setpoint_ratio
        lat_p95 = float(state.get("p95_latency_ms", state.get("last_latency_ms", 0.0)))
        lag = float(state.get("queue_lag", 0.0))
        rate = float(state.get("arrival_rate_rps", 0.0))

        # Perhitungkan perkiraan waktu tunggu backlog
        lag_delay_ms = (lag / max(rate, 500.0)) * 1000.0 if lag > 0 else 0.0
        raw_ms = max(lat_p95, lag_delay_ms)
        self.ema_ms = raw_ms if self.ema_ms is None else (
            self.ema_alpha * raw_ms + (1.0 - self.ema_alpha) * self.ema_ms
        )

        error = (setpoint_ms - self.ema_ms) / setpoint_ms
        derivative = error - self.prev_error

        # Bypass dwell bila SLA benar-benar terlampaui
        if raw_ms > self.l_max_ms:
            self.integral = min(self.integral, 0.0)
            self.u_ms = max(float(self.actions[0]), self.u_ms * 0.50)
            self.prev_error = error
            self.steps_since_change = 0
            return quantize_interval(self.u_ms, self.actions)

        if error < 0 and self.integral > 0:
            self.integral *= 0.25
        candidate_int = self.integral + error

        # Deadband agar tidak bolak-balik di sekitar batas antar-aksi diskret
        if abs(error) < 0.22 and raw_ms <= 0.90 * self.l_max_ms:
            self.prev_error = error
            self.steps_since_change += 1
            return quantize_interval(self.u_ms, self.actions)

        u = self.kp * error + self.ki * candidate_int + self.kd * derivative
        scale = max(0.35, min(1.85, 1.0 + 0.45 * u))
        next_ms = max(float(self.actions[0]), min(float(self.actions[-1]), self.u_ms * scale))

        saturated_high = next_ms >= self.actions[-1] and error > 0
        saturated_low = next_ms <= self.actions[0] and error < 0
        if not (saturated_high or saturated_low):
            self.integral = max(-self.integral_limit, min(self.integral_limit, candidate_int))

        self.prev_error = error
        cur_act = quantize_interval(self.u_ms, self.actions)
        cand_act = quantize_interval(next_ms, self.actions)

        # Tahan minimal N langkah sebelum menaikkan interval (menurunkan selalu diizinkan)
        if cand_act > cur_act and self.steps_since_change < self.min_up_hold_steps:
            self.steps_since_change += 1
            return cur_act

        self.u_ms = next_ms
        self.steps_since_change = 0 if cand_act != cur_act else self.steps_since_change + 1
        return cand_act


def build_policy(name: str, fixed_ms: int = 1000, l_max_ms: float = 2500.0):
    key = name.lower()
    if key == "static":
        return StaticPolicy(interval_ms=fixed_ms)
    if key in ("rule", "rule_based", "heuristic"):
        return RuleBasedPolicy(l_max_ms=l_max_ms)
    if key == "pid":
        return PIDPolicy(l_max_ms=l_max_ms)
    raise ValueError(f"Policy tidak dikenal: {name}")