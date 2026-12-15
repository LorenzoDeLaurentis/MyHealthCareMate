import hashlib
import logging
import math
import os
import random
import sys
import numpy as np
import time
from datetime import datetime
from statistics import NormalDist
from zoneinfo import ZoneInfo

log = logging.getLogger("DataGenerator")

def simulate_temp(temp_offset=0.0):
    """Body temperature for the current time; temp_offset includes the condition and any active episode."""
    now = datetime.now(LOCAL_TZ)
    current_hour = now.hour + now.minute / 60.0
    
    # Circadian model: 36.6 °C ± 0.3 °C, 24 h period, peak at 18:00
    base_temp = 36.6 + 0.3 * np.sin((current_hour - 12) * np.pi / 12)

    noise = np.random.normal(0, 0.05)

    return round(base_temp + noise + temp_offset, 2)


def simulate_heart_rate(temp, fever_mode=False, hr_baseline=72):
    now = datetime.now(LOCAL_TZ)
    current_hour = now.hour + now.minute / 60.0 

    # HR = baseline + circadian + fever impact (+12 bpm per °C above 37.5) + noise

    hr_circadian = 5 * np.sin((current_hour - 12) * np.pi / 12)
    temp_diff = max(0, temp - 37.5)

    hr_fever_impact = temp_diff * 12 if fever_mode else 0

    hr_noise = np.random.normal(0, 3)

    heart_rate = hr_baseline + hr_circadian + hr_fever_impact + hr_noise

    return round(heart_rate)


def simulate_blood_pressure(heart_rate, K=0.5, sys_baseline=120):
    HR_baseline = 72
    sys_noise = np.random.normal(0, 3)
    dia_noise = np.random.normal(0, 2)
    base_sys = sys_baseline

    SYS = base_sys + (K*(heart_rate - HR_baseline)) + sys_noise 
    DIA = (SYS*0.67) + dia_noise

    return round(SYS), round(DIA)


# Demo mode: frequent episodes and no time-of-day limits, so anomalies show up in a short demo.
# SIMULATION_DEMO_MODE=false gives realistic frequencies and durations.
DEMO_MODE = os.getenv("SIMULATION_DEMO_MODE", "true").strip().lower() in ("1", "true", "yes")

# Simulated sensor faults, discarded by the Sensor Connector. SIMULATION_FAULTS=false disables them.
FAULTS_ENABLED = os.getenv("SIMULATION_FAULTS", "true").strip().lower() in ("1", "true", "yes")

# All times use Italian time, whatever the system timezone.
LOCAL_TZ = ZoneInfo("Europe/Rome")

# Personal offsets derived from the sensorID: same baselines across restarts and machines.
PERSONAL_SYS_STD = 3.0  # mmHg, spread of the personal systolic offset
PERSONAL_TEMP_STD = 0.10  # °C, spread of the personal temperature offset
PERSONAL_Z_LIMIT = 1.5  # personal offsets are clamped to ±1.5 standard deviations


def personal_offset(sensor_id: str, trait: str) -> float:
    """Deterministic standard-normal value for (sensor, trait), clamped to ±PERSONAL_Z_LIMIT (SHA-256 is stable across runs, unlike hash())."""
    digest = hashlib.sha256(f"{sensor_id}:{trait}".encode("utf-8")).digest()
    u = (int.from_bytes(digest[:8], "big") + 0.5) / 2**64
    z = NormalDist().inv_cdf(u)
    return max(-PERSONAL_Z_LIMIT, min(PERSONAL_Z_LIMIT, z))


# 4 single-variable conditions plus 4 diseases that shift several vitals at once.
# Diabetes (no glucose sensor) is approximated by hypertension + mild tachycardia.
# The *_palpitations conditions differ from healthy only in their episodes.
CONDITION_PROFILES = {
    "healthy":              {"hr_mean": 72,  "hr_std": 2.5, "sys_baseline": 120, "temp_offset": 0.0},
    "tachycardia":          {"hr_mean": 95,  "hr_std": 5, "sys_baseline": 120, "temp_offset": 0.0},
    "bradycardia":          {"hr_mean": 50,  "hr_std": 3, "sys_baseline": 120, "temp_offset": 0.0},
    "hypertension":         {"hr_mean": 72,  "hr_std": 3, "sys_baseline": 150, "temp_offset": 0.0},
    "hypotension":          {"hr_mean": 72,  "hr_std": 3, "sys_baseline": 80,  "temp_offset": 0.0},
    "hyperthyroidism":      {"hr_mean": 102, "hr_std": 5, "sys_baseline": 135, "temp_offset": 0.3},
    "hypothyroidism":       {"hr_mean": 52,  "hr_std": 3, "sys_baseline": 120, "temp_offset": -0.5},
    "diabetes":             {"hr_mean": 85,  "hr_std": 4, "sys_baseline": 145, "temp_offset": 0.0},
    "renal_failure":        {"hr_mean": 90,  "hr_std": 4, "sys_baseline": 155, "temp_offset": 0.0},
    "stress_palpitations":  {"hr_mean": 72,  "hr_std": 2.5, "sys_baseline": 120, "temp_offset": 0.0},
    "anxiety_palpitations": {"hr_mean": 72,  "hr_std": 2.5, "sys_baseline": 120, "temp_offset": 0.0},
}

# Deltas are peak changes over the baseline, durations are in readings,
# prob_* is the start probability per reading, hours=(start, end) limits the start time (not in demo mode).
EPISODE_TYPES = {
    "fever": {
        "temp_delta": 2.0, "hr_delta": 0, "sys_delta": 0,
        "duration_demo": (24, 48), "duration_real": (720, 2880),
        "prob_demo": 1 / 400, "prob_real": 1 / 500000,
        "hours": None,
    },
    "palpitations_daytime": {
        "temp_delta": 0.0, "hr_delta": 40, "sys_delta": 0,
        "duration_demo": (6, 18), "duration_real": (12, 60),
        "prob_demo": 1 / 100, "prob_real": 1 / 5000,
        "hours": (8, 22),
    },
    "palpitations_nocturnal": {
        "temp_delta": 0.0, "hr_delta": 40, "sys_delta": 0,
        "duration_demo": (6, 18), "duration_real": (12, 60),
        "prob_demo": 1 / 100, "prob_real": 1 / 6500,
        "hours": (22, 7),
    },
    "hypertensive_crisis": {
        "temp_delta": 0.0, "hr_delta": 0, "sys_delta": 45,
        "duration_demo": (12, 30), "duration_real": (120, 720),
        "prob_demo": 1 / 100, "prob_real": 1 / 120000,
        "hours": None,
    },
}

# Conditions not listed here can only have a fever.
CONDITION_EPISODES = {
    "stress_palpitations":  ["fever", "palpitations_daytime"],
    "anxiety_palpitations": ["fever", "palpitations_nocturnal"],
    "renal_failure":        ["fever", "hypertensive_crisis"],
}
DEFAULT_EPISODES = ["fever"]


class SimulatedSensor:
    """Simulated sensor: condition baseline + personal offsets + random episodes with a sine shape."""

    def __init__(self, sensor_id, condition="healthy"):
        self.sensor_id = sensor_id
        self.condition = condition
        profile = CONDITION_PROFILES.get(condition, CONDITION_PROFILES["healthy"])
        self.hr_baseline = profile["hr_mean"] + personal_offset(sensor_id, "hr") * profile["hr_std"]
        self.sys_baseline = profile["sys_baseline"] + personal_offset(sensor_id, "sys") * PERSONAL_SYS_STD
        self.temp_offset = profile["temp_offset"] + personal_offset(sensor_id, "temp") * PERSONAL_TEMP_STD
        self.K = 0.5
        self.allowed_episodes = CONDITION_EPISODES.get(condition, DEFAULT_EPISODES)
        self.active_episode = None  # dict with "name", "tick", "duration", "amplitude" when active

    def _hour_allowed(self, hours):
        if DEMO_MODE or hours is None:
            return True
        h = datetime.now(LOCAL_TZ).hour
        start, end = hours
        if start <= end:
            return start <= h < end
        # Window wraps around midnight
        return h >= start or h < end

    def _maybe_start_episode(self):
        candidates = list(self.allowed_episodes)
        random.shuffle(candidates)
        for name in candidates:
            spec = EPISODE_TYPES[name]
            if not self._hour_allowed(spec["hours"]):
                continue
            prob = spec["prob_demo"] if DEMO_MODE else spec["prob_real"]
            if random.random() < prob:
                duration = random.randint(*spec["duration_demo" if DEMO_MODE else "duration_real"])
                amplitude = random.uniform(0.5, 1.2)
                self.active_episode = {"name": name, "tick": 0, "duration": duration, "amplitude": amplitude}
                log.info("Sensor %s (%s): episode '%s' started (duration %d readings, intensity %.0f%%)",
                         self.sensor_id, self.condition, name, duration, amplitude * 100)
                break

    def _episode_effect(self):
        """Return (name, intensity) for the current reading and advance the episode."""
        if self.active_episode is None:
            return None, 0.0
        e = self.active_episode
        # Sine shape: gradual rise, peak mid-episode, back to baseline at the end
        intensity = e["amplitude"] * math.sin(math.pi * (e["tick"] + 0.5) / e["duration"])
        e["tick"] += 1
        name = e["name"]
        if e["tick"] >= e["duration"]:
            log.info("Sensor %s (%s): episode '%s' ended", self.sensor_id, self.condition, name)
            self.active_episode = None
        return name, intensity

    def read(self):
        if self.active_episode is None:
            self._maybe_start_episode()

        name, intensity = self._episode_effect()
        spec = EPISODE_TYPES.get(name, {})
        is_fever = name == "fever"

        temperature = simulate_temp(temp_offset=self.temp_offset + spec.get("temp_delta", 0.0) * intensity)
        # heart rate rises with fever temperature
        heart_rate = simulate_heart_rate(temperature, fever_mode=is_fever,
                                         hr_baseline=self.hr_baseline + spec.get("hr_delta", 0) * intensity)
        sys, dia = simulate_blood_pressure(heart_rate, K=self.K,
                                           sys_baseline=self.sys_baseline + spec.get("sys_delta", 0) * intensity)

        return {
            "sensorID": self.sensor_id,
            "timestamp": datetime.now(LOCAL_TZ).isoformat(),
            "heart_rate": heart_rate,
            "body_temperature": temperature,
            "blood_pressure_systolic": sys,
            "blood_pressure_diastolic": dia,
        }


# Sensor faults: technical errors, not clinical events, discarded by the Sensor Connector.
FAULT_TYPES = ("missing", "spike", "disconnection")
FAULT_PARAMETERS = ("heart_rate", "body_temperature", "blood_pressure_systolic", "blood_pressure_diastolic")
# Impossible values, outside the Sensor Connector plausibility limits
FAULT_SPIKE_VALUES = {
    "heart_rate": 300,
    "body_temperature": 50.0,
    "blood_pressure_systolic": 320,
    "blood_pressure_diastolic": 200,
}


class FaultScheduler:
    """Injects sensor faults (missing value, impossible spike, disconnection) on one random sensor at a time. Not thread-safe."""

    def __init__(self, clock=time.monotonic):
        self._clock = clock
        self._next_fault_time = self._clock() + self._delay(first=True)
        self._active_fault = None  # dict with "sensor_id", "type", "values", "remaining" when active
        self._last_sensor_id = None

    @staticmethod
    def _delay(first):
        if DEMO_MODE:
            return random.uniform(60, 180) if first else random.uniform(180, 270)
        return random.uniform(7200, 21600) if first else random.uniform(21600, 43200)

    def _start_fault(self, active_sensor_ids):
        candidates = [s for s in active_sensor_ids if s != self._last_sensor_id]
        if not candidates:
            candidates = list(active_sensor_ids)
        sensor_id = random.choice(candidates)
        fault_type = random.choice(FAULT_TYPES)
        if fault_type == "disconnection":
            values = {p: 0 for p in FAULT_PARAMETERS}
        elif fault_type == "spike":
            p = random.choice(FAULT_PARAMETERS)
            values = {p: FAULT_SPIKE_VALUES[p]}
        else:
            values = {random.choice(FAULT_PARAMETERS): None}
        duration = random.randint(1, 3)

        self._active_fault = {"sensor_id": sensor_id, "type": fault_type, "values": values, "remaining": duration}
        self._last_sensor_id = sensor_id
        self._next_fault_time = self._clock() + self._delay(first=False)
        log.warning("[SENSOR FAULT] %s: %s %s (simulated, %d reading(s))", sensor_id, fault_type,
                    ", ".join(f"{p}={v}" for p, v in values.items()), duration)

    def apply(self, sensor_id, reading, active_sensor_ids):
        """Return the reading of sensor_id, as a corrupted copy if a fault is active on it."""
        if not FAULTS_ENABLED:
            return reading

        # A fault on a sensor removed in the meantime would never end
        if self._active_fault is not None and self._active_fault["sensor_id"] not in active_sensor_ids:
            self._active_fault = None

        if self._active_fault is None and active_sensor_ids and self._clock() >= self._next_fault_time:
            self._start_fault(active_sensor_ids)

        fault = self._active_fault
        if fault is None or fault["sensor_id"] != sensor_id:
            return reading

        corrupted = dict(reading)
        corrupted.update(fault["values"])
        fault["remaining"] -= 1
        if fault["remaining"] <= 0:
            self._active_fault = None
        return corrupted


if __name__ == "__main__":
    # Console demo of the episode engine (no catalog, MQTT or network).
    # Usage: python Data_generator.py [condition] [interval_seconds]
    condition = sys.argv[1] if len(sys.argv) > 1 else "healthy"
    if condition not in CONDITION_PROFILES:
        print(f"Unknown condition '{condition}'. Available conditions:")
        for name in sorted(CONDITION_PROFILES):
            print(f"  - {name}")
        sys.exit(1)

    try:
        interval_seconds = float(sys.argv[2]) if len(sys.argv) > 2 else 1.0
    except ValueError:
        interval_seconds = -1
    if interval_seconds <= 0:
        print("interval_seconds must be a positive number")
        sys.exit(1)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")

    print("-- Simulated sensor demo --")
    print(f"Condition: {condition}")
    print(f"Demo mode: {'on' if DEMO_MODE else 'off'}")
    print(f"Allowed episodes: {', '.join(CONDITION_EPISODES.get(condition, DEFAULT_EPISODES))}")
    print("Ctrl+C to stop.\n")

    sensor = SimulatedSensor("demo_sensor", condition)
    try:
        while True:
            r = sensor.read()
            timestamp = datetime.now(LOCAL_TZ).strftime("%H:%M:%S")
            marker = f"  <- {sensor.active_episode['name']}" if sensor.active_episode is not None else ""
            print(f"[{timestamp}] HR: {r['heart_rate']} bpm, Temp: {r['body_temperature']} °C, "
                  f"BP: {r['blood_pressure_systolic']}/{r['blood_pressure_diastolic']} mmHg{marker}")
            time.sleep(interval_seconds)
    except KeyboardInterrupt:
        print("\nSimulation stopped")