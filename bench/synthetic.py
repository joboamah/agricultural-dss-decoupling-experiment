"""Synthetic sensor data shaped like a field station with a 9-depth soil-moisture probe (Sentek-style,
10-90 cm), soil and air temperature, humidity, battery and rain, every 5 minutes.

Values are deterministic: the same (seed, device, step) always gives the same reading, so a synchronous
run and an asynchronous run with the same seed send identical data and their chart outputs can be
compared hash for hash.

Shapes (July, irrigated row crop in western Nebraska):
- soil moisture (% vol): field capacity 34 % near the surface to 30 % at 90 cm; it dries down by
  evapotranspiration (faster near the surface, daytime only), and an irrigation event every 3-4 days
  (device-specific phase) wets the top layers by 6-8 points, less with depth and with a delay;
- soil temperature (deg C) at 10 cm: daily cycle 20 +/- 5 deg C, peaking mid-afternoon;
- air temperature (deg C): 15-32 deg C daily cycle; relative humidity (%) moves opposite, 30-90 %;
- battery (V): 3.95-4.15 V, charging by day, slow discharge at night;
- rain (mm per 5 min): mostly 0, rare showers.
"""
from __future__ import annotations

import math
import random
from datetime import datetime, timedelta, timezone

STEP = timedelta(minutes=5)
BASE = datetime(2026, 7, 1, tzinfo=timezone.utc)     # seed history ends here; requests continue after it
DEPTHS_CM = [10, 20, 30, 40, 50, 60, 70, 80, 90]


def device_ids(n: int) -> list[str]:
    return [f"SIM{i:03d}" for i in range(1, n + 1)]


def _rng(seed: int, device: str, step: int) -> random.Random:
    return random.Random(f"{seed}:{device}:{step}")


def reading(seed: int, device: str, step: int) -> dict[str, float]:
    """One reading at BASE + step * 5 min (step may be negative for history)."""
    t = BASE + step * STEP
    dev = int(device[3:]) if device[3:].isdigit() else sum(map(ord, device))
    r = _rng(seed, device, step)
    hours = step * 5 / 60                                  # hours since BASE
    hod = (t.hour + t.minute / 60) % 24                    # hour of day (UTC; the shape is what matters)
    sun = max(0.0, math.sin(math.pi * (hod - 6) / 14))     # 0 at night, 1 at mid-afternoon
    period_h = 72 + (dev % 3) * 12                         # irrigation every 72-96 h
    since_irr = (hours + dev * 7.3) % period_h             # hours since the last irrigation
    out: dict[str, float] = {}
    for i, d in enumerate(DEPTHS_CM):
        fc = 34 - i * 0.5
        delay = d / 20                                     # wetting front reaches deeper layers later
        wet = max(0.0, since_irr - delay)
        pulse = (7.5 - i * 0.8) * math.exp(-wet / (18 + i * 6)) if since_irr >= delay else 0.0
        dry = (0.09 - i * 0.008) * since_irr * (0.6 + 0.4 * sun)
        out[f"sm_{d}cm"] = round(max(8.0, fc - 4 + pulse - min(dry, 9 - i * 0.6) + r.gauss(0, 0.15)), 2)
    out["soil_temp_10cm"] = round(20 + 5 * math.sin(math.pi * (hod - 9) / 12) + r.gauss(0, 0.2), 2)
    air = 23.5 + 8.5 * math.sin(math.pi * (hod - 9) / 12) + r.gauss(0, 0.5)
    out["air_temp_c"] = round(air, 2)
    out["rel_hum"] = round(min(98.0, max(25.0, 60 - (air - 23.5) * 3.4 + r.gauss(0, 2))), 2)
    out["battery_v"] = round(3.95 + 0.2 * sun - 0.0001 * (step % 288) + r.gauss(0, 0.005), 3)
    out["rain_mm"] = round(r.expovariate(1.5), 2) if r.random() < 0.01 else 0.0
    return out


def seed_rows(seed: int, devices: list[str], window: int) -> list[tuple[str, datetime, dict]]:
    """The chart window for every device: `window` readings ending at BASE (steps -window+1 .. 0)."""
    return [(d, BASE + s * STEP, reading(seed, d, s)) for d in devices for s in range(-window + 1, 1)]


def request_observation(seed: int, devices: list[str], seq: int) -> tuple[str, datetime, dict]:
    """Request number `seq`: devices take turns; each device's readings continue after BASE."""
    d = devices[seq % len(devices)]
    step = 1 + seq // len(devices)
    return d, BASE + step * STEP, reading(seed, d, step)
