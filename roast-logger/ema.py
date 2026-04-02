from __future__ import annotations

from dataclasses import dataclass
from typing import Optional


@dataclass
class EMAFilter:
    alpha: float = 0.2
    _value: Optional[float] = None

    def __init__(self, alpha: float = 0.2):
        self.alpha = float(alpha)
        self._value = None

    def update(self, raw: float) -> float:
        raw_f = float(raw)
        if self._value is None:
            self._value = raw_f
            return raw_f
        self._value = (self.alpha * raw_f) + ((1.0 - self.alpha) * self._value)
        return float(self._value)

    def reset(self):
        self._value = None

    @property
    def value(self) -> Optional[float]:
        return self._value


from collections import deque


class RoRCalculator:
    """
    Calculates Rate of Rise using a 5-second lookback sliding window.

    Formula: RoR = (T_now - T_5s_ago) * 12

    Multiplier 12 = 60 seconds/minute ÷ 5 second window.
    Input should be EMA-smoothed BT to eliminate sensor noise.
    Buffer holds last 15 readings as safety margin.
    """

    LOOKBACK = 5  # seconds
    MULTIPLIER = 12.0  # 60 / LOOKBACK

    def __init__(self):
        self._buffer = deque(maxlen=15)

    def update(self, smoothed_bt: float) -> float:
        """
        Append latest smoothed BT reading.
        Returns RoR in °C/min, or 0.0 if insufficient data.
        """
        self._buffer.append(smoothed_bt)
        if len(self._buffer) <= self.LOOKBACK:
            return 0.0
        t_now = self._buffer[-1]
        t_5s_ago = self._buffer[-(self.LOOKBACK + 1)]
        ror = (t_now - t_5s_ago) * self.MULTIPLIER
        return round(ror, 2)

    def reset(self):
        self._buffer.clear()

    @property
    def ready(self) -> bool:
        return len(self._buffer) > self.LOOKBACK

