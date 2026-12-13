"""R1 — small probe, then a large swipe on the same card inside the window.

State is a plain dict mutated in place so this class can run inside a Flink
KeyedProcessFunction or in a unit test with no difference.
"""

from .alert import RULE_R1, build_alert


class R1SmallToLarge:
    rule_id = RULE_R1

    def __init__(self, small_max, large_min, window_s, risk=0.95):
        self.small_max = small_max
        self.large_min = large_min
        self.window_ms = window_s * 1000
        self.risk = risk

    def on_event(self, txn, state):
        """Returns an alert dict or None. `state` holds only `small_ts`."""
        ts = txn["ts_ms"]
        amount = txn["amount"]
        probe_ts = state.get("small_ts")

        if probe_ts is not None and ts - probe_ts > self.window_ms:
            probe_ts = None
            state.pop("small_ts", None)

        if amount < self.small_max:
            state["small_ts"] = ts
            return None

        if probe_ts is not None and amount > self.large_min:
            state.pop("small_ts", None)  # one alert per pattern, not one per swipe
            return build_alert(
                txn,
                self.rule_id,
                self.risk,
                [f"small_then_large_{self.window_ms // 1000}s"],
                probe_ts,
                txn["detected_at_ms"],
            )
        return None
