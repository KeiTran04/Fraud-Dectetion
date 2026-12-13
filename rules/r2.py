"""R2 — velocity: more than `max_count` transactions in a sliding window.

Events are kept as a trimmed list of timestamps per card. That is cheap here
(500 TPS over 10k cards is a few events per card per window) and keeps the
rule pure. Re-fire is capped to once per `refire_s` so one busy card does not
produce an alert per swipe.

shortcut: not pre-aggregated like a Flink sliding window; upgrade to Flink SQL
`MATCH_RECOGNIZE` or a pre-aggregated window if a card ever holds thousands of
events inside one window.
"""

from .alert import RULE_R2, build_alert


class R2Velocity:
    rule_id = RULE_R2

    def __init__(self, max_count=5, window_s=300, refire_s=60,
                 base_risk=0.70, max_risk=0.89):
        self.max_count = max_count
        self.window_ms = window_s * 1000
        self.refire_ms = refire_s * 1000
        self.base_risk = base_risk
        self.max_risk = max_risk

    def on_event(self, txn, state):
        ts = txn["ts_ms"]
        hits = state.setdefault("timestamps", [])
        hits.append(ts)

        cutoff = ts - self.window_ms
        state["timestamps"] = [t for t in hits if t >= cutoff][-1000:]

        count = len(state["timestamps"])
        if count <= self.max_count:
            return None

        last = state.get("last_alert_ts")
        if last is not None and ts - last < self.refire_ms:
            return None

        state["last_alert_ts"] = ts
        risk = min(self.max_risk, self.base_risk + 0.05 * (count - self.max_count))
        return build_alert(
            txn,
            self.rule_id,
            risk,
            [f"velocity_{count}_in_{self.window_ms // 1000}s"],
            ts - self.window_ms,
            txn["detected_at_ms"],
        )
