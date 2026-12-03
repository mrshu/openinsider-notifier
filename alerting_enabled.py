"""Global kill switch for outbound insider-alert notifications.

The raw insider signal (Form 4 / OpenInsider purchase alerts) was measured and
did not show dependable median alpha:

- Mechanical strict rule (C-suite, >= $500k, common stock, next-close entry):
  12m mean excess +5.7pp but median excess -2.9pp, only 46% beat SPY.
- SEC daily ALERT tier, first mention per ticker:
  30d mean excess +4.2pp, median -1.2pp, 46% beat SPY;
  90d mean excess +3.3pp, median -5.3pp, 43% beat SPY.
- Regime decay: 2026Q2 first-mention 90d excess +15.2pp (59% beat),
  2026Q3 -9.9pp (31% beat).

Because the alerts fire on every qualifying filing regardless of quality, they
generate notification volume without demonstrated signal. They are therefore
disabled by default as of 2026-12-03.

What is NOT affected:
- Data collection continues (SEC scans, forward-return audits, trade ledgers).
- The curated daily analysis job keeps running; it reads the same ledgers.

Re-enable by setting OPENINSIDER_ALERTS_ENABLED=1 in the environment of the
process that should send notifications.
"""

from __future__ import annotations

import os

ENV_VAR = "OPENINSIDER_ALERTS_ENABLED"

TRUTHY = {"1", "true", "yes", "on"}


def alerts_enabled() -> bool:
    """Return True only when outbound alerts are explicitly re-enabled."""
    return os.environ.get(ENV_VAR, "").strip().lower() in TRUTHY
