"""Shared battle rating and up-tier rules for analytics and exports."""
from __future__ import annotations

import math
from collections.abc import Iterable


REALISTIC_BR_CEILINGS = {"air": 150, "ground": 140}
TIER_BUCKETS = ("big_leader", "small_leader", "small_underdog", "big_underdog")
TIERS_FROM_MAXIMUM = {0: 0, 3: 1, 4: 1, 6: 2, 7: 2, 10: 3}
TIERS_FROM_MINIMUM = {0: 3, 3: 2, 4: 2, 6: 1, 7: 1}


def rating_tick(value, mode: str) -> int | None:
    if not isinstance(value, (int, float)) or not math.isfinite(value):
        return None
    tick = round(value * 10)
    limit = REALISTIC_BR_CEILINGS.get(mode)
    if limit is None:
        return None
    if abs(value * 10 - tick) > 0.001 or not 10 <= tick <= limit or tick % 10 not in (0, 3, 7):
        return None
    return tick


def match_floor(match_tick: int) -> int:
    return max(10, match_tick - 10)


def up_tier(mode: str, squad_tick: int, match_tick: int,
            minimum_tick: int | None, ceiling_tick: int | None = None) -> int | None:
    ceiling = ceiling_tick or REALISTIC_BR_CEILINGS[mode]
    if ceiling - squad_tick < 10:
        # Near the ceiling, compare the squad to the lowest BR in the effective match window.
        if minimum_tick is None:
            return None
        gap = squad_tick - minimum_tick
        return 0 if gap >= 10 else TIERS_FROM_MINIMUM.get(gap)
    return TIERS_FROM_MAXIMUM.get(match_tick - squad_tick)


def rate_bucket(mode: str, squad_tick: int, match_tick: int,
                minimum_tick: int | None, ceiling_tick: int | None = None) -> str | None:
    tier = up_tier(mode, squad_tick, match_tick, minimum_tick, ceiling_tick)
    return TIER_BUCKETS[tier] if tier is not None else None


def session_up_tiers(samples: Iterable[tuple[str, float | None, float | None]],
                     replay_match_br: float | None, ceiling_tick: int | None) -> list[int | None]:
    """Classify player rows in order, using the complete session to find the lower bound."""
    ratings = []
    minima = {}
    for mode, squad_br, saved_match_br in samples:
        squad = rating_tick(squad_br, mode)
        high = rating_tick(replay_match_br if replay_match_br is not None else saved_match_br, mode)
        if squad is None or high is None or not match_floor(high) <= squad <= high:
            ratings.append(None)
            continue
        key = (mode, high)
        minima[key] = min(squad, minima.get(key, squad))
        ratings.append((mode, squad, high))

    tiers = []
    for rating in ratings:
        if rating is None:
            tiers.append(None)
        else:
            mode, squad, high = rating
            tiers.append(up_tier(mode, squad, high, minima[(mode, high)], ceiling_tick))
    return tiers
