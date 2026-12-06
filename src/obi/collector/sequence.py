"""Live sequence checks.

Depth: Binance's rule for USD-M is that each message's `pu` equals the previous message's `u`.
If not, updates were lost (a gap) and the local book is unreliable until a new snapshot.

Trades: each aggTrade covers trade IDs f..l, so the next one should start at l + 1. Binance doesn't document
this as a gap rule, so a jump is only *logged* as a diagnostic (`trade_id_jump`), not treated as a gap.
"""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class Status(Enum):
    FIRST = "first"   # first message after start or reconnect: nothing to compare with
    OK = "ok"
    GAP = "gap"       # messages were lost
    STALE = "stale"   # an old or duplicate message (u not beyond what we've seen)


@dataclass(frozen=True)
class Check:
    status: Status
    expected: int | None = None  # what the link field should have been
    got: int | None = None


class DepthSequence:
    def __init__(self) -> None:
        self.last_u: int | None = None

    def reset(self) -> None:
        """Call on (re)connect: the chain from the old connection can't be continued."""
        self.last_u = None

    def check(self, U: int, u: int, pu: int) -> Check:  # noqa: N803 (Binance field names)
        if self.last_u is None:
            self.last_u = u
            return Check(Status.FIRST)
        if pu == self.last_u:
            self.last_u = u
            return Check(Status.OK)
        if u <= self.last_u:
            return Check(Status.STALE, expected=self.last_u, got=u)  # keep last_u: we've seen further
        expected = self.last_u
        self.last_u = u
        return Check(Status.GAP, expected=expected, got=pu)


class TradeSequence:
    def __init__(self) -> None:
        self.last_trade_id: int | None = None

    def reset(self) -> None:
        self.last_trade_id = None

    def check(self, first_trade_id: int, last_trade_id: int) -> Check:
        if self.last_trade_id is None:
            self.last_trade_id = last_trade_id
            return Check(Status.FIRST)
        if first_trade_id == self.last_trade_id + 1:
            self.last_trade_id = last_trade_id
            return Check(Status.OK)
        if last_trade_id <= self.last_trade_id:
            return Check(Status.STALE, expected=self.last_trade_id + 1, got=first_trade_id)
        expected = self.last_trade_id + 1
        self.last_trade_id = last_trade_id
        return Check(Status.GAP, expected=expected, got=first_trade_id)
