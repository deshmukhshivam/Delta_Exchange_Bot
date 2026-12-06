"""
Sample: event-driven exit-order completion manager.

DRY-RUN REFERENCE ONLY:
- Does not connect to Delta Exchange.
- Does not place, modify, or cancel real orders.
- Verify Delta's exact modify-order API, tick size, price bands, and order
  state semantics before connecting a live execution adapter.

Integration:
    Existing Trade Monitor -> normalized order/quote snapshots
                           -> ExitExecutionManager.process_update(...)
                           -> existing execution adapter.modify_order(...)

SELL exit uses best bid; BUY exit uses best ask.
LTP fallback is disabled by default because LTP is not an executable quote.
Call process_update on fresh quote/order/REST updates; no tight polling loop.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from enum import Enum
from typing import Awaitable, Callable, Optional, Protocol

logger = logging.getLogger("exit_execution_manager")


class ExitSide(str, Enum):
    SELL = "sell"  # Close a long option position
    BUY = "buy"    # Close a short option position


class ExitKind(str, Enum):
    STOP_LOSS = "stop_loss"
    TARGET = "target"


class OrderState(str, Enum):
    PENDING = "pending"
    OPEN = "open"
    PARTIALLY_FILLED = "partially_filled"
    FILLED = "filled"
    CLOSED = "closed"
    CANCELLED = "cancelled"
    REJECTED = "rejected"


@dataclass(frozen=True)
class Quote:
    bid: Optional[Decimal]
    ask: Optional[Decimal]
    ltp: Optional[Decimal]
    received_monotonic: float

    @property
    def age_seconds(self) -> float:
        return max(0.0, time.monotonic() - self.received_monotonic)


@dataclass(frozen=True)
class ExitOrder:
    order_id: str
    symbol: str
    side: ExitSide
    kind: ExitKind
    state: OrderState
    trigger_confirmed: bool
    current_limit_price: Decimal
    remaining_quantity: Decimal
    position_quantity: Decimal


@dataclass(frozen=True)
class PricePolicy:
    tick_size: Decimal
    aggression_ticks: int = 0
    max_quote_age_seconds: float = 1.0
    min_seconds_between_modifications: float = 0.25
    max_modification_attempts: int = 20

    # Hard slippage boundaries:
    # SELL candidate must be >= minimum_sell_price.
    # BUY candidate must be <= maximum_buy_price.
    minimum_sell_price: Optional[Decimal] = None
    maximum_buy_price: Optional[Decimal] = None

    # Disabled by default: LTP is not guaranteed executable.
    allow_ltp_fallback: bool = False


@dataclass(frozen=True)
class ModifyResult:
    accepted: bool
    message: str = ""


ModifyCallback = Callable[
    [str, Decimal, Decimal], Awaitable[ModifyResult]
]


def round_to_tick(price: Decimal, tick: Decimal, side: ExitSide) -> Decimal:
    if tick <= 0:
        raise ValueError("tick_size must be positive")
    rounding = ROUND_FLOOR if side == ExitSide.SELL else ROUND_CEILING
    return (price / tick).to_integral_value(rounding=rounding) * tick


class ExitExecutionManager:
    """Modifies only an already-triggered existing exit order's limit price."""

    ACTIVE_STATES = {
        OrderState.PENDING,
        OrderState.OPEN,
        OrderState.PARTIALLY_FILLED,
    }

    def __init__(self, modify_order: ModifyCallback, policy: PricePolicy):
        if policy.tick_size <= 0:
            raise ValueError("tick_size must be positive")
        if policy.aggression_ticks < 0:
            raise ValueError("aggression_ticks cannot be negative")
        self.modify_order = modify_order
        self.policy = policy
        self._locks: dict[str, asyncio.Lock] = {}
        self._last_attempt: dict[str, float] = {}
        self._attempts: dict[str, int] = {}
        self._last_requested_price: dict[str, Decimal] = {}

    def _lock_for(self, order_id: str) -> asyncio.Lock:
        if order_id not in self._locks:
            self._locks[order_id] = asyncio.Lock()
        return self._locks[order_id]

    def _candidate_price(self, order: ExitOrder, quote: Quote) -> Optional[Decimal]:
        if quote.age_seconds > self.policy.max_quote_age_seconds:
            logger.warning("Stale quote for order %s: %.3fs",
                           order.order_id, quote.age_seconds)
            return None

        if order.side == ExitSide.SELL:
            if quote.bid is not None and quote.bid > 0:
                raw = quote.bid - self.policy.tick_size * self.policy.aggression_ticks
            elif self.policy.allow_ltp_fallback and quote.ltp is not None and quote.ltp > 0:
                raw = quote.ltp - self.policy.tick_size * max(1, self.policy.aggression_ticks)
            else:
                return None

            candidate = round_to_tick(raw, self.policy.tick_size, ExitSide.SELL)
            # A lower sell limit is more marketable.
            if candidate >= order.current_limit_price:
                return None
            if (self.policy.minimum_sell_price is not None
                    and candidate < self.policy.minimum_sell_price):
                logger.error("Sell price floor would be breached for %s", order.order_id)
                return None

        else:
            if quote.ask is not None and quote.ask > 0:
                raw = quote.ask + self.policy.tick_size * self.policy.aggression_ticks
            elif self.policy.allow_ltp_fallback and quote.ltp is not None and quote.ltp > 0:
                raw = quote.ltp + self.policy.tick_size * max(1, self.policy.aggression_ticks)
            else:
                return None

            candidate = round_to_tick(raw, self.policy.tick_size, ExitSide.BUY)
            # A higher buy limit is more marketable.
            if candidate <= order.current_limit_price:
                return None
            if (self.policy.maximum_buy_price is not None
                    and candidate > self.policy.maximum_buy_price):
                logger.error("Buy price ceiling would be breached for %s", order.order_id)
                return None

        return candidate

    async def process_update(self, order: ExitOrder, quote: Quote) -> str:
        """
        Call on trigger confirmation and subsequent fresh quote/order/REST
        updates. The caller must pass the latest exchange order and position
        state each time; do not reuse stale order quantities or statuses.
        """
        if not order.trigger_confirmed:
            return "ignored: broker trigger not confirmed"
        if order.state not in self.ACTIVE_STATES:
            return f"ignored: order state is {order.state.value}"
        if order.position_quantity <= 0:
            return "stopped: exchange position is flat"
        if order.remaining_quantity <= 0:
            return "stopped: no remaining order quantity"

        async with self._lock_for(order.order_id):
            now = time.monotonic()
            if now - self._last_attempt.get(order.order_id, 0.0) < (
                self.policy.min_seconds_between_modifications
            ):
                return "deferred: modification rate limit"

            attempts = self._attempts.get(order.order_id, 0)
            if attempts >= self.policy.max_modification_attempts:
                return "stopped: modification attempt limit reached"

            candidate = self._candidate_price(order, quote)
            if candidate is None:
                return "no modification: no safe, more-marketable price"
            if self._last_requested_price.get(order.order_id) == candidate:
                return "no modification: same price already requested"

            # Reserve the attempt before awaiting the adapter to block duplicate
            # concurrent requests. Reconcile ambiguous/rejected responses first.
            self._last_attempt[order.order_id] = now
            self._attempts[order.order_id] = attempts + 1
            self._last_requested_price[order.order_id] = candidate

            logger.info(
                "EXIT_MODIFY_REQUEST | order_id=%s | kind=%s | side=%s | "
                "old_limit=%s | new_limit=%s | remaining_qty=%s",
                order.order_id, order.kind.value, order.side.value,
                order.current_limit_price, candidate, order.remaining_quantity,
            )

            try:
                result = await self.modify_order(
                    order.order_id, candidate, order.remaining_quantity
                )
            except Exception:
                logger.exception(
                    "Ambiguous modify response for %s; REST reconcile before retry",
                    order.order_id,
                )
                return "ambiguous: REST reconciliation required"

            if not result.accepted:
                logger.warning("Modify rejected for %s: %s",
                               order.order_id, result.message)
                return "rejected: reconcile order state before retry"

            return "accepted: wait for exchange update/reconciliation"


# ---------------------------- DRY-RUN DEMO ----------------------------

class DryRunAdapter:
    async def modify_order(
        self, order_id: str, new_limit_price: Decimal, remaining_quantity: Decimal
    ) -> ModifyResult:
        print(
            f"[DRY RUN] Would modify existing order {order_id}: "
            f"limit={new_limit_price}, remaining_qty={remaining_quantity}"
        )
        return ModifyResult(accepted=True, message="simulation only")


async def demo() -> None:
    adapter = DryRunAdapter()
    policy = PricePolicy(
        tick_size=Decimal("0.5"),  # EXAMPLE ONLY; use actual product tick size
        aggression_ticks=0,
        minimum_sell_price=Decimal("500"),  # EXAMPLE ONLY; define risk boundary
        allow_ltp_fallback=False,
    )
    manager = ExitExecutionManager(adapter.modify_order, policy)

    order = ExitOrder(
        order_id="DEMO-STOP-ORDER",
        symbol="EXAMPLE-BTC-OPTION",
        side=ExitSide.SELL,
        kind=ExitKind.STOP_LOSS,
        state=OrderState.PENDING,
        trigger_confirmed=True,
        current_limit_price=Decimal("621"),
        remaining_quantity=Decimal("1"),
        position_quantity=Decimal("1"),
    )
    quote = Quote(
        bid=Decimal("620"),
        ask=Decimal("622"),
        ltp=Decimal("621"),
        received_monotonic=time.monotonic(),
    )
    print("Outcome:", await manager.process_update(order, quote))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(demo())