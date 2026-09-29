import asyncio
import uuid
from typing import Awaitable, Callable, Dict, List, Optional, Tuple

from core.alerting import send_alert
from core.exceptions import OrderNotFoundError
from core.logging import setup_logger
from core.models.enums import ExitReason
from execution.brokers.base import BrokerClient
from risk.emergency_events import step

logger = setup_logger("KillSwitch")

ProgressReporter = Callable[[List[dict]], Awaitable[None]]


def _position_amount(p: dict) -> float:
    return float(p.get("positionAmt", p.get("size", 0)) or 0)


def _is_entry_order(order: dict) -> bool:
    """
    An order that can open or add to a position. Only orders explicitly
    marked not-reduce-only count: every protective and closing order this app
    places is reduce-only, and an order whose flag can't be read is left
    alone rather than risk cancelling someone's stop.
    """
    flag = order.get("reduceOnly", order.get("reduce_only"))
    close_position = str(order.get("closePosition", "false")).lower() == "true"
    return flag is not None and str(flag).lower() == "false" and not close_position


class EmergencyKillSwitch:
    """
    The global entry block and the two emergency actions behind the
    dashboard's Emergency Stop:

    - halt(): stop new entries. Blocks them (is_active, which RiskManager
      checks) and cancels entry orders that haven't filled. Open positions and
      their take-profit/stop-loss orders are left alone.
    - close_all(): halt, then close every position Binance reports -- tracked
      or not -- at market, retrying until Binance shows the account flat.
      Protective orders are only cancelled once that's confirmed (a close's
      own fill cancels its siblings; a final sweep catches the rest), so a
      failed close never leaves a position without them.

    Both return the step outcomes the dashboard banner shows. The trading
    engine runs them for requests in emergency_events
    (risk/emergency_events.py); the API and the drawdown monitor only ever
    write requests.
    """

    CANCEL_ATTEMPTS = 3
    CANCEL_RETRY_SECONDS = 3.0
    CLOSE_ROUNDS = 60             # x CLOSE_ROUND_SECONDS = 3 minutes of retrying
    CLOSE_ROUND_SECONDS = 3.0

    def __init__(self, rest_client: BrokerClient):
        self.client = rest_client
        self.is_active = False
        self._order_manager = None  # attached post-construction; see attach_order_manager

    def attach_order_manager(self, order_manager) -> None:
        """
        Late-bound to break the constructor cycle EmergencyKillSwitch ->
        OrderManager -> RiskManager -> EmergencyKillSwitch. Must be called
        during engine startup: closing positions goes through OrderManager.
        """
        self._order_manager = order_manager

    def reset(self) -> None:
        """Lifts the entry block."""
        logger.warning("Entry block lifted -- new entries allowed.")
        self.is_active = False

    # ------------------------------------------------------------------
    # Halt
    # ------------------------------------------------------------------
    async def halt(self) -> List[dict]:
        self.is_active = True
        logger.critical("[EMERGENCY] New entries stopped.")
        steps = [step("entries_blocked", "ok", "New entries blocked")]

        cancelled, failed = await self._cancel_entry_orders()
        if failed:
            steps.append(step("entry_orders", "warn",
                              f"{len(failed)} entry order(s) couldn't be cancelled ({', '.join(sorted(failed))})"))
            await send_alert("Emergency Stop: entry orders still open",
                             f"Couldn't cancel {len(failed)} unfilled entry order(s) for {', '.join(sorted(failed))}. Cancel them on Binance.")
        elif cancelled:
            steps.append(step("entry_orders", "ok", f"{cancelled} unfilled entry order(s) cancelled"))
        else:
            steps.append(step("entry_orders", "ok", "No unfilled entry orders"))
        return steps

    async def _cancel_entry_orders(self) -> Tuple[int, set]:
        """Cancels every non-reduce-only order on the broker, retrying failures.
        Returns (cancelled count, symbols still holding one)."""
        cancelled = 0
        failed: Dict[str, str] = {}
        for attempt in range(self.CANCEL_ATTEMPTS):
            try:
                orders = [o for o in await self.client.get_open_orders() if _is_entry_order(o)]
            except Exception as e:
                logger.error(f"[EMERGENCY] Couldn't list open orders (attempt {attempt + 1}): {e}")
                failed = {"(order list unavailable)": ""}
                await asyncio.sleep(self.CANCEL_RETRY_SECONDS)
                continue
            failed = {}
            for o in orders:
                symbol, client_order_id = o.get("symbol"), o.get("clientOrderId") or o.get("client_order_id")
                if await self._cancel(symbol, client_order_id, "entry order cancelled by emergency stop"):
                    cancelled += 1
                else:
                    failed[symbol] = client_order_id
            if not failed:
                break
            await asyncio.sleep(self.CANCEL_RETRY_SECONDS)
        return cancelled, set(failed)

    async def _cancel(self, symbol: str, client_order_id: Optional[str], context: str) -> bool:
        if not client_order_id:
            return False
        try:
            await self.client.cancel_order(symbol, client_order_id)
        except OrderNotFoundError:
            pass  # already gone -- nothing left to cancel
        except Exception as e:
            logger.error(f"[EMERGENCY] Couldn't cancel {client_order_id} ({symbol}): {e}")
            return False
        if self._order_manager is not None:
            await self._order_manager.mark_cancelled(client_order_id, context)
        return True

    # ------------------------------------------------------------------
    # Close all
    # ------------------------------------------------------------------
    async def close_all(self, report: Optional[ProgressReporter] = None) -> Tuple[List[dict], bool]:
        """Returns (steps, every position confirmed flat)."""
        steps = await self.halt()
        logger.critical("[EMERGENCY] Closing every open position.")
        started_with: set = set()
        attempts: Dict[str, int] = {}
        remaining: Dict[str, float] = {}

        for round_no in range(self.CLOSE_ROUNDS):
            try:
                remaining = await self._broker_positions()
            except Exception as e:
                logger.error(f"[EMERGENCY] Couldn't read positions from the broker: {e}")
                await self._report(report, steps + [step("close", "running", "Waiting for Binance to report positions...")])
                await asyncio.sleep(self.CLOSE_ROUND_SECONDS)
                continue
            if round_no == 0:
                started_with = set(remaining)
            else:
                started_with |= set(remaining)
            if not remaining:
                break

            tracked = {snap.symbol: snap for snap in self._order_manager.position_store.all_open()} if self._order_manager else {}
            for symbol, qty in remaining.items():
                attempts[symbol] = attempts.get(symbol, 0) + 1
                try:
                    snap = tracked.get(symbol)
                    if snap is not None:
                        await self._order_manager._flatten_position(snap, ExitReason.KILL_SWITCH, keep_protection=True)
                    else:
                        await self.close_untracked_position(symbol, qty)
                except Exception as e:
                    logger.error(f"[EMERGENCY] Close attempt {attempts[symbol]} for {symbol} failed: {e}")

            closed = len(started_with) - len(remaining)
            retrying = [s for s in remaining if attempts[s] > 1]
            progress = [step("close", "running", f"{closed} of {len(started_with)} closed")]
            if retrying:
                progress.append(step("retrying", "warn",
                                     f"{', '.join(sorted(retrying))}: retrying (attempt {max(attempts[s] for s in retrying)})"))
            await self._report(report, steps + progress)
            await asyncio.sleep(self.CLOSE_ROUND_SECONDS)
        else:
            remaining = await self._broker_positions_or(remaining)

        total = len(started_with)
        if remaining:
            symbols = ", ".join(sorted(remaining))
            steps.append(step("close", "fail",
                              f"{len(remaining)} of {total} position(s) still open after "
                              f"{int(self.CLOSE_ROUNDS * self.CLOSE_ROUND_SECONDS / 60)} min: {symbols}. Close them on Binance."))
            await send_alert("Emergency close-all INCOMPLETE",
                             f"{len(remaining)} position(s) still open after retrying: {symbols}. Close them on Binance now.")
            return steps, False

        steps.append(step("close", "ok", f"All {total} position(s) closed" if total else "No open positions"))
        leftovers, leftover_failures = await self._cancel_leftover_orders(started_with)
        if leftover_failures:
            steps.append(step("leftovers", "warn", f"{leftover_failures} leftover order(s) couldn't be cancelled"))
        elif leftovers:
            steps.append(step("leftovers", "ok", f"{leftovers} leftover order(s) cancelled"))
        await send_alert("Emergency close-all complete", f"All {total} position(s) closed; new entries stay blocked.")
        return steps, True

    async def _broker_positions(self) -> Dict[str, float]:
        return {p["symbol"]: _position_amount(p) for p in await self.client.get_positions() if abs(_position_amount(p)) > 0}

    async def _broker_positions_or(self, fallback: Dict[str, float]) -> Dict[str, float]:
        try:
            return await self._broker_positions()
        except Exception:
            return fallback

    async def close_untracked_position(self, symbol: str, qty: float) -> None:
        """A position Binance holds that the bot has no record of -- closed with
        a plain reduce-only market order (nothing to book it against). Used by
        close_all and by the dashboard's per-position "Close at market"."""
        side = "SELL" if qty > 0 else "BUY"
        client_order_id = f"NXS_KILL_{uuid.uuid4().hex[:20]}"
        logger.critical(f"[EMERGENCY] Closing untracked {symbol} position ({qty}) with {client_order_id}.")
        await self.client.place_order(
            symbol=symbol, side=side, order_type="MARKET", quantity=abs(qty),
            client_order_id=client_order_id, reduce_only=True,
        )

    async def _cancel_leftover_orders(self, symbols: set) -> Tuple[int, int]:
        """Everything still resting on symbols that are now flat -- orphaned
        take-profits/stop-losses that would otherwise act on a future position."""
        if not symbols:
            return 0, 0
        try:
            orders = [o for o in await self.client.get_open_orders() if o.get("symbol") in symbols]
        except Exception as e:
            logger.error(f"[EMERGENCY] Couldn't list leftover orders: {e}")
            return 0, 1
        done = failed = 0
        for o in orders:
            if await self._cancel(o.get("symbol"), o.get("clientOrderId") or o.get("client_order_id"),
                                  "leftover order cancelled after emergency close-all"):
                done += 1
            else:
                failed += 1
        return done, failed

    @staticmethod
    async def _report(report: Optional[ProgressReporter], steps: List[dict]) -> None:
        if report is None:
            return
        try:
            await report(steps)
        except Exception as e:
            logger.warning(f"[EMERGENCY] Couldn't record progress: {e}")
