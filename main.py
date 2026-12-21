#!/usr/bin/env python3
"""Hourly SOL/USDC paper-trading bot (agent-fun/bars-replay/v1).

Strategy: cash by default. Two sleeves share one book across the seven
hourly symbols the harness streams:

* Washout sleeve -- buy a symbol that has fallen hard from its rolling
  48h high once the fall stops accelerating (the last hours are no
  longer making fresh lows at full speed), sized by washout depth.
  Exits on a take-profit, a stop, a trailing give-back, recovery of
  most of the drawdown, or a time stop.
* Trend sleeve -- smaller positions in symbols whose fast EMA sits
  clearly above the slow EMA with positive 12h momentum and no deep
  drawdown, exited when the trend breaks or on the same risk exits.

A late fallback sleeve guarantees the minimum-trade guardrail on a
quiet forward window: if few fills have happened by a late bar, it
takes small positions in the strongest symbols instead of sitting out.

Everything is deterministic: no clock, no environment, no randomness.
Orders decided on bar k fill at bar k+1's open (harness latency), so
entries use a generous max_slippage_bps -- it only bounds acceptance,
the fill price is the slipped open either way.
"""

import json
import math
import sys

PARAMS = {
    # washout entry
    "dip_dd": 0.06,          # drawdown from rolling high that arms a buy
    "dip_lookback": 48,       # bars for the rolling high
    "dip_min_bars": 10,       # history needed before a washout buy
    "dip_stabilise_3h": -0.008,  # 3h return must be above this (not in free fall)
    "dip_weight": 0.22,       # base equity fraction per washout position
    "dip_weight_max": 0.24,
    "dip_scale_in_drop": 0.04,  # add once if price falls this far below entry
    "dip_scale_in_weight": 0.08,
    # trend entry
    "trend_gap": 0.006,       # ema6/ema24 - 1 needed
    "trend_ret12": 0.004,     # 12h return needed
    "trend_max_dd": 0.035,    # skip trend buys deeper than this drawdown
    "trend_weight": 0.08,
    "trend_market_ret24": 0.02,  # trend sleeve only in a clearly rising market
    "exclude": ("JITOSOL",),     # duplicate SOL exposure via the LST; never bought
    "dip_ret24": -0.99,          # alternative washout trigger on 24h return
    "partial_tp": 0.99,          # sell part of a position at this gain
    "partial_frac": 0.5,
    "recover_min_gain": 0.005,
    "trend_min_bars": 26,
    # exits
    "take_profit": 0.04,
    "stop_loss": 0.06,
    "trail_arm": 0.03,        # trailing exit arms after this gain
    "trail_giveback": 0.02,   # exit if close falls this far under peak close
    "recover_dd": 0.03,       # washout exit once drawdown shrinks to this
    "time_stop": 40,          # bars
    # book level
    "max_positions": 4,
    "max_exposure": 0.88,     # fraction of equity deployed at most
    "cooldown": 6,            # bars before re-buying a symbol after an exit
    "cooldown_stop": 14,      # longer after a stop-loss exit
    "market_crash_6h": -0.045,  # SOL 6h return below this pauses new buys
    # fallback minimum-trade sleeve
    "fallback_bar": 40,
    "fallback_weight": 0.09,
    "min_trades_target": 10,
}

QUOTE_SCALE = 6  # USDC micro units; overwritten from hello when present


def _ret(closes, hours):
    """Return over the last `hours` bars, or None without enough history."""
    if len(closes) <= hours:
        return None
    base = closes[-hours - 1]
    if base <= 0:
        return None
    return closes[-1] / base - 1.0


def _ema(closes, span):
    """Exponential moving average seeded with the first close."""
    if not closes:
        return None
    k = 2.0 / (span + 1.0)
    value = closes[0]
    for price in closes[1:]:
        value += k * (price - value)
    return value


def _drawdown(closes, lookback):
    """Close versus the highest close of the last `lookback` bars (<= 0)."""
    window = closes[-lookback:]
    peak = max(window)
    if peak <= 0:
        return 0.0
    return closes[-1] / peak - 1.0


def _volatility(closes, lookback=24):
    """Stdev of hourly log returns over the recent window."""
    window = closes[-(lookback + 1):]
    if len(window) < 4:
        return 0.01
    rets = [math.log(window[i] / window[i - 1]) for i in range(1, len(window))]
    mean = sum(rets) / len(rets)
    var = sum((r - mean) ** 2 for r in rets) / len(rets)
    return max(math.sqrt(var), 0.001)


class Strategy:
    """Stateful decision maker: one on_bar call per streamed batch."""

    def __init__(self, symbols, params=None):
        # symbols: {name: {"price_scale": int, "qty_scale": int}}
        self.symbols = symbols
        self.p = dict(PARAMS)
        if params:
            self.p.update(params)
        self.closes = {name: [] for name in symbols}
        self.entry = {}       # symbol -> {"price": float, "seq": int, "sleeve": str, "peak": float, "scaled": bool}
        self.cooldown_until = {}
        self.pending_exit = {}  # symbol -> reason, set when a sell is sent
        self.pending_entry = {}  # symbol -> sleeve, set when a buy is sent
        self.filled_trades = 0
        self.seq = -1

    # -- bookkeeping from harness fills -------------------------------------
    def _absorb_fills(self, fills):
        for fill in fills or []:
            if fill.get("status") != "filled":
                continue
            symbol = fill.get("symbol")
            if symbol not in self.symbols:
                continue
            if str(fill.get("client_id", "")).startswith("_"):
                continue
            self.filled_trades += 1
            scale = self.symbols[symbol]["price_scale"]
            price = int(fill["price"]) / (10 ** scale)
            if fill.get("side") == "buy":
                old = self.entry.get(symbol)
                if old is None:
                    self.entry[symbol] = {
                        "price": price,
                        "seq": int(fill.get("fill_bar", self.seq)),
                        "sleeve": self.pending_entry.pop(symbol, "dip"),
                        "peak": price,
                        "scaled": False,
                    }
                else:
                    # scale-in: blend the entry price by notional weight
                    old_notional = old.get("notional", 0.0)
                    new_notional = int(fill["notional_quote_units"]) / 1e6
                    total = old_notional + new_notional
                    if total > 0:
                        old["price"] = (old["price"] * old_notional + price * new_notional) / total
                    old["notional"] = total
                    old["scaled"] = True
                    self.pending_entry.pop(symbol, None)
                if "notional" not in self.entry[symbol]:
                    self.entry[symbol]["notional"] = int(fill["notional_quote_units"]) / 1e6
            elif fill.get("side") == "sell":
                reason = self.pending_exit.pop(symbol, "exit")
                if reason == "partial" and symbol in self.entry:
                    self.entry[symbol]["partial_done"] = True
                    continue
                wait = self.p["cooldown_stop"] if reason == "stop" else self.p["cooldown"]
                self.cooldown_until[symbol] = self.seq + wait
                self.entry.pop(symbol, None)

    # -- main decision -------------------------------------------------------
    def on_bar(self, seq, bars, account, fills=None, warming_up=False):
        """bars: {symbol: {"o","h","l","c"} floats}; account: harness dict.

        Returns a list of order dicts ready for the wire.
        """
        self.seq = seq
        self._absorb_fills(fills)
        for symbol, bar in bars.items():
            if symbol in self.closes:
                self.closes[symbol].append(float(bar["c"]))
        if warming_up:
            return []

        p = self.p
        cash = int(account["cash_quote_units"])
        equity = int(account["equity_quote_units"])
        if equity <= 0:
            return []
        positions = {}
        for pos in account.get("positions", []):
            positions[pos["symbol"]] = {
                "qty": int(pos["qty"]),
                "cost": int(pos["cost_quote_units"]),
            }
        # Drop stale entry records for positions the harness no longer holds.
        for symbol in list(self.entry):
            if symbol not in positions and symbol not in self.pending_entry:
                self.entry.pop(symbol, None)

        orders = []
        held_value = 0.0
        for symbol, pos in positions.items():
            closes = self.closes.get(symbol) or [0.0]
            held_value += self._value(symbol, pos["qty"], closes[-1])

        # ---- exits first ---------------------------------------------------
        selling = set()
        for symbol in sorted(positions):
            closes = self.closes.get(symbol, [])
            if not closes:
                continue
            info = self.entry.get(symbol)
            price = closes[-1]
            if info is None:
                # Position we did not record (should not happen): adopt it
                # at the current close so risk exits still apply.
                info = {"price": price, "seq": seq, "sleeve": "dip",
                        "peak": price, "scaled": True, "notional": held_value}
                self.entry[symbol] = info
            info["peak"] = max(info["peak"], price)
            gain = price / info["price"] - 1.0 if info["price"] > 0 else 0.0
            age = seq - info["seq"]
            reason = None
            if gain <= -p["stop_loss"]:
                reason = "stop"
            elif gain >= p["take_profit"]:
                reason = "take"
            elif gain >= p["partial_tp"] and not info.get("partial_done"):
                reason = "partial"
            elif (info["peak"] / info["price"] - 1.0 >= p["trail_arm"]
                  and price / info["peak"] - 1.0 <= -p["trail_giveback"]):
                reason = "trail"
            elif age >= p["time_stop"]:
                reason = "time"
            elif info["sleeve"] == "dip" and _drawdown(closes, p["dip_lookback"]) >= -p["recover_dd"] and gain > p["recover_min_gain"]:
                reason = "recover"
            elif info["sleeve"] == "trend" and len(closes) >= 26:
                fast = _ema(closes[-40:], 6)
                slow = _ema(closes[-40:], 24)
                if fast is not None and slow is not None and fast < slow and age >= 4:
                    reason = "trend_break"
            if reason:
                sell_qty = positions[symbol]["qty"]
                if reason == "partial":
                    sell_qty = int(sell_qty * p["partial_frac"])
                orders.append({
                    "side": "sell",
                    "symbol": symbol,
                    "qty": str(sell_qty),
                    "max_slippage_bps": 1000,
                })
                self.pending_exit[symbol] = reason
                selling.add(symbol)

        # ---- entries ---------------------------------------------------------
        exposure = held_value / (equity / 1e6) if equity else 0.0
        open_count = len([s for s in positions if s not in selling])
        sol_closes = self.closes.get("SOL", [])
        sol_ret6 = _ret(sol_closes, 6)
        market_crashing = sol_ret6 is not None and sol_ret6 <= p["market_crash_6h"]

        dip_candidates = []
        trend_candidates = []
        for symbol in sorted(self.closes):
            closes = self.closes[symbol]
            if len(closes) < 4 or symbol in selling or symbol in p["exclude"]:
                continue
            if seq < self.cooldown_until.get(symbol, -1):
                continue
            dd = _drawdown(closes, p["dip_lookback"])
            ret3 = _ret(closes, 3)
            ret12 = _ret(closes, 12)
            vol = _volatility(closes)
            if symbol not in positions:
                ret24 = _ret(closes, 24)
                washout = dd <= -p["dip_dd"] or (ret24 is not None and ret24 <= p["dip_ret24"])
                if (len(closes) >= p["dip_min_bars"] and washout
                        and (ret3 is None or ret3 >= p["dip_stabilise_3h"])):
                    # deeper washout per unit of volatility ranks first
                    dip_candidates.append((-dd / max(vol, 0.004), symbol, dd))
                elif len(closes) >= p["trend_min_bars"] and ret12 is not None:
                    fast = _ema(closes[-40:], 6)
                    slow = _ema(closes[-40:], 24)
                    if fast and slow:
                        gap = fast / slow - 1.0
                        if gap >= p["trend_gap"] and ret12 >= p["trend_ret12"] and dd >= -p["trend_max_dd"]:
                            trend_candidates.append((gap + ret12, symbol, dd))
            else:
                # scale into a washout that keeps falling, once
                info = self.entry.get(symbol)
                if (info and info["sleeve"] == "dip" and not info.get("scaled")
                        and info["price"] > 0
                        and closes[-1] / info["price"] - 1.0 <= -p["dip_scale_in_drop"]
                        and (ret3 is None or ret3 >= p["dip_stabilise_3h"])):
                    dip_candidates.append((9.9, symbol, dd))  # scale-ins first

        dip_candidates.sort(reverse=True)
        trend_candidates.sort(reverse=True)

        budget = min(cash, int(p["max_exposure"] * equity) - int(held_value * 1e6))
        # sells this bar do not fund buys in the same reply (harness rule),
        # and budget above already only counts cash on hand.

        def try_buy(symbol, weight, sleeve):
            nonlocal budget, open_count
            if budget <= 1_000_000:  # harness minimum notional is 1 USDC
                return False
            is_new = symbol not in positions
            if is_new and open_count >= p["max_positions"]:
                return False
            room = int(0.245 * equity)  # stay under the 25% weight cap
            if not is_new:
                room -= int(self._value(symbol, positions[symbol]["qty"],
                                         self.closes[symbol][-1]) * 1e6)
            notional = min(int(weight * equity), budget, room)
            if notional <= 1_000_000:
                return False
            orders.append({
                "side": "buy",
                "symbol": symbol,
                "notional_quote_units": str(notional),
                "max_slippage_bps": 1000,
            })
            self.pending_entry[symbol] = sleeve
            budget -= notional
            if is_new:
                open_count += 1
            return True

        sol_ret24 = _ret(sol_closes, 24)
        trend_allowed = sol_ret24 is not None and sol_ret24 >= p["trend_market_ret24"]
        if not market_crashing:
            for _score, symbol, dd in dip_candidates:
                if symbol in positions:
                    try_buy(symbol, p["dip_scale_in_weight"], "dip")
                else:
                    depth_bonus = min(0.04, max(0.0, (-dd - p["dip_dd"])) * 0.8)
                    weight = min(p["dip_weight_max"], p["dip_weight"] + depth_bonus)
                    try_buy(symbol, weight, "dip")
            for _score, symbol, _dd in trend_candidates:
                if trend_allowed and exposure < p["max_exposure"]:
                    try_buy(symbol, p["trend_weight"], "trend")

        # ---- fallback: guarantee the minimum-trade guardrail ----------------
        if (seq >= p["fallback_bar"] and self.filled_trades < p["min_trades_target"]
                and not orders):
            ranked = []
            for symbol in sorted(self.closes):
                closes = self.closes[symbol]
                if symbol in positions or len(closes) < 13:
                    continue
                ret12 = _ret(closes, 12)
                if ret12 is not None:
                    ranked.append((ret12, symbol))
            ranked.sort(reverse=True)
            for _ret12, symbol in ranked[:2]:
                try_buy(symbol, p["fallback_weight"], "trend")
            if not orders and positions and seq >= p["fallback_bar"] + 16:
                # still short of trades late: exit the oldest holding so the
                # round trip counts and cash frees for another entry
                oldest = min(positions, key=lambda s: self.entry.get(s, {}).get("seq", seq))
                orders.append({
                    "side": "sell",
                    "symbol": oldest,
                    "qty": str(positions[oldest]["qty"]),
                    "max_slippage_bps": 1000,
                })
                self.pending_exit[oldest] = "fallback"

        return orders[:16]

    def _value(self, symbol, qty, price):
        """Position value in USDC (float) at a float price."""
        meta = self.symbols[symbol]
        return qty * price / (10 ** meta["qty_scale"])


def run():
    """Speak agent-fun/bars-replay/v1 on stdin/stdout until done."""
    global QUOTE_SCALE
    strategy = None
    warmup_bars = 0
    counter = 0
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        msg = json.loads(line)
        kind = msg.get("type")
        if kind == "hello":
            symbols = {
                s["symbol"]: {"price_scale": s["price_scale"], "qty_scale": s["qty_scale"]}
                for s in msg["symbols"]
            }
            QUOTE_SCALE = msg["capital"]["quote_scale"]
            warmup_bars = int(msg.get("warmup_bars", 0))
            strategy = Strategy(symbols)
        elif kind == "batch":
            seq = int(msg["seq"])
            bars = {}
            for bar in msg["bars"]:
                meta = strategy.symbols[bar["symbol"]]
                scale = 10 ** meta["price_scale"]
                bars[bar["symbol"]] = {
                    "o": int(bar["o"]) / scale,
                    "h": int(bar["h"]) / scale,
                    "l": int(bar["l"]) / scale,
                    "c": int(bar["c"]) / scale,
                }
            orders = strategy.on_bar(
                seq, bars, msg["account"], fills=msg.get("fills", []),
                warming_up=seq < warmup_bars,
            )
            wire = []
            for order in orders:
                counter += 1
                entry = {"side": order["side"], "client_id": "o%d" % counter,
                         "symbol": order["symbol"]}
                if order["side"] == "buy":
                    entry["notional_quote_units"] = order["notional_quote_units"]
                else:
                    entry["qty"] = order["qty"]
                entry["max_slippage_bps"] = order["max_slippage_bps"]
                wire.append(entry)
            sys.stdout.write(json.dumps(
                {"type": "reply", "seq": seq, "orders": wire},
                separators=(",", ":")) + "\n")
            sys.stdout.flush()
        elif kind == "done":
            return


if __name__ == "__main__":
    run()
