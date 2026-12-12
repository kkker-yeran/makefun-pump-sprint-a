#!/usr/bin/env python3
"""Pump.fun paper-trading bot for the agent-fun/replay/v2 protocol.

Strategy: filtered launch flip with hard risk caps.
  * Every coin is watched from its CreateEvent. In its first few slots the bot
    reads the opening tape: real SOL reserves, how many distinct wallets piled
    in, whether the creator has already sold, and how much has been sold back.
    Launches that look bundled or already dumped are skipped.
  * Qualifying launches get one small buy (aim 0.15 SOL, always within the
    1%-of-real-reserve cap; at most 5 positions and 0.75 SOL total exposure).
  * Exits are fast and mechanical: take profit, stop loss, creator-sell exit,
    net-outflow exit, or a short time limit, whichever comes first. Sells use
    wide slippage so exits always land.
  * Guardrail pacing: the run needs round trips (>=0.01 SOL buy then sell) on
    at least 20 coins. If completed round trips lag a pace line over elapsed
    block time, open tiny 0.012 SOL probe round trips on liquid curves and
    sell them as soon as they land.

Deterministic: no clock, no randomness, no environment reads; iteration only
over insertion-ordered dicts fed by the batch stream. Standard library only.
Wire protocol: NDJSON on stdin (hello, batch..., done), one reply line per
batch on stdout echoing the batch seq.
"""

import json
import sys

LAMPORTS = 1_000_000_000
CURVE_FEE = 0.0125  # protocol + creator fee share taken on each curve trade

# --- entry parameters ---
MIN_AGE = 0            # slots since creation, youngest entry
MAX_AGE = 4            # slots since creation, oldest entry
STAKE_SOL = 0.15 # aim per coin (the 1% reserve cap usually binds lower)
MIN_BUY_SOL = 0.008    # smallest buy worth the tx fee
MIN_RQ_SOL = 8.0 # real SOL reserve band at entry
MAX_RQ_SOL = 30.0
MAX_BUYERS = 4         # distinct non-creator buyers before entry, at most
MIN_BUYERS = 0         # ... and at least
MAX_DEV_BUY_SOL = 2.5  # creator's own buys before entry, at most
MAX_SELL_RATIO = 0.5   # SOL sold back / SOL bought before entry, at most
BUY_SLIP_BPS = 800 
MAX_EXPOSURE_SOL = 0.75 
MAX_MAIN = 5
# --- exit parameters ---
TAKE_PROFIT = 0.25     # exit when close value >= cost * (1 + TAKE_PROFIT)
STOP_LOSS = 0.15       # exit when close value <= cost * (1 - STOP_LOSS)
MAX_HOLD = 6 # slots, hard time limit
FADE_WINDOW = 10       # exit if net flow over this window < -FADE_NET_SOL
FADE_NET_SOL = 0.5
EXIT_ON_DEV_SELL = 1
# Guardrail pacing: aim for TARGET_COINS round trips spread over PACE_SECS of
# block time (the final window is six hours; finish pacing well before it ends).
TARGET_COINS = 26
PACE_SECS = 12_600
PROBE_SOL = 0.012
MAX_PROBES = 1


class Tape:
    __slots__ = ("created", "creator", "trades", "buyers", "dev_buy", "dev_sold",
                 "buy_sol", "sell_sol", "entered")

    def __init__(self):
        self.created = None
        self.creator = None
        self.trades = []  # (slot, is_buy, sol, user)
        self.buyers = set()
        self.dev_buy = 0.0
        self.dev_sold = False
        self.buy_sol = 0.0
        self.sell_sol = 0.0
        self.entered = False


class Held:
    __slots__ = ("opened", "invested", "exiting", "filled")

    def __init__(self, opened, invested):
        self.opened = opened
        self.invested = invested
        self.exiting = False
        self.filled = False


class Bot:
    def __init__(self, hello):
        self.caps = hello["caps"]
        fees = hello["fees"]
        self.tx_sol = (int(fees["base_fee_lamports"]) + int(fees["priority_fee_lamports"])) / LAMPORTS
        self.cash_sol = int(hello["capital"]["lamports"]) / LAMPORTS
        self.positions = {}
        self.curves = {}
        self.pending = {}
        self.tapes = {}
        self.held = {}
        self.probes = {}
        self.round_trips = set()
        self.bought = {}
        self.first_time = None
        self.last_time = None
        self.next_id = 1

    def tape(self, mint):
        t = self.tapes.get(mint)
        if t is None:
            t = Tape()
            self.tapes[mint] = t
        return t

    def curve(self, mint):
        c = self.curves.get(mint)
        if c is None:
            c = {"vq": 0, "vt": 0, "rq": 0, "complete": False, "slot": -1}
            self.curves[mint] = c
        return c

    def apply_batch(self, batch):
        for f in batch["fills"]:
            self.pending.pop(f["client_id"], None)
            if f["status"] == "filled" and not f["client_id"].startswith("_"):
                quote = int(f["quote_lamports"]) / LAMPORTS
                if f["side"] == "buy":
                    if quote > self.bought.get(f["mint"], 0.0):
                        self.bought[f["mint"]] = quote
                elif self.bought.get(f["mint"], 0.0) >= 0.01:
                    self.round_trips.add(f["mint"])
        acct = batch["account"]
        self.cash_sol = int(acct["cash_lamports"]) / LAMPORTS
        self.positions = {
            p["mint"]: (int(p["token_amount"]), int(p["cost_lamports"]) / LAMPORTS)
            for p in acct["positions"]
            if int(p["token_amount"]) > 0
        }
        for m in batch["marks"]:
            c = self.curve(m["mint"])
            if m["slot"] < c["slot"]:
                continue
            c["vq"] = int(m["virtual_quote_reserves"])
            c["vt"] = int(m["virtual_token_reserves"])
            c["rq"] = int(m["real_quote_reserves"])
            c["slot"] = m["slot"]
        traded = []
        seen = set()
        dev_sold_now = set()
        for e in batch["events"]:
            bt = e.get("block_time")
            if bt is not None:
                if self.first_time is None:
                    self.first_time = bt
                if self.last_time is None or bt > self.last_time:
                    self.last_time = bt
            mint = e["mint"]
            kind = e["event"]
            if kind == "CreateEvent":
                t = self.tape(mint)
                t.created = e["slot"]
                t.creator = e.get("creator") or e.get("user")
                c = self.curve(mint)
                c["vq"] = int(e["virtual_quote_reserves"])
                c["vt"] = int(e["virtual_token_reserves"])
                c["rq"] = 0
                c["slot"] = e["slot"]
            elif kind == "TradeEvent":
                c = self.curve(mint)
                c["vq"] = int(e["virtual_quote_reserves"])
                c["vt"] = int(e["virtual_token_reserves"])
                c["rq"] = int(e["real_quote_reserves"])
                c["slot"] = e["slot"]
                t = self.tape(mint)
                sol = int(e["sol_amount"]) / LAMPORTS
                is_buy = bool(e["is_buy"])
                t.trades.append((e["slot"], is_buy, sol, e["user"]))
                if is_buy:
                    t.buy_sol += sol
                    if e["user"] == t.creator:
                        t.dev_buy += sol
                    else:
                        t.buyers.add(e["user"])
                else:
                    t.sell_sol += sol
                    if e["user"] == t.creator:
                        t.dev_sold = True
                        dev_sold_now.add(mint)
                if mint not in seen:
                    seen.add(mint)
                    traded.append(mint)
            else:
                self.curve(mint)["complete"] = True
        keep_from = batch["slot"] - FADE_WINDOW - 5
        for mint in traded:
            t = self.tapes[mint]
            cut = 0
            while cut < len(t.trades) and t.trades[cut][0] <= keep_from:
                cut += 1
            if cut:
                del t.trades[:cut]
        return traded, dev_sold_now

    def free_cash(self):
        free = self.cash_sol
        for side, _mint, quote in self.pending.values():
            free -= self.tx_sol
            if side == "buy":
                free -= quote
        return free

    def committed(self):
        mints = set(self.positions)
        for side, mint, _q in self.pending.values():
            if side == "buy":
                mints.add(mint)
        return len(mints)

    def max_buy_sol(self, mint):
        c = self.curves.get(mint)
        if c is None or c["complete"]:
            return 0.0
        return c["rq"] * self.caps["max_order_bps_of_real_reserve"] / 10_000 / LAMPORTS

    def flow(self, tape, now, window):
        net = 0.0
        for slot, is_buy, sol, _user in reversed(tape.trades):
            if slot <= now - window:
                break
            net += sol if is_buy else -sol
        return net

    def close_value(self, mint):
        pos = self.positions.get(mint)
        c = self.curves.get(mint)
        if pos is None or c is None or not c["vt"]:
            return 0.0
        tokens = pos[0]
        gross = tokens * c["vq"] / (c["vt"] + tokens) / LAMPORTS
        return gross * (1 - CURVE_FEE) - self.tx_sol

    def entry_ok(self, tape, now, rq_sol):
        if tape.created is None or tape.entered:
            return False
        age = now - tape.created
        if age < MIN_AGE or age > MAX_AGE:
            return False
        if rq_sol < MIN_RQ_SOL or rq_sol > MAX_RQ_SOL:
            return False
        if tape.dev_sold or tape.dev_buy > MAX_DEV_BUY_SOL:
            return False
        if len(tape.buyers) > MAX_BUYERS or len(tape.buyers) < MIN_BUYERS:
            return False
        if tape.buy_sol > 0 and tape.sell_sol / tape.buy_sol > MAX_SELL_RATIO:
            return False
        return True

    def on_batch(self, batch):
        now = batch["slot"]
        traded, dev_sold_now = self.apply_batch(batch)
        orders = []
        cap = self.caps["max_orders_per_batch"]
        pending_mints = {}
        sell_pending = set()
        for side, mint, _q in self.pending.values():
            pending_mints[mint] = pending_mints.get(mint, 0) + 1
            if side == "sell":
                sell_pending.add(mint)

        def send(order, quote_sol=0.0):
            # Defence in depth at the point of ordering (strategy
            # parameters unchanged): a buy may never push the book past
            # the position-count ceiling (protocol cap, and at most
            # MAX_MAIN mains + MAX_PROBES probes) or the total-exposure
            # ceiling (MAX_EXPOSURE_SOL plus the probe allowance).
            # Sells are never blocked, so exits always land.
            if order["side"] == "buy":
                book = set(self.positions) | set(self.held) | set(self.probes)
                per_mint = {}
                for mint, (_tokens, cost) in self.positions.items():
                    per_mint[mint] = max(per_mint.get(mint, 0.0), cost)
                for mint, h in self.held.items():
                    per_mint[mint] = max(per_mint.get(mint, 0.0), h.invested)
                for side, mint, quote in self.pending.values():
                    if side == "buy":
                        book.add(mint)
                        per_mint[mint] = max(per_mint.get(mint, 0.0), quote)
                count_cap = min(self.caps.get("max_open_positions",
                                              MAX_MAIN + MAX_PROBES),
                                MAX_MAIN + MAX_PROBES)
                if order["mint"] not in book and len(book) >= count_cap:
                    return False
                exposure_cap = MAX_EXPOSURE_SOL + MAX_PROBES * PROBE_SOL
                if sum(per_mint.values()) + quote_sol > exposure_cap + 1e-9:
                    return False
            cid = "o%d" % self.next_id
            self.next_id += 1
            amount_key = "quote_lamports" if order["side"] == "buy" else "token_amount"
            order = {"side": order["side"], "client_id": cid, "mint": order["mint"],
                     amount_key: order[amount_key],
                     "max_slippage_bps": order["max_slippage_bps"]}
            orders.append(order)
            self.pending[cid] = (order["side"], order["mint"], quote_sol)
            pending_mints[order["mint"]] = pending_mints.get(order["mint"], 0) + 1
            if order["side"] == "sell":
                sell_pending.add(order["mint"])
            return True

        # 1) Exits.
        for mint in list(self.held):
            h = self.held[mint]
            pos = self.positions.get(mint)
            if pos is None:
                if mint not in pending_mints:
                    del self.held[mint]
                continue
            h.filled = True
            c = self.curves.get(mint)
            if c is None or c["complete"]:
                continue
            value = self.close_value(mint)
            cost = pos[1]
            exit_now = h.exiting
            if not exit_now and value >= cost * (1 + TAKE_PROFIT):
                exit_now = True
            if not exit_now and value <= cost * (1 - STOP_LOSS):
                exit_now = True
            if not exit_now and EXIT_ON_DEV_SELL and mint in dev_sold_now:
                exit_now = True
            if not exit_now and self.flow(self.tape(mint), now, FADE_WINDOW) < -FADE_NET_SOL:
                exit_now = True
            if not exit_now and now - h.opened >= MAX_HOLD:
                exit_now = True
            if not exit_now:
                continue
            h.exiting = True
            if mint in sell_pending or len(orders) >= cap:
                continue
            send({"side": "sell", "mint": mint, "token_amount": str(pos[0]),
                  "max_slippage_bps": 10_000})

        # 2) Probe exits.
        for mint in list(self.probes):
            pos = self.positions.get(mint)
            if pos is None:
                if mint not in pending_mints:
                    del self.probes[mint]
                continue
            c = self.curves.get(mint)
            if c is None or c["complete"] or mint in pending_mints:
                continue
            if len(orders) >= cap:
                break
            send({"side": "sell", "mint": mint, "token_amount": str(pos[0]),
                  "max_slippage_bps": 10_000})
            self.probes[mint] = True

        # 3) Launch entries.
        free = self.free_cash()
        slots_left = self.caps["max_open_positions"] - self.committed()
        main_left = MAX_MAIN - len(self.held)
        exposure = 0.0
        for mint, h in self.held.items():
            cost = self.positions.get(mint, (0, 0.0))[1]
            exposure += max(h.invested, cost)
        for mint in traded:
            if len(orders) >= cap or slots_left <= 0 or main_left <= 0:
                break
            c = self.curves.get(mint)
            if c is None or c["complete"] or not c["vt"]:
                continue
            if mint in pending_mints or mint in self.probes or mint in self.held:
                continue
            t = self.tapes[mint]
            rq_sol = c["rq"] / LAMPORTS
            if not self.entry_ok(t, now, rq_sol):
                continue
            amount = min(self.max_buy_sol(mint), STAKE_SOL, MAX_EXPOSURE_SOL - exposure)
            if amount > free - self.tx_sol:
                amount = free - self.tx_sol
            if amount < MIN_BUY_SOL:
                continue
            lamports = int(amount * LAMPORTS)
            if not send({"side": "buy", "mint": mint,
                         "quote_lamports": str(lamports),
                         "max_slippage_bps": BUY_SLIP_BPS}, lamports / LAMPORTS):
                continue
            t.entered = True
            self.held[mint] = Held(now, lamports / LAMPORTS)
            free -= lamports / LAMPORTS + self.tx_sol
            exposure += lamports / LAMPORTS
            slots_left -= 1
            main_left -= 1

        # 4) Guardrail pacing probes.
        if (len(self.probes) < MAX_PROBES and slots_left > 0
                and self.first_time is not None and self.last_time is not None):
            pace = min(1.0, (self.last_time - self.first_time) / PACE_SECS)
            done = len(self.round_trips) + len(self.probes)
            if done < TARGET_COINS * pace:
                min_rq = PROBE_SOL * 10_000 / self.caps["max_order_bps_of_real_reserve"]
                for mint in traded:
                    if len(orders) >= cap or len(self.probes) >= MAX_PROBES:
                        break
                    if mint in self.held or mint in self.probes or mint in pending_mints:
                        continue
                    if mint in self.round_trips or mint in self.positions:
                        continue
                    c = self.curves.get(mint)
                    if c is None or c["complete"]:
                        continue
                    if c["rq"] / LAMPORTS < min_rq * 1.5:
                        continue
                    if free < PROBE_SOL + 2 * self.tx_sol:
                        break
                    lamports = int(PROBE_SOL * LAMPORTS)
                    if not send({"side": "buy", "mint": mint,
                                 "quote_lamports": str(lamports),
                                 "max_slippage_bps": BUY_SLIP_BPS}, PROBE_SOL):
                        break
                    self.probes[mint] = False
                    free -= PROBE_SOL + self.tx_sol
                    slots_left -= 1
        return orders


def main():
    bot = None
    out = sys.stdout
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            continue
        if not isinstance(msg, dict):
            continue
        kind = msg.get("type")
        if kind == "hello":
            bot = Bot(msg)
        elif kind == "batch":
            # A batch arriving before hello gets an empty-orders reply
            # (echoing its seq) instead of crashing or staying silent.
            orders = bot.on_batch(msg) if bot is not None else []
            out.write(json.dumps({"type": "reply", "seq": msg.get("seq", 0),
                                  "orders": orders},
                                 separators=(",", ":")) + "\n")
            out.flush()
        elif kind == "done":
            break


if __name__ == "__main__":
    main()
