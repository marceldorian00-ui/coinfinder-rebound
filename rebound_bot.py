"""Coin-Finder Rebound-Bot (Service #2) - Dev-Dump -> CTO V-Rebound paper trader.

Standalone Railway service. Watches fresh pump.fun launches via PumpPortal, detects when the
dev dumps the bag and the community rebounds the chart, paper-trades the rebound, and reports
every event + a 30s heartbeat to the main Coin-Finder dashboard (/api/rebound-event).
Dependencies: websocket-client, requests. Telegram: sendMessage ONLY (never getUpdates).
"""

from __future__ import annotations

import hmac
import json
import logging
import os
import queue
import threading
import time
from collections import deque
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable
from zoneinfo import ZoneInfo

import requests
from requests.adapters import HTTPAdapter

try:
    import websocket  # websocket-client
except Exception:  # pragma: no cover
    websocket = None  # type: ignore[assignment]

logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("rebound")
VIENNA = ZoneInfo("Europe/Vienna")
PUMPPORTAL_WS = os.environ.get("PUMPPORTAL_WS", "wss://pumpportal.fun/api/data")


def env_f(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, "").strip() or default)
    except ValueError:
        return default


def env_s(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


class Config:
    def __init__(self) -> None:
        self.min_peak_mc = env_f("MIN_PEAK_MC_USD", 5000)
        self.dev_dump_pct = env_f("DEV_DUMP_MIN_SELL_PCT", 70)
        self.dev_dump_sol = env_f("DEV_DUMP_MIN_SOL", 0.5)
        self.min_drop_pct = env_f("MIN_DROP_FROM_PEAK_PCT", 40)
        self.bounce_pct = env_f("REBOUND_MIN_BOUNCE_PCT", 35)
        self.min_buyers = int(env_f("REBOUND_MIN_UNIQUE_BUYERS", 8))
        self.min_avg_usd = env_f("REBOUND_MIN_AVG_TRADE_USD", 35)
        self.micro_usd = env_f("REBOUND_MICRO_BUY_USD", 25)
        self.micro_share = env_f("REBOUND_MICRO_FARM_SHARE_PCT", 80)
        self.min_top10 = env_f("REBOUND_MIN_TOP10_PCT", 8.0)
        self.min_biggest = env_f("REBOUND_MIN_BIGGEST_HOLDER_PCT", 1.0)
        self.max_mc = env_f("REBOUND_MAX_MC_USD", 16000)
        self.window = env_f("REBOUND_WINDOW_SECONDS", 180)
        self.max_buys = int(env_f("REBOUND_MAX_BUYS_PER_COIN", 1))
        self.max_tracked = int(env_f("MAX_TRACKED_MINTS", 150))
        self.max_track_min = env_f("MAX_TRACK_MINUTES", 15)
        self.mode = env_s("TRADE_MODE", "paper").lower()
        self.amount = env_f("TRADE_AMOUNT_SOL", 1.0)
        self.start_sol = env_f("PAPER_START_SOL", 10.0)
        self.daily_loss = env_f("DAILY_LOSS_LIMIT_SOL", 0.5)
        self.sl_pct = env_f("STOP_LOSS_PCT", 25)
        self.trail_act = env_f("TRAILING_ACTIVATE_PCT", 25)
        self.trail_drop = env_f("TRAILING_DROP_PCT", 15)
        self.focus = int(env_f("FOCUS_MODE", 1))
        self.sol_fallback = env_f("SOL_USD_FALLBACK", 180.0)
        self.rpc = env_s("SOLANA_RPC_URL")
        self.main_url = env_s("MAIN_BOT_URL").rstrip("/")
        self.approved_url = env_s("APPROVED_BOT_URL").rstrip("/")
        self.bridge_secret = env_s("BRIDGE_SECRET")
        self.tg_token = env_s("TELEGRAM_BOT_TOKEN")
        self.tg_chat = env_s("TELEGRAM_CHAT_ID")
        self.port = int(env_f("PORT", 8080))
        self.heartbeat = env_f("HEARTBEAT_SECONDS", 30)


def state_path() -> str:
    explicit = env_s("STATE_FILE")
    if explicit:
        return explicit
    return "/data/rebound_state.json" if os.path.isdir("/data") and os.access("/data", os.W_OK) else "/tmp/rebound_state.json"


# ----------------------------------------------------------------- outbound (bridge + telegram)
class Outbound:
    """Async, non-blocking delivery of bridge events and Telegram messages (sendMessage only)."""

    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.q: queue.Queue[tuple[str, dict[str, Any]]] = queue.Queue(maxsize=500)
        self.sent = 0
        self.failed = 0
        self.last_ok_ts = 0.0
        threading.Thread(target=self._run, name="outbound", daemon=True).start()

    def bridge(self, payload: dict[str, Any]) -> None:
        if self.cfg.main_url:
            self._put(("bridge", payload))

    def telegram(self, text: str) -> None:
        if self.cfg.tg_token and self.cfg.tg_chat:
            self._put(("tg", {"text": text}))

    def _put(self, item: tuple[str, dict[str, Any]]) -> None:
        try:
            self.q.put_nowait(item)
        except queue.Full:
            self.failed += 1

    def drain(self, timeout: float = 5.0) -> None:
        end = time.time() + timeout
        while self.q.unfinished_tasks and time.time() < end:
            time.sleep(0.05)

    def _run(self) -> None:
        while True:
            kind, payload = self.q.get()
            try:
                if kind == "bridge":
                    headers = {"Content-Type": "application/json"}
                    if self.cfg.bridge_secret:
                        headers["X-Bridge-Secret"] = self.cfg.bridge_secret
                    r = requests.post(self.cfg.main_url + "/api/rebound-event", data=json.dumps(payload, default=str), headers=headers, timeout=6)
                    if r.ok:
                        self.sent += 1
                        self.last_ok_ts = time.time()
                    else:
                        self.failed += 1
                        log.warning("bridge HTTP %s", r.status_code)
                else:
                    requests.post(
                        "https://api.telegram.org/bot" + self.cfg.tg_token + "/sendMessage",
                        json={"chat_id": self.cfg.tg_chat, "text": payload["text"], "disable_web_page_preview": True},
                        timeout=8,
                    )
            except Exception as exc:
                self.failed += 1
                log.debug("outbound %s failed: %s", kind, type(exc).__name__)
            finally:
                self.q.task_done()


# ----------------------------------------------------------------- chain helpers
class Chain:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.sol_usd = cfg.sol_fallback
        self.sol_src = "fallback"
        self.rpc_backoff_until = 0.0
        self.http = requests.Session()
        _adapter = HTTPAdapter(pool_connections=20, pool_maxsize=20)
        self.http.mount("https://", _adapter)
        self.http.mount("http://", _adapter)
        self.http.headers.setdefault("User-Agent", "coinfinder-rebound/2.0")
        self._rpc_sem = threading.Semaphore(4)
        self._rpc_cache: dict[str, tuple[float, tuple[float, float] | None]] = {}
        self._rpc_lock = threading.Lock()

    def refresh_sol(self) -> None:
        wsol = "So11111111111111111111111111111111111111112"
        srcs: list[tuple[str, str, Callable[[Any], float]]] = [
            ("coingecko", "https://api.coingecko.com/api/v3/simple/price?ids=solana&vs_currencies=usd", lambda j: float(j["solana"]["usd"])),
            ("jupiter", "https://lite-api.jup.ag/price/v3?ids=" + wsol, lambda j: float(j[wsol]["usdPrice"])),
            ("dexscreener", "https://api.dexscreener.com/latest/dex/tokens/" + wsol, lambda j: float(j["pairs"][0]["priceUsd"])),
        ]
        for name, url, fn in srcs:
            try:
                v = fn(self.http.get(url, timeout=6).json())
                if 10 < v < 5000:
                    self.sol_usd, self.sol_src = v, name
                    return
            except Exception:
                continue

    def _rpc(self, method: str, params: list[Any]) -> Any:
        if not self.cfg.rpc or time.time() < self.rpc_backoff_until:
            return None
        try:
            with self._rpc_sem:
                r = self.http.post(self.cfg.rpc, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params}, timeout=6)
            if r.status_code == 429:
                self.rpc_backoff_until = time.time() + 20
                return None
            return r.json().get("result")
        except Exception:
            return None

    def dev_balance(self, dev: str, mint: str) -> float | None:
        res = self._rpc("getTokenAccountsByOwner", [dev, {"mint": mint}, {"encoding": "jsonParsed"}])
        if not res or "value" not in res:
            return None
        try:
            return sum(float(a["account"]["data"]["parsed"]["info"]["tokenAmount"]["uiAmount"] or 0) for a in res["value"])
        except Exception:
            return None

    def holders(self, mint: str) -> tuple[float, float] | None:
        """Returns (top10_pct, biggest_pct) of total supply, excluding the pump.fun bonding curve."""
        now = time.time()
        with self._rpc_lock:
            hit = self._rpc_cache.get(mint)
            if hit and (now - hit[0]) < 600.0:
                return hit[1]
        res = self._rpc("getTokenLargestAccounts", [mint])
        sup = self._rpc("getTokenSupply", [mint])
        try:
            amts = sorted((float(a.get("uiAmount") or 0) for a in res["value"]), reverse=True)
            supply = float(sup["value"]["uiAmount"]) if sup else 1_000_000_000.0
        except Exception:
            return None
        if not amts or supply <= 0:
            return None
        if amts[0] / supply >= 0.20:  # bonding curve / pool account
            amts = amts[1:]
        top = amts[:10]
        out = (sum(top) / supply * 100.0, (top[0] / supply * 100.0) if top else 0.0)
        with self._rpc_lock:
            if len(self._rpc_cache) > 5000:
                self._rpc_cache = {k: v for k, v in self._rpc_cache.items() if (now - v[0]) < 600.0}
            self._rpc_cache[mint] = (now, out)
        return out


# ----------------------------------------------------------------- paper trader
class PaperTrader:
    def __init__(self, cfg: Config, path: str) -> None:
        self.cfg = cfg
        self.path = path
        self.lock = threading.RLock()
        self.data: dict[str, Any] = {"positions": {}, "closed": [], "bought": {}}
        self._load()

    def _load(self) -> None:
        try:
            with open(self.path) as f:
                d = json.load(f)
            if isinstance(d, dict):
                self.data.update(d)
        except Exception:
            pass

    def save(self) -> None:
        try:
            tmp = self.path + ".tmp"
            with self.lock, open(tmp, "w") as f:
                json.dump(self.data, f)
            os.replace(tmp, self.path)
        except Exception as exc:
            log.warning("state save failed: %s", exc)

    @staticmethod
    def _day(ts: float) -> str:
        return datetime.fromtimestamp(ts, VIENNA).strftime("%Y-%m-%d")

    def today_pnl(self, now: float) -> float:
        d = self._day(now)
        with self.lock:
            return sum(c["pnl_sol"] for c in self.data["closed"] if self._day(c["exit_ts"]) == d)

    def can_buy(self, mint: str, now: float) -> str | None:
        with self.lock:
            if self.cfg.focus and len(self.data["positions"]) >= 1:
                return "focus_mode_position_open"
            if self.data["bought"].get(mint, 0) >= self.cfg.max_buys:
                return "max_buys_per_coin"
        if self.today_pnl(now) <= -abs(self.cfg.daily_loss):
            return "daily_loss_limit"
        return None

    def open(self, mint: str, symbol: str, mc: float, now: float) -> dict[str, Any]:
        pos = {"mint": mint, "symbol": symbol, "entry_mc": mc, "peak_mc": mc, "last_mc": mc, "entry_ts": now,
               "sol": self.cfg.amount, "mode": "paper", "trail_on": False, "pnl_pct": 0.0}
        with self.lock:
            self.data["positions"][mint] = pos
            self.data["bought"][mint] = self.data["bought"].get(mint, 0) + 1
        self.save()
        return pos

    def update(self, mint: str, mc: float) -> str | None:
        """Updates a position; returns an exit reason if it must be sold."""
        with self.lock:
            p = self.data["positions"].get(mint)
            if not p or mc <= 0:
                return None
            p["last_mc"] = mc
            p["peak_mc"] = max(p["peak_mc"], mc)
            p["pnl_pct"] = (mc / p["entry_mc"] - 1) * 100
            if p["pnl_pct"] <= -self.cfg.sl_pct:
                return "sl"
            if (p["peak_mc"] / p["entry_mc"] - 1) * 100 >= self.cfg.trail_act:
                p["trail_on"] = True
            if p["trail_on"] and (1 - mc / p["peak_mc"]) * 100 >= self.cfg.trail_drop:
                return "trail"
        return None

    def close(self, mint: str, reason: str, now: float) -> dict[str, Any] | None:
        with self.lock:
            p = self.data["positions"].pop(mint, None)
            if not p:
                return None
            pct = (p["last_mc"] / p["entry_mc"] - 1) * 100
            rec = {**p, "exit_mc": p["last_mc"], "exit_ts": now, "reason": reason, "pnl_pct": round(pct, 2),
                   "pnl_sol": round(p["sol"] * pct / 100, 4)}
            self.data["closed"].append(rec)
            del self.data["closed"][:-200]
        self.save()
        return rec

    def reset(self) -> dict[str, int]:
        with self.lock:
            n_c, n_o = len(self.data["closed"]), len(self.data["positions"])
            self.data = {"positions": {}, "closed": [], "bought": {}}
        self.save()
        return {"closed_removed": n_c, "open_removed": n_o}

    def stats(self) -> dict[str, Any]:
        with self.lock:
            closed = list(self.data["closed"])
            pos = next(iter(self.data["positions"].values()), None)
        realized = sum(c["pnl_sol"] for c in closed)
        wins = sum(1 for c in closed if c["pnl_sol"] > 0)
        unreal = pos["sol"] * pos["pnl_pct"] / 100 if pos else 0.0
        return {
            "equity_sol": round(self.cfg.start_sol + realized + unreal, 4),
            "realized_pnl_sol": round(realized, 4),
            "win_rate": round(wins / len(closed) * 100, 1) if closed else None,
            "trades": len(closed),
            "open_position": {k: pos[k] for k in ("mint", "symbol", "entry_mc", "last_mc", "pnl_pct")} if pos else None,
        }


def usd(v: float) -> str:
    return "$" + format(v, ",.0f")


# ----------------------------------------------------------------- state machine
class Engine:
    def __init__(self, cfg: Config, chain: Chain, trader: PaperTrader, out: Outbound,
                 holder_fn: Callable[[str], tuple[float, float] | None] | None = None,
                 subscribe: Callable[[list[str], bool], None] | None = None) -> None:
        self.cfg, self.chain, self.trader, self.out = cfg, chain, trader, out
        self.holder_fn = holder_fn if holder_fn is not None else (chain.holders if cfg.rpc else None)
        self.subscribe = subscribe or (lambda mints, on: None)
        self.lock = threading.RLock()
        self.coins: dict[str, dict[str, Any]] = {}
        self.events: deque[dict[str, Any]] = deque(maxlen=60)
        self.counters = {"seen": 0, "dumps_seen": 0, "rebounds_bought": 0, "rejected": 0, "trades": 0}
        self.started = time.time()

    def mc_usd(self, msg: dict[str, Any]) -> float:
        try:
            return float(msg.get("marketCapSol") or 0) * self.chain.sol_usd
        except (TypeError, ValueError):
            return 0.0

    def stats(self) -> dict[str, Any]:
        with self.lock:
            tracked = len(self.coins)
        return {**self.trader.stats(), "tracked": tracked, "seen": self.counters["seen"], "coins_scanned": self.counters["seen"], "dumps_seen": self.counters["dumps_seen"],
                "rebounds_bought": self.counters["rebounds_bought"], "rejected": self.counters["rejected"],
                "mode": self.cfg.mode, "sol_usd": round(self.chain.sol_usd, 2)}

    def emit(self, etype: str, coin: dict[str, Any], msg: str, now: float, **extra: Any) -> None:
        ev = {"type": etype, "mint": coin.get("mint"), "symbol": coin.get("symbol"), "mc_usd": round(coin.get("last_mc", 0), 0),
              "msg": msg, "ts": now, **extra}
        self.events.appendleft(ev)
        log.info("[%s] $%s %s", etype, coin.get("symbol"), msg)
        self.out.bridge({**ev, "stats": self.stats()})
        if etype != "rejected":
            self.out.telegram("Rebound-Bot · " + etype + "\n$" + str(coin.get("symbol")) + " " + msg + "\nhttps://pump.fun/coin/" + str(coin.get("mint")))

    # -- PumpPortal handlers
    def on_create(self, m: dict[str, Any], now: float | None = None) -> None:
        now = now or time.time()
        mint = m.get("mint")
        if not mint:
            return
        mc = self.mc_usd(m)
        coin = {"mint": mint, "symbol": m.get("symbol") or "?", "name": m.get("name") or "", "dev": m.get("traderPublicKey") or "",
                "created_ts": now, "dev_initial_tokens": float(m.get("initialBuy") or 0), "dev_sold_tokens": 0.0, "dev_sold_sol": 0.0,
                "dev_sold_pct": 0.0, "peak_mc": mc, "bottom_mc": None, "last_mc": mc, "dump_ts": None, "dump_peak": 0.0,
                "state": "tracking", "trades": deque(maxlen=400), "last_trade_ts": now}
        with self.lock:
            self.coins[mint] = coin
            self.counters["seen"] += 1
        self.subscribe([mint], True)
        self.prune(now)

    def handoff(self, p: dict[str, Any], now: float | None = None) -> tuple[bool, str]:
        """Coin rejected by Main-Bot → start watching it (own Anti-Farm/rebound checks still apply)."""
        now = now or time.time()
        mint = str(p.get("mint") or "").strip()
        if not mint:
            return False, "mint fehlt"
        reason = str(p.get("reason") or "")
        rl = reason.lower()
        if any(h in rl for h in ("farm", "wash", "honeypot", "rug", "scam", "freeze", "fake")):
            return False, "anti-farm"
        try:
            mc = float(p.get("mc") or 0)
        except (TypeError, ValueError):
            mc = 0.0
        with self.lock:
            if mint in self.coins:
                return False, "already_tracked"
            dumped = any(h in rl for h in ("dev", "dump", "drop", "drawdown", "sold", "verkauf", "crash", "fall"))
            coin = {"mint": mint, "symbol": str(p.get("symbol") or "?"), "name": str(p.get("name") or ""), "dev": str(p.get("dev") or ""),
                    "created_ts": now, "dev_initial_tokens": 0.0, "dev_sold_tokens": 0.0, "dev_sold_sol": 0.0,
                    "dev_sold_pct": 0.0, "peak_mc": mc, "bottom_mc": None, "last_mc": mc, "dump_ts": None, "dump_peak": 0.0,
                    "state": "tracking", "trades": deque(maxlen=400), "last_trade_ts": now, "source": "main_reject",
                    "handoff_reason": reason}
            if dumped and mc > 0:
                coin.update(state="dumped", dump_ts=now, dump_peak=max(mc, float(p.get("peak_mc") or 0)), bottom_mc=mc, bottom_ts=now)
            self.coins[mint] = coin
            self.counters["seen"] += 1
            self.counters["handoffs"] = self.counters.get("handoffs", 0) + 1
        self.subscribe([mint], True)
        self.emit("handoff", coin, "von Main abgelehnt: " + reason[:80], now)
        return True, "queued"

    def on_trade(self, m: dict[str, Any], now: float | None = None) -> None:
        now = now or time.time()
        mint = m.get("mint")
        with self.lock:
            coin = self.coins.get(mint) if mint else None
            if not coin:
                return
            mc = self.mc_usd(m)
            if mc <= 0:
                return
            is_buy = m.get("txType") == "buy"
            trader = m.get("traderPublicKey") or ""
            sol = float(m.get("solAmount") or 0)
            coin["last_mc"], coin["last_trade_ts"] = mc, now
            coin["trades"].append({"ts": now, "trader": trader, "buy": is_buy, "usd": sol * self.chain.sol_usd})
            self.counters["trades"] += 1
            if coin["state"] == "tracking":
                coin["peak_mc"] = max(coin["peak_mc"], mc)
            if trader and trader == coin["dev"] and not is_buy:
                self._dev_sell(coin, m, sol, now)
            if coin["state"] == "dumped":
                self._check_rebound(coin, mc, now)
        exit_reason = self.trader.update(mint, mc)
        if exit_reason:
            self.sell(mint, exit_reason, now)

    def _dev_sell(self, coin: dict[str, Any], m: dict[str, Any], sol: float, now: float) -> None:
        coin["dev_sold_tokens"] += float(m.get("tokenAmount") or 0)
        coin["dev_sold_sol"] += sol
        init = coin["dev_initial_tokens"]
        if init > 0:
            pct = coin["dev_sold_tokens"] / init * 100
            if m.get("newTokenBalance") is not None:
                pct = max(pct, (1 - float(m["newTokenBalance"]) / init) * 100)
            coin["dev_sold_pct"] = min(100.0, pct)
        if coin["state"] != "tracking":
            return
        if coin["dev_sold_pct"] >= self.cfg.dev_dump_pct or coin["dev_sold_sol"] >= self.cfg.dev_dump_sol:
            if coin["peak_mc"] < self.cfg.min_peak_mc:
                coin["state"] = "ignored"
                return
            coin["state"], coin["dump_ts"], coin["dump_peak"] = "dumped", now, coin["peak_mc"]
            coin["bottom_mc"], coin["bottom_ts"] = coin["last_mc"], now
            self.counters["dumps_seen"] += 1
            self.emit("dev_dump", coin, "Dev verkauft %.0f%% (%.2f SOL), Peak %s" % (coin["dev_sold_pct"], coin["dev_sold_sol"], usd(coin["peak_mc"])), now)
            if self.cfg.rpc:
                threading.Thread(target=self._verify_dev, args=(coin,), daemon=True).start()

    def _verify_dev(self, coin: dict[str, Any]) -> None:
        bal = self.chain.dev_balance(coin["dev"], coin["mint"])
        if bal is not None and coin["dev_initial_tokens"] > 0:
            coin["dev_onchain_left_pct"] = round(bal / coin["dev_initial_tokens"] * 100, 1)

    def _check_rebound(self, coin: dict[str, Any], mc: float, now: float) -> None:
        cfg = self.cfg
        if now - coin["dump_ts"] > cfg.window:
            coin["state"] = "expired"
            return
        if mc < coin["bottom_mc"]:
            coin["bottom_mc"], coin["bottom_ts"] = mc, now
            return
        drop = (1 - coin["bottom_mc"] / coin["dump_peak"]) * 100
        bounce = (mc / coin["bottom_mc"] - 1) * 100
        if drop < cfg.min_drop_pct or bounce < cfg.bounce_pct:
            return
        buys = [t for t in coin["trades"] if t["buy"] and t["ts"] >= coin["bottom_ts"] and t["trader"] != coin["dev"]]
        buyers = {t["trader"] for t in buys}
        if len(buyers) < cfg.min_buyers:
            return
        reason = None
        if mc > cfg.max_mc:
            reason = "MC %s > REBOUND_MAX_MC_USD %s (zu spaet)" % (usd(mc), usd(cfg.max_mc))
        avg = sum(t["usd"] for t in buys) / len(buys)
        micro = sum(1 for t in buys if t["usd"] < cfg.micro_usd) / len(buys) * 100
        if not reason and cfg.micro_share > 0 and micro >= cfg.micro_share:
            reason = "Micro-Wallet-Farm: %.0f%% der Rebound-Buys < %s" % (micro, usd(cfg.micro_usd))
        if not reason and avg < cfg.min_avg_usd:
            reason = "Avg-Trade %s < REBOUND_MIN_AVG_TRADE_USD %s (Sybil-Farm)" % (usd(avg), usd(cfg.min_avg_usd))
        if not reason and self.holder_fn and (cfg.min_top10 > 0 or cfg.min_biggest > 0):
            h = self.holder_fn(coin["mint"])
            if h:
                top10, big = h
                coin["top10_pct"], coin["biggest_pct"] = round(top10, 2), round(big, 2)
                if cfg.min_top10 > 0 and top10 < cfg.min_top10:
                    reason = "Sybil-Farm on-chain: Top10 %.1f%% < %.1f%%" % (top10, cfg.min_top10)
                elif cfg.min_biggest > 0 and big < cfg.min_biggest:
                    reason = "Sybil-Farm on-chain: groesster Holder %.2f%% < %.2f%%" % (big, cfg.min_biggest)
        if reason:
            coin["state"], coin["reject_reason"] = "rejected", reason
            self.counters["rejected"] += 1
            self.emit("rejected", coin, reason, now, reason=reason)
            return
        if cfg.approved_url:
            coin["state"] = "bought"
            self.counters["rebounds_bought"] += 1
            hdrs = {"Content-Type": "application/json"}
            if cfg.bridge_secret:
                hdrs["X-Bridge-Secret"] = cfg.bridge_secret
            cand = {
                "mint": coin["mint"],
                "symbol": coin["symbol"],
                "name": coin.get("name") or coin["symbol"],
                "source": "rebound",
                "mc": float(mc),
                "liq_usd": float(coin.get("liq_usd") or 0.0),
                "price_usd": float(mc) / 1_000_000_000.0 if mc else 0.0,
                "reason": "CTO Rebound +%.0f%% (%d Kaeufer, Avg %s)" % (bounce, len(buyers), usd(avg)),
                "confidence": 0.78,
                "meta": {"bounce_pct": round(bounce, 1), "buyers": len(buyers), "avg_usd": round(avg, 2)},
            }
            def _send_reb(c=cand, h=hdrs, sym=coin["symbol"], mnt=coin["mint"], mcv=float(mc), ts=now):
                try:
                    self.chain.http.post(cfg.approved_url + "/api/approve", json=c, headers=h, timeout=6)
                except Exception as exc:
                    log.warning("approved_bot handoff failed: %s", exc)
                if cfg.main_url:
                    try:
                        self.chain.http.post(
                            cfg.main_url + "/api/pipeline-event",
                            json={
                                "service": "rebound",
                                "stage": "scanner_handoff",
                                "from": "rebound",
                                "to": "approved",
                                "mint": mnt,
                                "symbol": sym,
                                "mc": mcv,
                                "msg": "Rebound-Bot schickt $" + str(sym) + " an Approved-Bot",
                                "ts": ts,
                            },
                            headers=h,
                            timeout=4,
                        )
                    except Exception:
                        pass
            threading.Thread(target=_send_reb, daemon=True).start()
            self.emit("rebound_buy", coin, "-> Approved-Bot @ %s (+%.0f%% vom Boden %s)" % (usd(mc), bounce, usd(coin["bottom_mc"])), now)
            return
        block = self.trader.can_buy(coin["mint"], now)
        if block:
            coin["state"] = "skipped"
            self.emit("rejected", coin, "Kauf blockiert: " + block, now, reason=block)
            return
        coin["state"] = "bought"
        self.trader.open(coin["mint"], coin["symbol"], mc, now)
        self.counters["rebounds_bought"] += 1
        self.emit("rebound_buy", coin, "PAPER BUY %.2f SOL @ %s (+%.0f%% vom Boden %s, %d Kaeufer, Avg %s)"
                  % (cfg.amount, usd(mc), bounce, usd(coin["bottom_mc"]), len(buyers), usd(avg)), now)

    def sell(self, mint: str, reason: str, now: float | None = None) -> dict[str, Any] | None:
        now = now or time.time()
        rec = self.trader.close(mint, reason, now)
        if rec:
            with self.lock:
                coin = self.coins.get(mint) or {"mint": mint, "symbol": rec["symbol"], "last_mc": rec["exit_mc"]}
                if mint in self.coins:
                    coin["state"] = "done"
            label = {"trail": "Trailing-Stop", "sl": "Stop-Loss", "manual": "Manuell"}.get(reason, reason)
            self.emit("trade_closed", coin, "SELL (%s) @ %s -> %+.1f%% (%+.4f SOL)" % (label, usd(rec["exit_mc"]), rec["pnl_pct"], rec["pnl_sol"]), now,
                      pnl_sol=rec["pnl_sol"], pnl_pct=rec["pnl_pct"], reason=reason)
        return rec

    def prune(self, now: float | None = None) -> None:
        now = now or time.time()
        with self.trader.lock:
            open_mints = set(self.trader.data["positions"])
        drop: list[str] = []
        with self.lock:
            for mint, c in self.coins.items():
                if mint in open_mints:
                    continue
                age = now - c["created_ts"]
                finished = c["state"] in {"rejected", "expired", "ignored", "done", "skipped"} and now - c["last_trade_ts"] > 30
                if age > self.cfg.max_track_min * 60 or finished:
                    drop.append(mint)
            excess = len(self.coins) - len(drop) - self.cfg.max_tracked
            if excess > 0:
                rest = sorted((c for m, c in self.coins.items() if m not in drop and m not in open_mints and c["state"] == "tracking"),
                              key=lambda c: c["last_trade_ts"])
                drop += [c["mint"] for c in rest[:excess]]
            for m in drop:
                self.coins.pop(m, None)
        if drop:
            self.subscribe(drop, False)

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            watch = [{"mint": c["mint"], "symbol": c["symbol"], "state": c["state"], "mc": round(c["last_mc"]), "peak": round(c["peak_mc"]),
                      "bottom": round(c["bottom_mc"] or 0), "dev_sold_pct": round(c["dev_sold_pct"], 1), "reason": c.get("reject_reason")}
                     for c in self.coins.values() if c["state"] != "tracking"]
        with self.trader.lock:
            closed = list(reversed(self.trader.data["closed"][-20:]))
        return {"service": "coin-finder-rebound-bot", "stats": self.stats(), "events": list(self.events)[:30], "watch": watch[:30],
                "closed": closed, "sol_src": self.chain.sol_src, "uptime_sec": int(time.time() - self.started),
                "bridge": {"url": self.cfg.main_url or None, "sent": self.out.sent, "failed": self.out.failed}}


# ----------------------------------------------------------------- PumpPortal websocket
class Feed:
    def __init__(self, engine: Engine) -> None:
        self.engine = engine
        self.ws: Any = None
        self.connected = False
        self.lock = threading.Lock()
        engine.subscribe = self.sub

    def sub(self, mints: list[str], on: bool) -> None:
        with self.lock:
            ws = self.ws
        if ws is None or not self.connected or not mints:
            return
        try:
            ws.send(json.dumps({"method": "subscribeTokenTrade" if on else "unsubscribeTokenTrade", "keys": mints}))
        except Exception:
            pass

    def _on_open(self, ws: Any) -> None:
        self.connected = True
        ws.send(json.dumps({"method": "subscribeNewToken"}))
        with self.engine.lock:
            mints = list(self.engine.coins)
        for i in range(0, len(mints), 50):
            ws.send(json.dumps({"method": "subscribeTokenTrade", "keys": mints[i:i + 50]}))
        log.info("PumpPortal verbunden (resubscribed %d mints)", len(mints))

    def _on_message(self, ws: Any, raw: str) -> None:
        try:
            m = json.loads(raw)
        except Exception:
            return
        try:
            tx = m.get("txType")
            if tx == "create":
                self.engine.on_create(m)
            elif tx in {"buy", "sell"}:
                self.engine.on_trade(m)
        except Exception:
            log.exception("message handling failed")

    def run_forever(self) -> None:
        backoff = 1.0
        while True:
            started = time.time()
            try:
                app = websocket.WebSocketApp(PUMPPORTAL_WS, on_open=self._on_open, on_message=self._on_message,
                                             on_error=lambda w, e: log.warning("WS error: %s", e))
                with self.lock:
                    self.ws = app
                app.run_forever(ping_interval=20, ping_timeout=10)
            except Exception as exc:
                log.warning("WS crashed: %s", exc)
            self.connected = False
            if time.time() - started > 60:
                backoff = 1.0
            log.info("WS reconnect in %.0fs", backoff)
            time.sleep(backoff)
            backoff = min(60.0, backoff * 2)


# ----------------------------------------------------------------- HTTP
HTML_PAGE = """<!DOCTYPE html><html lang="de"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Rebound-Bot · Service #2</title><style>
body{margin:0;background:#050a09;color:#d9f2ea;font:14px system-ui,sans-serif}main{max-width:1000px;margin:0 auto;padding:18px}
h1{font-size:18px;margin:0 0 12px}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(140px,1fr));gap:10px}
.card{background:rgba(10,19,17,.92);border:1px solid rgba(52,211,153,.25);border-radius:14px;padding:12px;margin-bottom:12px}
.k{color:#7da398;font-size:11px}.v{font:600 16px ui-monospace,monospace}.pos{color:#34d399}.neg{color:#f87171}
.feed div{font:12px ui-monospace,monospace;padding:3px 0;border-bottom:1px solid rgba(255,255,255,.04)}
button{background:#0f2a22;color:#d9f2ea;border:1px solid #34d399;border-radius:8px;padding:6px 10px;cursor:pointer;margin-right:6px}
</style></head><body><main><h1>Coin-Finder Rebound-Bot · Dev-Dump → V-Rebound <span class="k" id="mode"></span></h1>
<div class="card grid" id="stats"></div>
<div class="card"><button id="sell">Paper-Position verkaufen</button><button id="reset">PnL zurücksetzen</button></div>
<div class="card"><div class="k">Events</div><div class="feed" id="feed"></div></div>
<div class="card"><div class="k">Watchlist (Dumps)</div><div class="feed" id="watch"></div></div>
</main><script>
(() => {
  const $ = (id) => document.getElementById(id);
  const esc = (s) => String(s == null ? "" : s).replace(/[&<>"]/g, (c) => ({"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;"}[c]));
  const tok = new URLSearchParams(location.search).get("token");
  const u = (p) => tok ? p + "?token=" + encodeURIComponent(tok) : p;
  async function poll() {
    try {
      const d = await (await fetch(u("/api/state"), {cache: "no-store"})).json();
      const s = d.stats || {};
      $("mode").textContent = (s.mode || "paper").toUpperCase() + " · SOL $" + s.sol_usd;
      const pnl = Number(s.realized_pnl_sol || 0);
      const op = s.open_position;
      const cells = [["Equity", Number(s.equity_sol || 0).toFixed(4) + " SOL", ""], ["Realized PnL", (pnl >= 0 ? "+" : "") + pnl.toFixed(4) + " SOL", pnl >= 0 ? "pos" : "neg"],
        ["Winrate", s.win_rate == null ? "–" : s.win_rate + " %", ""], ["Getrackt", s.tracked, ""], ["Dumps", s.dumps_seen, ""], ["Rebounds gekauft", s.rebounds_bought, ""],
        ["Offen", op ? "$" + op.symbol + " " + Number(op.pnl_pct).toFixed(1) + "%" : "keine", ""], ["Bridge", d.bridge.url ? d.bridge.sent + " ok / " + d.bridge.failed + " fail" : "aus", ""]];
      $("stats").innerHTML = cells.map((c) => '<div><div class="k">' + esc(c[0]) + '</div><div class="v ' + c[2] + '">' + esc(c[1]) + "</div></div>").join("");
      $("feed").innerHTML = (d.events || []).map((e) => "<div>" + new Date(e.ts * 1000).toLocaleTimeString("de-AT") + " <b>" + esc(e.type) + "</b> $" + esc(e.symbol) + " " + esc(e.msg) + "</div>").join("") || "<div>Noch keine Events…</div>";
      $("watch").innerHTML = (d.watch || []).map((w) => "<div>$" + esc(w.symbol) + " · " + esc(w.state) + " · MC $" + w.mc + " · Peak $" + w.peak + " · Boden $" + w.bottom + " · Dev " + w.dev_sold_pct + "%" + (w.reason ? " · " + esc(w.reason) : "") + "</div>").join("") || "<div>–</div>";
    } catch (e) { $("mode").textContent = "OFFLINE"; }
  }
  $("sell").onclick = async () => { await fetch(u("/api/sell"), {method: "POST", headers: {"Content-Type": "application/json"}, body: "{}"}); poll(); };
  $("reset").onclick = async () => { if (confirm("Paper-PnL zurücksetzen?")) { await fetch(u("/api/reset-pnl"), {method: "POST"}); poll(); } };
  poll(); setInterval(poll, 2000);
})();
</script></body></html>"""


def make_handler(engine: Engine) -> type[BaseHTTPRequestHandler]:
    token = env_s("DASHBOARD_TOKEN")

    class H(BaseHTTPRequestHandler):
        def log_message(self, *a: Any) -> None:
            return

        def _send(self, code: int, body: Any, ctype: str = "application/json; charset=utf-8") -> None:
            raw = body.encode() if isinstance(body, str) else json.dumps(body, ensure_ascii=False, default=str).encode()
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(raw)

        def _auth(self) -> bool:
            if not token:
                return True
            from urllib.parse import parse_qs, urlparse
            sup = (parse_qs(urlparse(self.path).query).get("token") or [""])[0]
            auth = self.headers.get("Authorization") or ""
            if auth.lower().startswith("bearer "):
                sup = auth[7:].strip()
            return bool(sup) and hmac.compare_digest(sup, token)

        def do_GET(self) -> None:
            path = self.path.split("?")[0].rstrip("/") or "/"
            try:
                if path == "/health":
                    return self._send(200, {"ok": True, "service": "coin-finder-rebound-bot", "uptime_sec": int(time.time() - engine.started)})
                if not self._auth():
                    return self._send(401, {"error": "unauthorized"})
                if path == "/":
                    return self._send(200, HTML_PAGE, "text/html; charset=utf-8")
                if path == "/api/state":
                    return self._send(200, engine.snapshot())
                self._send(404, {"error": "not_found"})
            except Exception:
                log.exception("GET %s", path)
                self._send(500, {"error": "internal_error"})

        def do_POST(self) -> None:
            path = self.path.split("?")[0].rstrip("/") or "/"
            try:
                n = int(self.headers.get("Content-Length") or 0)
                body: Any = {}
                if n > 0:
                    try:
                        body = json.loads(self.rfile.read(min(n, 8192)) or b"{}")
                    except Exception:
                        body = {}
                if not isinstance(body, dict):
                    body = {}
                if path == "/api/handoff":
                    sec = os.environ.get("BRIDGE_SECRET", "").strip()
                    sup = (self.headers.get("X-Bridge-Secret") or "").strip()
                    if sec and not (sup and hmac.compare_digest(sup, sec)):
                        return self._send(401, {"ok": False, "error": "bad_bridge_secret"})
                    ok, msg = engine.handoff(body)
                    return self._send(200, {"ok": ok, "status": msg})
                if not self._auth():
                    return self._send(401, {"error": "unauthorized"})
                if path == "/api/reset-pnl":
                    return self._send(200, {"ok": True, **engine.trader.reset()})
                if path == "/api/sell":
                    with engine.trader.lock:
                        mints = list(engine.trader.data["positions"])
                    mint = str(body.get("mint") or (mints[0] if mints else ""))
                    rec = engine.sell(mint, "manual") if mint else None
                    if not rec:
                        return self._send(404, {"ok": False, "error": "no_open_position"})
                    return self._send(200, {"ok": True, "mint": mint, "symbol": rec["symbol"], "pnl_sol": rec["pnl_sol"], "pnl_pct": rec["pnl_pct"]})
                self._send(404, {"error": "not_found"})
            except Exception:
                log.exception("POST %s", path)
                self._send(500, {"error": "internal_error"})

    return H


def start_http(engine: Engine, port: int) -> ThreadingHTTPServer:
    srv = ThreadingHTTPServer(("0.0.0.0", port), make_handler(engine))
    srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, name="http", daemon=True).start()
    return srv


def build(cfg: Config | None = None, holder_fn: Callable[[str], tuple[float, float] | None] | None = None) -> Engine:
    cfg = cfg or Config()
    if cfg.mode != "paper":
        log.warning("TRADE_MODE=%s angefordert – dieser Service handelt NUR im Paper-Modus.", cfg.mode)
        cfg.mode = "paper"
    return Engine(cfg, Chain(cfg), PaperTrader(cfg, state_path()), Outbound(cfg), holder_fn=holder_fn)


def main() -> None:
    engine = build()
    cfg = engine.cfg
    start_http(engine, cfg.port)
    log.info("Rebound-Bot gestartet: port=%d mode=%s rpc=%s main_bot=%s telegram=%s state=%s", cfg.port, cfg.mode,
             "on" if cfg.rpc else "off", cfg.main_url or "off", "on" if cfg.tg_token and cfg.tg_chat else "off", engine.trader.path)

    def loop_sol() -> None:
        while True:
            engine.chain.refresh_sol()
            time.sleep(60)

    def loop_hb() -> None:
        while True:
            engine.out.bridge({"type": "heartbeat", "ts": time.time(), "stats": engine.stats()})
            engine.prune()
            time.sleep(cfg.heartbeat)

    threading.Thread(target=loop_sol, daemon=True).start()
    threading.Thread(target=loop_hb, daemon=True).start()
    if websocket is None:
        log.error("websocket-client fehlt – pip install -r requirements.txt")
        while True:
            time.sleep(3600)
    Feed(engine).run_forever()


if __name__ == "__main__":
    main()
