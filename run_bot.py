from __future__ import annotations

import asyncio
import math
import os
import random
import time

from athena.core.runtime import RuntimeOrchestrator
from athena.core.live_runtime import LiveRuntime, LiveRuntimeConfig
from athena.core.session_scheduler import SessionScheduler, SessionWindow
from athena.execution.pocketoption_adapter import PocketOptionAdapter
from athena.execution.connectivity import PocketOptionConnectivity
from athena.core.auto_trader import AutoTrader, AutoTraderConfig
from athena.core.entry_gate import EntryContext, evaluate_entry
from athena.risk.kill_switch import KillSwitch
from athena.risk.session_guard import SessionGuard
from athena.models.probability_provider import ProbabilityProvider
from athena.core.probability_pipeline import ProbabilityPipeline
from athena.models.artifact_registry import ArtifactRegistry
from athena.models.deep_brain_infer import DeepBrainProvider
from athena.ops.sqlite_journal import SqliteJournal
from athena.ops.run_summary import RunSummary
from athena.risk.stake_policy import StakePolicy
from athena.execution.settlement_resolver import SettlementResolver
from athena.execution.settlement_reconcile import reconcile_pending_with_broker
from athena.execution.quality_monitor import ExecEvent
from athena.ops.live_guardrails import LiveGuardrails
from athena.ops.jsonl_utils import append_jsonl
from athena.ops.preset_loader import apply_preset_from_env
from athena.ops.preflight import run_preflight
from athena.research.wr_confidence import wilson_interval
from athena.models.market_signal import multi_timeframe_probability, compute_features, compute_probability, _session_score
from athena.models.sniper_engine import sniper_probability

try:
    from dotenv import load_dotenv
except Exception:  # pragma: no cover
    load_dotenv = None


def _env_bool(name: str, default: str = "0") -> bool:
    return os.environ.get(name, default).strip().lower() in {"1", "true", "yes", "on"}


def _utc_now() -> str:
    return time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())


def _emit_event(path: str, event: str, **fields):
    row = {"ts_utc": _utc_now(), "event": event}
    row.update(fields)
    append_jsonl(path, row)


def _log_loaded_brain(registry_path: str = "runtime/model_artifact.json"):
    try:
        art = ArtifactRegistry(registry_path).load()
    except Exception as e:
        print(f"Brain load status: registry_error={e}")
        return

    if not art:
        print(f"Brain load status: NOT_LOADED (missing {registry_path})")
        return

    print(f"Brain loaded ✅ version={art.version} model={art.model_path}")


def _build_runtime() -> tuple[RuntimeOrchestrator, LiveRuntime, list[str]]:
    rt = RuntimeOrchestrator()
    rt.start()
    rt.set_mode(os.environ.get("PO_MODE", "normal"))
    rt.set_asset(os.environ.get("PO_ASSET", "EURUSD"))

    assets = [x.strip() for x in os.environ.get("PO_ASSET_POOL", rt.state.selected_asset).split(",") if x.strip()]
    live = LiveRuntime(LiveRuntimeConfig(assets=assets))

    return rt, live, assets


def _candles_to_ohlc(candles) -> list[tuple[float, float, float, float]]:
    if isinstance(candles, dict):
        if isinstance(candles.get("data"), (list, tuple)):
            candles = candles.get("data")
        elif isinstance(candles.get("candles"), (list, tuple)):
            candles = candles.get("candles")
        elif isinstance(candles.get("history"), (list, tuple)):
            candles = candles.get("history")
        elif isinstance(candles.get("history"), dict):
            candles = list(candles.get("history").values())
        else:
            candles = list(candles.values())
    if not isinstance(candles, (list, tuple)):
        return []

    out: list[tuple[float, float, float, float]] = []
    for c in candles:
        try:
            if isinstance(c, dict):
                o = float(c.get("open", c.get("o", c.get("openPrice"))))
                h = float(c.get("high", c.get("h", c.get("max"))))
                l = float(c.get("low", c.get("l", c.get("min"))))
                cl = float(c.get("close", c.get("c", c.get("closePrice"))))
            elif isinstance(c, (list, tuple)) and len(c) >= 5:
                # try [ts,open,high,low,close] first
                o = float(c[1]); h = float(c[2]); l = float(c[3]); cl = float(c[4])
                if h < l:
                    # fallback [ts,open,close,high,low]
                    o = float(c[1]); cl = float(c[2]); h = float(c[3]); l = float(c[4])
            else:
                continue
            out.append((o, h, l, cl))
        except Exception:
            continue
    return out


async def _latest_close(client, asset: str, timeframe: int = 60) -> float:
    if client is None or not hasattr(client, "get_candles"):
        return 0.0
    # API: get_candles(asset, timeframe, offset_seconds)
    # offset = seconds back.  We just need the most recent close, so request ~10 candles worth.
    offset = int(timeframe * 10)
    try:
        raw = await client.get_candles(asset, int(timeframe), offset)
        ohlc = _candles_to_ohlc(raw)
        if ohlc:
            return float(ohlc[-1][3])
    except Exception:
        pass
    # Fallback: try larger offset
    try:
        raw = await client.get_candles(asset, int(timeframe), int(timeframe * 100))
        ohlc = _candles_to_ohlc(raw)
        if ohlc:
            return float(ohlc[-1][3])
    except Exception:
        pass
    return 0.0


async def _market_prob_fallback(client, asset: str, timeframe: int = 60) -> float:
    """Multi-timeframe market probability using the new signal engine.
    
    Uses primary timeframe + higher timeframe for trend confirmation.
    Returns 0.5 (no opinion) if insufficient data.
    """
    higher_tf = int(os.environ.get("PO_HIGHER_TIMEFRAME", "300"))
    result = await multi_timeframe_probability(client, asset, primary_tf=timeframe, higher_tf=higher_tf)
    return result if result is not None else 0.5


async def _get_market_context(client, asset: str, timeframe: int = 60) -> dict:
    """Fetch extended market context for entry gate (ATR ratio, session score, etc)."""
    from athena.models.market_signal import fetch_ohlc, _atr
    ctx = {"atr_ratio": 1.0, "session_score": _session_score()}
    try:
        ohlc = await fetch_ohlc(client, asset, timeframe, min_candles=60)
        if len(ohlc) >= 20:
            highs = [c[1] for c in ohlc]
            lows = [c[2] for c in ohlc]
            closes = [c[3] for c in ohlc]
            atr14 = _atr(highs, lows, closes, 14)
            atr5 = _atr(highs, lows, closes, 5)
            ctx["atr_ratio"] = (atr5 / atr14) if atr14 > 0 else 1.0
    except Exception:
        pass
    return ctx


async def _get_payout(client, asset: str) -> float | None:
    """Try to fetch actual broker payout for the asset.

    If PO_REQUIRE_LIVE_PAYOUT=1 and live payout can't be fetched, returns None (fail-closed).
    Otherwise falls back to PO_DEFAULT_PAYOUT.
    """
    default = float(os.environ.get("PO_DEFAULT_PAYOUT", "0.92"))
    require_live = _env_bool("PO_REQUIRE_LIVE_PAYOUT", "1")
    if client is None:
        return None if require_live else default
    for method_name in ["get_payout", "payout"]:
        if hasattr(client, method_name):
            try:
                p = await getattr(client, method_name)(asset)
                if isinstance(p, (int, float)):
                    val = float(p)
                    if val > 1.0:
                        val = val / 100.0  # convert 92 -> 0.92
                    if 0.5 < val < 1.0:
                        return val
                if isinstance(p, str):
                    try:
                        val = float(p.strip())
                        if val > 1.0:
                            val = val / 100.0
                        if 0.5 < val < 1.0:
                            return val
                    except Exception:
                        pass
                if isinstance(p, dict):
                    val = p.get("payout", p.get("rate", p.get("value", 0)))
                    if isinstance(val, str):
                        try:
                            val = float(val.strip())
                        except Exception:
                            val = 0
                    if isinstance(val, (int, float)):
                        val = float(val)
                        if val > 1.0:
                            val = val / 100.0  # convert 92 -> 0.92
                        if 0.5 < val < 1.0:
                            return val
            except Exception:
                continue
    return None if require_live else default


async def _connect_adapter(asset: str) -> tuple[PocketOptionAdapter | None, PocketOptionConnectivity | None]:
    ssid = os.environ.get("PO_SSID", "").strip()
    if not ssid:
        print("ERROR: PO_SSID is empty. Set PO_SSID in .env first.")
        return None, None

    adapter = PocketOptionAdapter(ssid=ssid)
    conn = PocketOptionConnectivity(adapter)
    ok = await conn.connect_with_retry(
        asset=asset,
        timeframe=int(os.environ.get("PO_TIMEFRAME", "60")),
        warmup_candles=max(60, int(os.environ.get("PO_WARMUP_CANDLES", "60"))),
    )
    if not ok:
        print(f"ERROR: Unable to connect ({conn.state.last_error_class}): {conn.state.last_error}")
        return None, None

    try:
        bal = await adapter.balance()
    except Exception:
        bal = -1.0
    print(f"Connected. Balance={bal:.2f}")
    if _env_bool("PO_SETTLEMENT_DEBUG", "0") and adapter.client is not None:
        meth = [m for m in dir(adapter.client) if any(k in m.lower() for k in ["result", "deal", "close", "profit", "history"])]
        print("Settlement debug methods:", sorted(meth)[:50])
    return adapter, conn


def _make_settlement_fetcher(adapter: PocketOptionAdapter):
    def _to_float(x, default=0.0):
        try:
            return float(x)
        except Exception:
            return default

    def _row_status(row):
        status_raw = str(row.get("status", row.get("result", "pending"))).strip().lower()
        profit = _to_float(row.get("profit", row.get("pnl", row.get("amount", 0.0))), 0.0)
        payout = abs(_to_float(row.get("payout", profit), abs(profit)))

        # Be conservative: many APIs report negative reserved amount before settlement.
        pending_states = {"pending", "open", "opened", "created", "placed", "active", "processing", "in_progress"}
        if status_raw in pending_states:
            return {"status": "pending"}

        if status_raw in {"win", "won", "success", "closed_win"}:
            return {"status": "win", "payout": payout if payout > 0 else 0.92}
        if status_raw in {"loss", "lose", "lost", "fail", "failed", "closed_loss"}:
            return {"status": "loss", "payout": payout if payout > 0 else 1.0}

        # Only infer from profit sign if we have a closed hint.
        close_hint = row.get("closeTime", row.get("close_time", row.get("closeTimestamp", row.get("end", 0))))
        try:
            close_hint = float(close_hint or 0)
        except Exception:
            close_hint = 0.0
        is_closed_hint = status_raw in {"closed", "settled", "done", "expired", "draw"} or close_hint > 0

        if is_closed_hint and profit > 0:
            return {"status": "win", "payout": payout if payout > 0 else profit}
        if is_closed_hint and profit < 0:
            return {"status": "loss", "payout": abs(profit)}

        return {"status": "pending"}

    async def _maybe_await(x):
        if hasattr(x, "__await__"):
            return await x
        return x

    async def _fetch(trade_id: str) -> dict:
        if not adapter.client:
            return {"status": "pending"}

        # 1) primary method (newer docs): check_win(order_id)
        if hasattr(adapter.client, "check_win"):
            try:
                try:
                    raw = await adapter.client.check_win(trade_id)
                except Exception:
                    raw = await adapter.client.check_win(int(trade_id)) if str(trade_id).isdigit() else await adapter.client.check_win(trade_id)

                if isinstance(raw, dict):
                    out = _row_status(raw)
                    if out["status"] != "pending":
                        return out
                elif isinstance(raw, (tuple, list)) and len(raw) > 0:
                    first = _to_float(raw[0], 0.0)
                    if first > 0:
                        return {"status": "win", "payout": first}
                    if first < 0:
                        return {"status": "loss", "payout": abs(first)}
                else:
                    row = {
                        "status": getattr(raw, "status", getattr(raw, "result", "pending")),
                        "profit": getattr(raw, "profit", getattr(raw, "pnl", 0.0)),
                        "payout": getattr(raw, "payout", 0.0),
                    }
                    out = _row_status(row)
                    if out["status"] != "pending":
                        return out
            except Exception as e:
                if _env_bool("PO_SETTLEMENT_DEBUG", "0"):
                    print(f"settlement_check_win_error trade_id={trade_id} err={e}")

        # 2) compatibility method: result(trade_id)
        if hasattr(adapter.client, "result"):
            try:
                try:
                    raw = await adapter.client.result(trade_id)
                except Exception:
                    raw = await adapter.client.result(int(trade_id)) if str(trade_id).isdigit() else await adapter.client.result(trade_id)

                if isinstance(raw, dict):
                    out = _row_status(raw)
                    if out["status"] != "pending":
                        return out
                elif isinstance(raw, (tuple, list)) and len(raw) > 0:
                    first = _to_float(raw[0], 0.0)
                    if first > 0:
                        return {"status": "win", "payout": first}
                    if first < 0:
                        return {"status": "loss", "payout": abs(first)}
                else:
                    row = {
                        "status": getattr(raw, "status", getattr(raw, "result", "pending")),
                        "profit": getattr(raw, "profit", getattr(raw, "pnl", 0.0)),
                        "payout": getattr(raw, "payout", 0.0),
                    }
                    out = _row_status(row)
                    if out["status"] != "pending":
                        return out
            except Exception as e:
                if _env_bool("PO_SETTLEMENT_DEBUG", "0"):
                    print(f"settlement_result_error trade_id={trade_id} err={e}")

        # 2) fallback: inspect closed/history deal collections
        for mname in ("closed_deals", "history"):
            if not hasattr(adapter.client, mname):
                continue
            try:
                fn = getattr(adapter.client, mname)
                raw = await _maybe_await(fn())
                rows = raw if isinstance(raw, list) else (list(raw.values()) if isinstance(raw, dict) else [])
                tid = str(trade_id)
                found = None
                for r in rows:
                    if isinstance(r, dict):
                        rid = str(r.get("id", r.get("trade_id", r.get("uid", ""))))
                        if rid == tid:
                            found = r
                            break
                if found is not None:
                    out = _row_status(found)
                    if _env_bool("PO_SETTLEMENT_DEBUG", "0"):
                        print(
                            f"settlement_fallback_{mname} trade_id={trade_id} "
                            f"status={found.get('status', 'n/a')} profit={found.get('profit', 'n/a')} "
                            f"asset={found.get('asset', 'n/a')} closeTime={found.get('closeTime', 'n/a')}"
                        )
                    return out
            except Exception as e:
                if _env_bool("PO_SETTLEMENT_DEBUG", "0"):
                    print(f"settlement_fallback_error method={mname} trade_id={trade_id} err={e}")

        if _env_bool("PO_SETTLEMENT_DEBUG", "0"):
            print(f"settlement_pending trade_id={trade_id}")
        return {"status": "pending"}

    return _fetch


async def _place_one_live_trade(live: LiveRuntime, assets: list[str]):
    asset = os.environ.get("PO_ASSET", assets[0])
    direction = os.environ.get("PO_DIRECTION", "call").strip().lower()
    stake = float(os.environ.get("PO_BASE_STAKE", "1"))
    expiry = int(os.environ.get("PO_DEFAULT_EXPIRY", "60"))
    print(f"Connecting PocketOption adapter... asset={asset} direction={direction} stake={stake} expiry={expiry}")
    adapter, conn = await _connect_adapter(asset)
    if not adapter:
        return
    if conn:
        ok, payload = await conn.place_with_reconnect(asset, direction, stake, expiry)
        if ok:
            print(f"LIVE ORDER SENT ✅ trade_id={payload} latency_ms={adapter.last_latency_ms:.1f}")
            live.exec_quality.record(ExecEvent(ok=True, latency_ms=adapter.last_latency_ms, rejected=False))
            return
        print(f"LIVE ORDER FAILED ❌ error={payload} latency_ms={adapter.last_latency_ms:.1f}")
        live.exec_quality.record(ExecEvent(ok=False, latency_ms=adapter.last_latency_ms, rejected=True))


async def _run_loop(live: LiveRuntime, assets: list[str]):
    loop = _env_bool("PO_LOOP", "1")
    beat_s = float(os.environ.get("PO_HEARTBEAT_SEC", "5"))
    simulate = _env_bool("PO_SIMULATE", "0")
    auto_trade = _env_bool("PO_AUTO_TRADE", "0")

    print("Athena modular runtime booted.")
    print(f"loop={loop} simulate={simulate} auto_trade={auto_trade} heartbeat={beat_s}s")

    if not loop:
        print(live.status_text())
        print(live.diagnostics())
        return

    adapter = None
    conn = None
    auto = None
    last_trade_ts = 0.0
    trades_sent = 0
    started_ts = time.time()
    startup_wait_s = float(os.environ.get("PO_STARTUP_WAIT_SEC", "45"))
    startup_wait_logged = False
    min_signal_streak = max(1, int(os.environ.get("PO_MIN_SIGNAL_STREAK", "1")))
    signal_streak = 0
    max_trades = int(os.environ.get("PO_MAX_LOOP_TRADES", "5"))
    trade_interval = float(os.environ.get("PO_TRADE_INTERVAL_SEC", "75"))

    asset_fixed = os.environ.get("PO_ASSET", assets[0])
    asset_pool = [a.strip() for a in os.environ.get("PO_ASSET_POOL", asset_fixed).split(",") if a.strip()]
    if asset_fixed not in asset_pool:
        asset_pool.insert(0, asset_fixed)
    asset_idx = 0
    direction_mode = os.environ.get("PO_DIRECTION_MODE", "model").strip().lower()  # model|fixed
    fixed_direction = os.environ.get("PO_DIRECTION", "call").strip().lower()
    stake = float(os.environ.get("PO_BASE_STAKE", "1"))
    expiry = int(os.environ.get("PO_DEFAULT_EXPIRY", "60"))

    global_cooldown_s = float(os.environ.get("PO_GLOBAL_COOLDOWN_SEC", "8"))
    max_consec_fails = int(os.environ.get("PO_MAX_CONSEC_FAILS", "3"))
    consec_fails = 0
    last_reconcile_ts = 0.0

    kill = KillSwitch(
        max_rejects=int(os.environ.get("PO_MAX_FAILS", "3")),
        max_drawdown_r=float(os.environ.get("PO_MAX_DD_R", "3")),
    )
    session_guard = SessionGuard(
        max_trades=int(os.environ.get("PO_MAX_LOOP_TRADES", "5")),
        max_loss_r=float(os.environ.get("PO_MAX_DD_R", "3")),
    )
    prob_provider = ProbabilityProvider(alpha=float(os.environ.get("PO_PROB_EMA_ALPHA", "0.2")))
    prob_pipe = ProbabilityPipeline(prob_provider)

    deep_dir = os.environ.get("PO_DEEP_BRAIN_DIR", "Artifacts/athena_brains_v4_deep_big").strip()
    use_deep = _env_bool("PO_USE_DEEP_BRAIN", "1") and bool(deep_dir)
    deep_provider = DeepBrainProvider(deep_dir, debug=_env_bool("PO_DEEP_DEBUG", "0")) if use_deep else None
    if use_deep:
        print(f"Deep brain mode: ON dir={deep_dir}")

    guardrails = LiveGuardrails(
        min_exec_quality=float(os.environ.get("PO_MIN_EXEC_QUALITY", "0.45")),
        max_reject_rate=float(os.environ.get("PO_MAX_REJECT_RATE", "0.20")),
    )
    summary = RunSummary()
    journal = SqliteJournal(os.environ.get("PO_SQLITE_PATH", "runtime/trades.db"))
    event_jsonl = os.environ.get("PO_EVENT_JSONL_PATH", "runtime/events.jsonl")
    stake_policy = StakePolicy(
        base_stake=stake,
        max_stake=float(os.environ.get("PO_MAX_STAKE", max(2.0, stake * 5))),
        loss_mult=float(os.environ.get("PO_STAKE_LOSS_MULT", "1.0")),
        win_mult=float(os.environ.get("PO_STAKE_WIN_MULT", "1.0")),
    )

    # === NEW: Consecutive loss cooldown ===
    consec_losses = 0
    max_consec_losses = int(os.environ.get("PO_MAX_CONSEC_LOSSES", "3"))
    loss_cooldown_s = float(os.environ.get("PO_LOSS_COOLDOWN_SEC", "300"))  # 5 min pause after streak
    loss_cooldown_until = 0.0  # timestamp when cooldown expires

    # === NEW: Session time window ===
    session_start_hour = int(os.environ.get("PO_SESSION_START_HOUR_UTC", "0"))
    session_end_hour = int(os.environ.get("PO_SESSION_END_HOUR_UTC", "23"))
    scheduler = SessionScheduler([SessionWindow(session_start_hour, session_end_hour)])

    # === NEW: Balance tracking ===
    min_balance = float(os.environ.get("PO_MIN_BALANCE", "0"))  # 0 = disabled
    last_balance_check = 0.0
    balance_check_interval = 120.0  # check every 2 min

    # settlement integration hook; fail-safe fallback keeps trades pending until adapter supports lookup.
    resolver = SettlementResolver(None)

    if auto_trade:
        dir_note = f"dir_mode={direction_mode}"
        if direction_mode == "fixed":
            dir_note += f" fixed_dir={fixed_direction}"
        print(
            f"Auto trade config: asset={asset_fixed} pool={','.join(asset_pool)} {dir_note} "
            f"stake={stake} expiry={expiry}s interval={trade_interval}s max_trades={max_trades}"
        )
        adapter, conn = await _connect_adapter(asset_fixed)
        if not adapter:
            return
        auto = AutoTrader(
            adapter,
            AutoTraderConfig(asset=asset_fixed, stake=stake, expiry=expiry, direction_mode=direction_mode, fixed_direction=fixed_direction),
            kill,
            connectivity=conn,
        )
        resolver = SettlementResolver(_make_settlement_fetcher(adapter))
        _emit_event(event_jsonl, "session_start", asset=asset_fixed, preset=os.environ.get("PO_PRESET", "SAFE"))

    compact_log = _env_bool("PO_COMPACT_LOG", "1")
    status_every = max(1, int(os.environ.get("PO_STATUS_EVERY", "6" if compact_log else "1")))
    beat_idx = 0

    while True:
        if simulate:
            asset = live.select_asset()
            r = random.choice([0.92, -1.0, 0.92, -1.0, 0.5])
            live.on_trade_result(asset, r, {"RF": r > 0, "HGB": r > -0.2}, latency_ms=random.uniform(150, 900), rejected=False)

        now = time.time()
        if auto_trade and auto and trades_sent < max_trades and (now - last_trade_ts) >= max(trade_interval, global_cooldown_s):
            if (now - started_ts) < startup_wait_s:
                if not startup_wait_logged:
                    print(f"Startup hold: waiting {startup_wait_s:.0f}s before first auto trade...")
                    startup_wait_logged = True
                await asyncio.sleep(max(1.0, beat_s))
                continue
            if not session_guard.allow():
                summary.locked_reason = "session_guard"
                print("Auto trade stopped by session guard.")
                _emit_event(event_jsonl, "session_kill", reason="session_guard", sent=summary.sent, failed=summary.failed)
                auto_trade = False

            # === NEW: Session time window check ===
            elif not scheduler.can_trade_now():
                from datetime import datetime, timezone
                cur_h = datetime.now(timezone.utc).hour
                if beat_idx % (status_every * 10) == 0:
                    print(f"Outside trading hours ({cur_h}:00 UTC, allowed {session_start_hour}:00-{session_end_hour}:00 UTC). Waiting...")
                await asyncio.sleep(max(5.0, beat_s))
                beat_idx += 1
                continue

            # === NEW: Consecutive loss cooldown ===
            elif now < loss_cooldown_until:
                remaining = int(loss_cooldown_until - now)
                if beat_idx % status_every == 0:
                    print(f"Loss streak cooldown: {remaining}s remaining ({consec_losses} consecutive losses)")
                # Still run settlements during cooldown
                if auto:
                    for p in auto.settlement.due():
                        sres = await resolver.resolve(p.trade_id)
                        if sres.resolved:
                            auto.settlement.resolve(p.trade_id)
                            live.on_trade_result(p.asset, sres.r_mult, {"RF": sres.r_mult > 0, "HGB": sres.r_mult > 0}, latency_ms=0.0, rejected=False)
                            session_guard.on_result(sres.r_mult)
                            stake_policy.on_result(sres.r_mult)
                            prob_provider.record_outcome(p.prob_up, sres.r_mult > 0)
                            # Reset loss streak on win during cooldown
                            if sres.r_mult > 0:
                                consec_losses = 0
                                loss_cooldown_until = 0.0
                                print(f"SETTLED ✅ WIN during cooldown — streak reset!")
                            else:
                                print(f"SETTLED ✅ trade_id={p.trade_id} result={sres.status} r_mult={sres.r_mult:+.2f}")
                beat_idx += 1
                await asyncio.sleep(max(1.0, beat_s))
                continue

            # === NEW: Periodic balance check ===
            elif min_balance > 0 and adapter and (now - last_balance_check) > balance_check_interval:
                try:
                    cur_bal = await adapter.balance()
                    last_balance_check = now
                    if cur_bal < min_balance:
                        print(f"⚠ Balance ${cur_bal:.2f} below minimum ${min_balance:.2f}. Stopping.")
                        summary.locked_reason = "low_balance"
                        _emit_event(event_jsonl, "session_kill", reason="low_balance", balance=cur_bal)
                        auto_trade = False
                except Exception:
                    pass  # non-critical, don't block trading

            else:
                live_stake = stake_policy.stake()
                exec_q = live.exec_quality.quality_score()
                rej_rate = live.exec_quality.rejection_rate()
                avg_lat = live.exec_quality.avg_latency_ms()
                samples = len(getattr(live.exec_quality, "events", []))
                allow_trade, reason = guardrails.allow(exec_q, rej_rate, avg_lat, samples)
                if not allow_trade:
                    summary.locked_reason = reason
                    print(f"Auto trade paused by guardrails ({reason}).")
                    _emit_event(event_jsonl, "session_kill", reason=f"guardrail:{reason}", sent=summary.sent, failed=summary.failed)
                    auto_trade = False
                    ok, msg = False, reason
                else:
                    # Rotate through configured pool to allow multi-asset trading.
                    if asset_pool:
                        asset_fixed = asset_pool[asset_idx % len(asset_pool)]
                        asset_idx += 1
                        auto.cfg.asset = asset_fixed

                    prob_up = None
                    prob_source = "fallback"
                    sniper_detail = ""
                    use_sniper = _env_bool("PO_SNIPER_MODE", "1")
                    sniper_min_conf = int(os.environ.get("PO_SNIPER_MIN_CONFLUENCE", "4"))

                    # === LAYER 1: Sniper engine (confluence-based, high selectivity) ===
                    if use_sniper and adapter and adapter.client is not None:
                        sniper_prob, sniper_detail = await sniper_probability(
                            adapter.client,
                            asset_fixed,
                            primary_tf=int(os.environ.get("PO_TIMEFRAME", "60")),
                            higher_tf=int(os.environ.get("PO_HIGHER_TIMEFRAME", "300")),
                            min_confluence=sniper_min_conf,
                        )
                        if sniper_prob is not None:
                            prob_up = sniper_prob
                            prob_source = "sniper"
                            print(f"Sniper signal: {sniper_detail}")
                        elif _env_bool("PO_SNIPER_STRICT", "1"):
                            # Sniper says no trade — in strict mode, SKIP entirely
                            if not (compact_log and beat_idx % status_every != 0):
                                print(f"SNIPER SKIP ⏸ asset={asset_fixed} {sniper_detail}")

                            # Still run settlement before continuing
                            if auto:
                                for p in auto.settlement.due():
                                    sres = await resolver.resolve(p.trade_id)
                                    if sres.resolved:
                                        auto.settlement.resolve(p.trade_id)
                                        live.on_trade_result(p.asset, sres.r_mult, {"RF": sres.r_mult > 0, "HGB": sres.r_mult > 0}, latency_ms=0.0, rejected=False)
                                        session_guard.on_result(sres.r_mult)
                                        stake_policy.on_result(sres.r_mult)
                                        prob_provider.record_outcome(p.prob_up, sres.r_mult > 0)
                                        print(f"SETTLED ✅ trade_id={p.trade_id} result={sres.status} r_mult={sres.r_mult:+.2f}")

                            beat_idx += 1
                            await asyncio.sleep(max(0.5, beat_s))
                            continue

                    # === LAYER 2: Deep brain (ML model) ===
                    if prob_up is None and deep_provider and adapter and adapter.client is not None:
                        prob_up = await deep_provider.predict_prob(
                            adapter.client,
                            asset_fixed,
                            timeframe=int(os.environ.get("PO_TIMEFRAME", "60")),
                        )
                        if prob_up is not None:
                            prob_source = "deep"
                            print(f"Deep prob_up={prob_up:.3f}")

                    # === LAYER 3: Multi-timeframe market signal ===
                    if prob_up is None and adapter and adapter.client is not None:
                        prob_up = await _market_prob_fallback(
                            adapter.client,
                            asset_fixed,
                            timeframe=int(os.environ.get("PO_TIMEFRAME", "60")),
                        )
                        if prob_up is not None and prob_up != 0.5:
                            prob_source = "market_mtf"
                        else:
                            prob_source = "market_fallback"

                    if prob_up is None:
                        prob_up = 0.5
                        prob_source = "no_data"

                    # Modulate signal by operational health via signal bridge
                    from athena.models.signal_bridge import model_probability as bridge_prob
                    prob_up = bridge_prob({
                        "market_prob": prob_up,
                        "exec_q": exec_q,
                        "rej_rate": rej_rate,
                        "model_conf": prob_provider.confidence(),
                    })

                    # Fetch payout and market context for adaptive gate
                    current_payout = await _get_payout(adapter.client if adapter else None, asset_fixed)
                    mkt_ctx = await _get_market_context(adapter.client if adapter else None, asset_fixed, timeframe=int(os.environ.get("PO_TIMEFRAME", "60")))
                    min_payout = float(os.environ.get("PO_MIN_PAYOUT", "0.80"))
                    if current_payout is None:
                        ok, msg = False, f"skip_unknown_payout:{asset_fixed}"
                    elif current_payout < min_payout:
                        ok, msg = False, f"skip_low_payout:{current_payout:.2f}<{min_payout:.2f}"
                    else:
                        live_stake = stake_policy.stake()
                        gate = evaluate_entry(
                            EntryContext(
                                prob_up=prob_up,
                                exec_q=exec_q,
                                rej_rate=rej_rate,
                                avg_latency_ms=avg_lat,
                                wr=live.wr,
                                payout=current_payout,
                                min_edge=float(os.environ.get("PO_MIN_EDGE", "0.02")),
                                dead_zone=float(os.environ.get("PO_ENTRY_DEAD_ZONE", "0.03")),
                                max_rej=float(os.environ.get("PO_ENTRY_MAX_REJ", "0.20")),
                                min_exec_q=float(os.environ.get("PO_ENTRY_MIN_EXEC_Q", "0.45")),
                                max_latency_ms=float(os.environ.get("PO_ENTRY_MAX_LAT_MS", "1800")),
                                atr_ratio=mkt_ctx.get("atr_ratio", 1.0),
                                session_score=mkt_ctx.get("session_score", 0.0),
                                min_session=float(os.environ.get("PO_MIN_SESSION_SCORE", "-0.5")),
                                calibration_offset=prob_provider.calibration_offset(),
                            )
                        )
                        if not gate.ok:
                            signal_streak = 0
                            ok, msg = False, gate.reason
                        else:
                            signal_streak += 1
                            if signal_streak < min_signal_streak:
                                ok, msg = False, f"skip_wait_streak_{signal_streak}/{min_signal_streak}"
                            else:
                                live_stake = stake_policy.stake()
                                auto.cfg.stake = live_stake
                                entry_px = await _latest_close(adapter.client if adapter else None, asset_fixed, timeframe=int(os.environ.get("PO_TIMEFRAME", "60")))
                                print(f"AUTO ORDER ▶ asset={asset_fixed} source={prob_source} prob_up={prob_up:.3f} payout={current_payout:.0%} req_prob={gate.required_prob:.3f} streak={signal_streak}/{min_signal_streak} stake={live_stake} expiry={expiry} entry_px={entry_px:.5f}" + (f" [{sniper_detail}]" if sniper_detail else ""))
                                ok, msg = await auto.maybe_place(prob_up=prob_up, entry_price=entry_px, stake_override=live_stake)
                                if ok:
                                    signal_streak = 0
                last_trade_ts = now

                if ok:
                    consec_fails = 0
                    trades_sent += 1
                    summary.sent += 1
                    parts = msg.split(":")
                    tid = parts[1] if len(parts) > 1 else ""
                    dir_from_msg = fixed_direction
                    for pseg in parts:
                        if pseg.startswith("dir="):
                            dir_from_msg = pseg.split("=", 1)[1].strip() or fixed_direction
                            break
                    print(f"AUTO ORDER SENT ✅ {msg} ({trades_sent}/{max_trades})")
                    live.exec_quality.record(ExecEvent(ok=True, latency_ms=adapter.last_latency_ms if adapter else 0.0, rejected=False))
                    journal.log_trade(_utc_now(), asset_fixed, dir_from_msg, live_stake, expiry, "sent", tid, adapter.last_latency_ms if adapter else 0.0, msg, prev_status="new", next_status="sent", transition_reason="order_accepted")
                    journal.log_status_event(_utc_now(), tid, "new", "sent", reason="order_accepted", note=msg)
                    _emit_event(event_jsonl, "order_sent", trade_id=tid, stake=live_stake, expiry=expiry)
                else:
                    is_skip = str(msg).startswith("skip_")
                    if is_skip:
                        print(f"AUTO ORDER SKIP ⏸ {msg}")
                        _emit_event(event_jsonl, "order_skipped", reason=msg)
                    else:
                        consec_fails += 1
                        summary.failed += 1
                        print(f"AUTO ORDER BLOCK/FAIL ❌ {msg}")
                        live.exec_quality.record(ExecEvent(ok=False, latency_ms=adapter.last_latency_ms if adapter else 0.0, rejected=True))
                        journal.log_trade(_utc_now(), asset_fixed, fixed_direction, live_stake, expiry, "failed", "", adapter.last_latency_ms if adapter else 0.0, msg, prev_status="new", next_status="failed", transition_reason="placement_error")
                        _emit_event(event_jsonl, "order_failed", reason=msg, consecutive_failures=consec_fails)
                        if not kill.can_trade():
                            summary.locked_reason = kill.reason
                            print(f"Auto trade safety lock engaged ({kill.reason}).")
                            _emit_event(event_jsonl, "session_kill", reason=f"kill_switch:{kill.reason}", sent=summary.sent, failed=summary.failed)
                            auto_trade = False

                        if consec_fails >= max_consec_fails:
                            summary.locked_reason = "max_consecutive_failures"
                            print(f"Auto trade fail-closed: consecutive failures reached {consec_fails}/{max_consec_fails}.")
                            _emit_event(event_jsonl, "session_kill", reason="max_consecutive_failures", sent=summary.sent, failed=summary.failed)
                            auto_trade = False

        # settlement polling hook
        if auto:
            for p in auto.settlement.due():
                sres = await resolver.resolve(p.trade_id)
                if sres.resolved:
                    auto.settlement.resolve(p.trade_id)
                    live.on_trade_result(p.asset, sres.r_mult, {"RF": sres.r_mult > 0, "HGB": sres.r_mult > 0}, latency_ms=0.0, rejected=False)
                    session_guard.on_result(sres.r_mult)
                    stake_policy.on_result(sres.r_mult)
                    prob_provider.record_outcome(p.prob_up, sres.r_mult > 0)  # calibration feedback

                    # === Track consecutive losses ===
                    if sres.r_mult > 0:
                        consec_losses = 0
                    else:
                        consec_losses += 1
                        if consec_losses >= max_consec_losses:
                            loss_cooldown_until = time.time() + loss_cooldown_s
                            print(f"⚠ {consec_losses} consecutive losses — cooling down for {loss_cooldown_s:.0f}s")
                            _emit_event(event_jsonl, "loss_cooldown", consec_losses=consec_losses, cooldown_sec=loss_cooldown_s)

                    print(f"SETTLED ✅ trade_id={p.trade_id} asset={p.asset} result={sres.status} r_mult={sres.r_mult:+.2f} note={sres.note} streak={'L' + str(consec_losses) if consec_losses > 0 else 'W'}")
                    journal.log_trade(_utc_now(), p.asset, "", stake_policy.stake(), p.expiry_s, "settled", p.trade_id, 0.0, sres.note, prev_status="sent", next_status=sres.status, transition_reason="settlement_poll")
                    journal.log_status_event(_utc_now(), p.trade_id, "sent", sres.status, reason="settlement_poll", note=sres.note)
                    _emit_event(event_jsonl, "order_settled", trade_id=p.trade_id, result=sres.status, r_mult=sres.r_mult)

            for st in auto.settlement.expire_stale(int(os.environ.get("PO_SETTLEMENT_MAX_AGE_SEC", "600"))):
                inferred = False
                if adapter and adapter.client is not None and st.entry_price > 0 and st.direction in {"call", "put"}:
                    px = await _latest_close(adapter.client, st.asset, timeframe=int(os.environ.get("PO_TIMEFRAME", "60")))
                    if px > 0:
                        win = (px > st.entry_price) if st.direction == "call" else (px < st.entry_price)
                        r_mult = float(os.environ.get("PO_DEFAULT_PAYOUT", "0.92")) if win else -1.0
                        status = "win" if win else "loss"
                        live.on_trade_result(st.asset, r_mult, {"RF": r_mult > 0, "HGB": r_mult > 0}, latency_ms=0.0, rejected=False)
                        session_guard.on_result(r_mult)
                        stake_policy.on_result(r_mult)
                        # Track consecutive losses for inferred settlements too
                        if r_mult > 0:
                            consec_losses = 0
                        else:
                            consec_losses += 1
                            if consec_losses >= max_consec_losses:
                                loss_cooldown_until = time.time() + loss_cooldown_s
                                print(f"⚠ {consec_losses} consecutive losses — cooling down for {loss_cooldown_s:.0f}s")
                        print(f"SETTLED~INFERRED trade_id={st.trade_id} asset={st.asset} dir={st.direction} entry={st.entry_price:.5f} close={px:.5f} result={status}")
                        journal.log_trade(_utc_now(), st.asset, st.direction, stake_policy.stake(), st.expiry_s, "settled", st.trade_id, 0.0, "inferred_on_timeout", prev_status="sent", next_status=status, transition_reason="settlement_timeout_infer")
                        journal.log_status_event(_utc_now(), st.trade_id, "sent", status, reason="settlement_timeout_infer", note=f"entry={st.entry_price:.5f} close={px:.5f}")
                        _emit_event(event_jsonl, "order_settled_inferred", trade_id=st.trade_id, result=status, r_mult=r_mult)
                        inferred = True

                if not inferred:
                    journal.log_status_event(_utc_now(), st.trade_id, "sent", "expired", reason="settlement_timeout", note="stale_pending_trade")
                    _emit_event(event_jsonl, "order_settlement_timeout", trade_id=st.trade_id)

            rec_every = float(os.environ.get("PO_RECONCILE_EVERY_SEC", "60"))
            if (time.time() - last_reconcile_ts) >= rec_every:
                rc = await reconcile_pending_with_broker(
                    auto.settlement,
                    resolver,
                    max_age_s=int(os.environ.get("PO_SETTLEMENT_MAX_AGE_SEC", "600")),
                )
                last_reconcile_ts = time.time()
                if rc.resolved or rc.stale_removed or rc.errors:
                    _emit_event(event_jsonl, "settlement_reconcile", resolved=rc.resolved, stale=rc.stale_removed, errors=rc.errors)

        beat_idx += 1
        if (beat_idx % status_every) == 0:
            conf = wilson_interval(getattr(live, "_wins", 0), getattr(live, "_trades", 0))
            print(live.status_text())
            pend = len(auto.settlement.pending) if auto else 0
            streak_info = f"L{consec_losses}" if consec_losses > 0 else "OK"
            cooldown_info = f" COOLDOWN {int(loss_cooldown_until - time.time())}s" if time.time() < loss_cooldown_until else ""
            print(f"Scoreboard: W={getattr(live, '_wins', 0)} L={max(0, getattr(live, '_trades', 0)-getattr(live, '_wins', 0))} settled={getattr(live, '_trades', 0)} pending={pend} streak={streak_info}{cooldown_info}")
            if not compact_log:
                print(live.diagnostics())
                print(f"wr_confidence: wr={conf.wr*100:.1f}% ci95=[{conf.lo*100:.1f},{conf.hi*100:.1f}] n={conf.n}")

        if auto_trade and trades_sent >= max_trades:
            pending_n = len(auto.settlement.pending) if auto else 0
            if pending_n > 0:
                print(f"Max trades reached; waiting settlements... pending={pending_n}")
            else:
                # === Enhanced session report ===
                wins = getattr(live, "_wins", 0)
                total = getattr(live, "_trades", 0)
                losses = total - wins
                pnl = getattr(live, "pnl", 0.0)
                wr = wins / total if total > 0 else 0.0
                conf = wilson_interval(wins, total)
                cal = prob_provider.calibration_offset()
                print("\n" + "=" * 55)
                print("       SESSION COMPLETE — FINAL REPORT")
                print("=" * 55)
                print(f"  Trades sent: {trades_sent}  |  Settled: {total}")
                print(f"  Wins: {wins}  Losses: {losses}  Win Rate: {wr:.1%}")
                print(f"  95% CI: [{conf.lo:.1%}, {conf.hi:.1%}]")
                print(f"  Net PnL: {pnl:+.2f} R")
                print(f"  Calibration offset: {cal:+.3f} ({'overconfident' if cal > 0.01 else 'underconfident' if cal < -0.01 else 'well-calibrated'})")
                if wr >= 0.58:
                    print(f"  ✅ Good session! Edge appears real.")
                elif wr >= 0.52:
                    print(f"  ⚠ Marginal — need more trades to confirm edge.")
                else:
                    print(f"  ❌ Below breakeven — review signal quality.")
                print("=" * 55)
                _emit_event(event_jsonl, "session_complete", reason="max_trades", sent=summary.sent, failed=summary.failed, wins=wins, losses=losses, wr=round(wr, 3), pnl=round(pnl, 2))
                return

        if not auto_trade and summary.locked_reason:
            print("Run summary:", summary.as_text())
            return

        await asyncio.sleep(max(1.0, beat_s))


def main():
    if load_dotenv is not None:
        # Load primary env first, then optional sniper defaults without overriding secrets.
        load_dotenv('.env')
        load_dotenv('.env.sniper', override=False)
    preset_name, preset_vals = apply_preset_from_env("PO_PRESET")
    print(f"Preset loaded: {preset_name} ({', '.join(sorted(preset_vals.keys()))})")
    print(
        "Active config:",
        f"asset={os.environ.get('PO_ASSET','EURUSD')}",
        f"expiry={os.environ.get('PO_DEFAULT_EXPIRY','60')}s",
        f"confluence={os.environ.get('PO_SNIPER_MIN_CONFLUENCE','4')}",
        f"interval={os.environ.get('PO_TRADE_INTERVAL_SEC','60')}s",
    )

    if _env_bool("PO_PREFLIGHT", "1"):
        pf = run_preflight()
        if not pf.ok:
            print("Preflight failed:", pf.checks)
            raise SystemExit(2)
        print("Preflight OK")

    _log_loaded_brain(os.environ.get("PO_MODEL_ARTIFACT", "runtime/model_artifact.json"))

    _rt, live, assets = _build_runtime()

    place_one = _env_bool("PO_PLACE_ONE", "0")
    try:
        if place_one:
            asyncio.run(_place_one_live_trade(live, assets))
            return
        asyncio.run(_run_loop(live, assets))
    except KeyboardInterrupt:
        print("\nAthena stopped by user.")


if __name__ == "__main__":
    main()
