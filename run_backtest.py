"""Pre-flight backtest: test your config against recent market data BEFORE trading.

Run this before each session to validate the sniper engine on the most
recent candle data.  Shows you what WR you would have gotten.

Usage:
    python run_backtest.py

Requires: PO_SSID set in .env (needs broker connection to fetch candles)
If no connection available, runs on synthetic data as demo.

Troubleshooting:
    PO_BACKTEST_DEBUG=1  — show raw API responses for debugging
    PO_BACKTEST_DEMO=1   — skip broker, use synthetic data
"""
from __future__ import annotations

import asyncio
import os
import sys
import time


def _env_bool(name: str, default: str = "0") -> bool:
    return os.environ.get(name, default).strip().lower() in {"1", "true", "yes", "on"}


async def _debug_candle_fetch(client, asset: str, timeframe: int):
    """Debug helper: try every known way to get candles and print what comes back."""
    print(f"\n  [DEBUG] Probing candle API for {asset} TF={timeframe}...")

    # Check what methods the client has
    methods = [m for m in dir(client) if not m.startswith("_") and callable(getattr(client, m, None))]
    candle_methods = [m for m in methods if any(k in m.lower() for k in ("candle", "history", "ohlc", "bar", "subscribe", "stream"))]
    print(f"  [DEBUG] Client type: {type(client).__name__}")
    print(f"  [DEBUG] Candle-related methods: {candle_methods}")

    if hasattr(client, "get_candles"):
        for label, args in [
            ("(asset, tf)", (asset, int(timeframe))),
            ("(asset, tf, 500)", (asset, int(timeframe), 500)),
            ("(asset, tf, tf*500)", (asset, int(timeframe), int(500 * timeframe))),
        ]:
            try:
                raw = client.get_candles(*args)
                if hasattr(raw, "__await__"):
                    raw = await asyncio.wait_for(raw, timeout=10.0)

                raw_type = type(raw).__name__
                if isinstance(raw, (list, tuple)):
                    print(f"  [DEBUG] get_candles{label} -> {raw_type}[{len(raw)}]")
                    if raw:
                        print(f"  [DEBUG]   first item type: {type(raw[0]).__name__}")
                        print(f"  [DEBUG]   first item: {str(raw[0])[:200]}")
                        if len(raw) > 1:
                            print(f"  [DEBUG]   last item:  {str(raw[-1])[:200]}")
                elif isinstance(raw, dict):
                    print(f"  [DEBUG] get_candles{label} -> dict keys={list(raw.keys())[:10]}")
                    for k, v in raw.items():
                        if isinstance(v, (list, tuple)):
                            print(f"  [DEBUG]   raw['{k}'] -> list[{len(v)}]")
                            if v:
                                print(f"  [DEBUG]     first: {str(v[0])[:150]}")
                            break
                elif isinstance(raw, str):
                    print(f"  [DEBUG] get_candles{label} -> string len={len(raw)}")
                    print(f"  [DEBUG]   preview: {raw[:200]}")
                else:
                    print(f"  [DEBUG] get_candles{label} -> {raw_type}: {str(raw)[:200]}")
            except asyncio.TimeoutError:
                print(f"  [DEBUG] get_candles{label} -> TIMEOUT")
            except Exception as e:
                print(f"  [DEBUG] get_candles{label} -> ERROR: {e}")
    else:
        print(f"  [DEBUG] Client has no get_candles method!")

    for method_name in ("subscribe_symbol", "subscribe_asset", "subscribe"):
        fn = getattr(client, method_name, None)
        if fn is None:
            continue
        print(f"  [DEBUG] Trying {method_name}...")
        try:
            try:
                stream = fn(asset, int(timeframe))
            except TypeError:
                stream = fn(asset)
            if hasattr(stream, "__await__"):
                stream = await asyncio.wait_for(stream, timeout=5.0)

            if hasattr(stream, "__aiter__"):
                count = 0
                async for item in stream:
                    print(f"  [DEBUG]   {method_name} item type={type(item).__name__}: {str(item)[:150]}")
                    count += 1
                    if count >= 3:
                        break
                print(f"  [DEBUG]   {method_name} yielded {count} items")
            else:
                print(f"  [DEBUG]   {method_name} returned {type(stream).__name__} (not async iterable)")
        except Exception as e:
            print(f"  [DEBUG]   {method_name} error: {e}")

    print()


async def main():
    try:
        from dotenv import load_dotenv
        load_dotenv(".env")
        load_dotenv(".env.sniper", override=False)
    except ImportError:
        pass

    asset = os.environ.get("PO_ASSET", "EURUSD")
    timeframe = int(os.environ.get("PO_TIMEFRAME", "60"))
    expiry = int(os.environ.get("PO_DEFAULT_EXPIRY", "300"))
    debug = _env_bool("PO_BACKTEST_DEBUG", "0")

    # Sanity: expiry should be at least 5 bars for meaningful signals
    min_expiry = timeframe * 5
    if expiry < min_expiry:
        print(f"  ⚠ PO_DEFAULT_EXPIRY={expiry}s is only {expiry // timeframe} bar(s) at TF={timeframe}s")
        print(f"    Overriding to {min_expiry}s (5 bars) for backtest")
        expiry = min_expiry

    print("=" * 50)
    print("  AthenaAI Sniper - Pre-Flight Backtest")
    print("=" * 50)
    print()

    client = None
    ssid = os.environ.get("PO_SSID", "").strip()
    if ssid and any(x in ssid.lower() for x in ("your_session", "changeme", "replace_me", "xxx")):
        ssid = ""

    if ssid and not _env_bool("PO_BACKTEST_DEMO"):
        print(f"Connecting to PocketOption...")
        try:
            from athena.execution.pocketoption_adapter import PocketOptionAdapter
            from athena.execution.connectivity import PocketOptionConnectivity
            adapter = PocketOptionAdapter(ssid=ssid)
            conn = PocketOptionConnectivity(adapter)
            ok = await conn.connect_with_retry(asset=asset, timeframe=timeframe, warmup_candles=120)
            if not ok:
                raise RuntimeError(f"connect failed: {conn.state.last_error_class}: {conn.state.last_error}")
            client = adapter.client
            print(f"  Connected OK")

            try:
                bal = await adapter.balance()
                print(f"  Balance: ${bal:.2f}")
            except Exception:
                pass

        except Exception as e:
            print(f"  Connection failed: {e}")
            print(f"  Falling back to demo mode\n")

    if client is not None:
        from athena.models.market_signal import fetch_ohlc

        if debug:
            await _debug_candle_fetch(client, asset, timeframe)

        print(f"\nFetching {asset} candles (TF={timeframe}s)...")

        fetch_min = int(os.environ.get("PO_BACKTEST_MIN_CANDLES", "300"))

        # Try primary asset and common aliases
        asset_names = [asset]
        base = asset.upper().replace("_OTC", "").replace("/", "")
        if "/" not in asset and len(base) == 6:
            asset_names.append(f"{base[:3]}/{base[3:]}_otc")
            asset_names.append(f"{base[:3]}/{base[3:]}")
        if not asset.lower().endswith("_otc"):
            asset_names.append(f"{asset}_otc")

        seen = set()
        unique_names = []
        for a in asset_names:
            if a not in seen:
                seen.add(a)
                unique_names.append(a)

        ohlc = []
        chosen_asset = asset
        for a in unique_names:
            print(f"  Trying {a}...")
            try:
                got = await asyncio.wait_for(
                    fetch_ohlc(client, a, timeframe, min_candles=fetch_min),
                    timeout=25.0,
                )
            except asyncio.TimeoutError:
                print(f"    timeout")
                got = []
            except Exception as e:
                print(f"    error: {e}")
                got = []

            if got:
                ohlc = got
                chosen_asset = a
                print(f"    Got {len(ohlc)} candles!")
                break
            else:
                print(f"    0 candles")

        if not ohlc and not debug:
            print(f"\n  No candles received. Running diagnostics...")
            await _debug_candle_fetch(client, asset, timeframe)
            print("  TIP: Set PO_BACKTEST_DEBUG=1 for debug on every run")

        asset = chosen_asset

        if len(ohlc) >= 80:
            from athena.tools.backtest_sniper import backtest_on_ohlc, backtest_sweep

            expiry_bars = max(1, expiry // timeframe)
            min_conf = int(os.environ.get("PO_SNIPER_MIN_CONFLUENCE", "4"))
            lookback = 60  # indicators need at most MA50

            testable = len(ohlc) - lookback - expiry_bars
            print(f"\n  Candles: {len(ohlc)} | Lookback: {lookback} | Expiry: {expiry_bars} bars ({expiry}s)")
            print(f"  Testable bars: {testable}")
            if testable < 10:
                print(f"  ⚠ Very few testable bars. Results may not be statistically meaningful.")

            if len(ohlc) >= 120:
                print(f"\nRunning sweep on {len(ohlc)} candles from {asset}...")
                print(backtest_sweep(ohlc, asset))

            print(f"\n--- Your config: expiry={expiry}s ({expiry_bars} bars), confluence={min_conf} ---")
            result = backtest_on_ohlc(ohlc, asset, expiry_bars=expiry_bars, min_confluence=min_conf)
            print(result.summary())

            if result.signals == 0:
                print("\n  ⚠ Zero signals — trying with relaxed confluence (3)...")
                result2 = backtest_on_ohlc(ohlc, asset, expiry_bars=expiry_bars, min_confluence=3)
                print(result2.summary())

                if result2.signals == 0:
                    print("\n  ⚠ Still zero signals — trying with confluence=2...")
                    result3 = backtest_on_ohlc(ohlc, asset, expiry_bars=expiry_bars, min_confluence=2)
                    print(result3.summary())
        else:
            print(f"\n  ERROR: Could not fetch enough candle data ({len(ohlc)} candles).")
            print(f"  Possible causes:")
            print(f"    - PO_SSID expired (get a fresh one from browser)")
            print(f"    - Asset name wrong (try: EURUSD_otc, EUR/USD_otc)")
            print(f"    - Network/firewall blocking WebSocket")
            print(f"    - BinaryOptionsToolsV2 version mismatch")
            print(f"\n  Run with PO_BACKTEST_DEBUG=1 for detailed API diagnostics")
            print(f"  Or set PO_BACKTEST_DEMO=1 to test with synthetic data")

    else:
        # === Demo mode ===
        import random, math
        print("Running on synthetic demo data (set PO_SSID for live data)")
        print()

        random.seed(int(os.environ.get("PO_BACKTEST_SEED", "42")))
        ohlc = []
        base = 1.1000

        for i in range(10000):
            phase = math.sin(i / 300) + 0.5 * math.sin(i / 73) + 0.3 * math.sin(i / 17)
            if phase > 0.5:
                drift, vol = 0.00008, 0.00035
            elif phase < -0.5:
                drift, vol = -0.00008, 0.00035
            else:
                drift, vol = 0.00001 * random.gauss(0, 1), 0.0004

            noise = random.gauss(0, vol)
            o = base
            c = base + drift + noise
            h = max(o, c) + abs(random.gauss(0, vol * 0.6))
            l = min(o, c) - abs(random.gauss(0, vol * 0.6))
            ohlc.append((o, h, l, c))
            base = c

        from athena.tools.backtest_sniper import backtest_on_ohlc, backtest_sweep

        print(backtest_sweep(ohlc, asset))

        expiry_bars = max(1, expiry // timeframe)
        min_conf = int(os.environ.get("PO_SNIPER_MIN_CONFLUENCE", "4"))

        print(f"\n--- Config: expiry={expiry}s ({expiry_bars} bars), confluence={min_conf} ---")
        result = backtest_on_ohlc(ohlc, asset, expiry_bars=expiry_bars, min_confluence=min_conf)
        print(result.summary())

    print("\n" + "=" * 50)
    print("RECOMMENDATION:")
    print("  1. Use expiry >= 300s (5 minutes) minimum")
    print("  2. Confluence >= 4 layers agreeing")
    print("  3. Only trade trending regimes")
    print("  4. Run this backtest before EVERY session")
    print("=" * 50)


if __name__ == "__main__":
    asyncio.run(main())
