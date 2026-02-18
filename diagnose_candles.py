"""PocketOption Candle Diagnostic — run this FIRST to debug data issues.

This script connects to PocketOption and tries every possible way to
get candle data, printing the raw response so we can see exactly what
format your version of the API returns.

Usage:
    python diagnose_candles.py

Requires: PO_SSID in .env or environment
"""
from __future__ import annotations
import asyncio
import os
import sys
import json


async def main():
    try:
        from dotenv import load_dotenv
        load_dotenv(".env")
    except ImportError:
        pass

    ssid = os.environ.get("PO_SSID", "").strip()
    asset = os.environ.get("PO_ASSET", "EURUSD_otc")
    timeframe = int(os.environ.get("PO_TIMEFRAME", "60"))

    if not ssid or "your_session" in ssid.lower():
        print("ERROR: Set PO_SSID in your .env file first")
        return

    print("=" * 60)
    print("  PocketOption Candle Diagnostic")
    print("=" * 60)
    print(f"  Asset: {asset}")
    print(f"  Timeframe: {timeframe}s")
    print()

    # Step 1: Connect
    print("[1] Connecting...")
    try:
        from BinaryOptionsToolsV2.pocketoption import PocketOptionAsync
    except ImportError:
        print("  ERROR: BinaryOptionsToolsV2 not installed")
        print("  Run: pip install BinaryOptionsToolsV2")
        return

    try:
        client = PocketOptionAsync(ssid=ssid)
        print("  Client created OK")
    except Exception as e:
        print(f"  ERROR creating client: {e}")
        return

    # Step 2: Check balance (proves connection works)
    print("\n[2] Checking balance...")
    try:
        bal = await client.balance()
        print(f"  Balance: ${bal}")
    except Exception as e:
        print(f"  ERROR: {e}")
        print("  Your SSID may be expired — get a fresh one from browser")
        return

    # Step 3: List all methods on the client
    print("\n[3] Client methods:")
    methods = sorted([m for m in dir(client) if not m.startswith("_")])
    candle_methods = [m for m in methods if any(k in m.lower() for k in ("candle", "history", "ohlc", "bar", "kline", "chart"))]
    stream_methods = [m for m in methods if any(k in m.lower() for k in ("subscribe", "stream", "listen", "watch"))]
    trade_methods = [m for m in methods if any(k in m.lower() for k in ("trade", "buy", "sell", "order"))]
    print(f"  Candle/data: {candle_methods}")
    print(f"  Stream: {stream_methods}")
    print(f"  Trade: {trade_methods}")
    print(f"  All: {methods}")

    # Step 4: Try get_candles with various arg patterns
    print("\n[4] Testing get_candles...")
    if hasattr(client, "get_candles"):
        patterns = [
            ("get_candles(asset, tf)", lambda: client.get_candles(asset, timeframe)),
            ("get_candles(asset, tf, 500)", lambda: client.get_candles(asset, timeframe, 500)),
            ("get_candles(asset, tf, tf*500)", lambda: client.get_candles(asset, timeframe, timeframe * 500)),
            ("get_candles(asset, tf, 300)", lambda: client.get_candles(asset, timeframe, 300)),
        ]

        for label, fn in patterns:
            print(f"\n  Trying {label}...")
            try:
                raw = fn()
                if hasattr(raw, "__await__"):
                    raw = await asyncio.wait_for(raw, timeout=15.0)

                print(f"    Type: {type(raw).__name__}")

                if isinstance(raw, (list, tuple)):
                    print(f"    Length: {len(raw)}")
                    if raw:
                        first = raw[0]
                        print(f"    First item type: {type(first).__name__}")
                        print(f"    First item: {_safe_str(first)}")
                        if len(raw) > 1:
                            print(f"    Last item:  {_safe_str(raw[-1])}")

                        # Try to parse first item
                        parsed = _try_parse(first)
                        if parsed:
                            print(f"    PARSED OK: O={parsed[0]}, H={parsed[1]}, L={parsed[2]}, C={parsed[3]}")
                        else:
                            print(f"    PARSE FAILED — need to add handler for this format")

                        # If it's objects, list their attributes
                        if hasattr(first, "__dict__"):
                            print(f"    Attributes: {list(first.__dict__.keys())}")
                        elif hasattr(first, "__slots__"):
                            print(f"    Slots: {list(first.__slots__)}")

                elif isinstance(raw, dict):
                    print(f"    Keys: {list(raw.keys())}")
                    for k, v in raw.items():
                        if isinstance(v, (list, tuple)):
                            print(f"    raw['{k}'] = list[{len(v)}]")
                            if v:
                                print(f"      first: {_safe_str(v[0])}")
                        else:
                            print(f"    raw['{k}'] = {type(v).__name__}: {_safe_str(v)}")

                elif isinstance(raw, str):
                    print(f"    String length: {len(raw)}")
                    print(f"    Preview: {raw[:300]}")
                    # Try JSON parse
                    try:
                        parsed = json.loads(raw)
                        print(f"    JSON parse OK: {type(parsed).__name__}")
                        if isinstance(parsed, list) and parsed:
                            print(f"    First JSON item: {_safe_str(parsed[0])}")
                    except Exception:
                        print(f"    Not valid JSON")

                else:
                    print(f"    Value: {_safe_str(raw)}")
                    if hasattr(raw, "__dict__"):
                        print(f"    Attributes: {list(raw.__dict__.keys())}")

            except asyncio.TimeoutError:
                print(f"    TIMEOUT (15s)")
            except TypeError as e:
                print(f"    TypeError: {e}")
            except Exception as e:
                print(f"    ERROR: {type(e).__name__}: {e}")
    else:
        print("  Client has NO get_candles method!")
        print("  Available methods:", [m for m in dir(client) if not m.startswith("_")])

    # Step 5: Try subscribe/stream methods
    print("\n[5] Testing stream methods...")
    for method_name in ("subscribe_symbol", "subscribe_asset", "subscribe"):
        fn = getattr(client, method_name, None)
        if fn is None:
            continue

        print(f"\n  Trying {method_name}...")
        for args_label, args in [
            (f"({asset}, {timeframe})", (asset, timeframe)),
            (f"({asset},)", (asset,)),
        ]:
            try:
                result = fn(*args)
                if hasattr(result, "__await__"):
                    result = await asyncio.wait_for(result, timeout=8.0)

                print(f"    {method_name}{args_label} -> {type(result).__name__}")

                if hasattr(result, "__aiter__"):
                    print(f"    Async iterator! Collecting 5 items...")
                    count = 0
                    async for item in result:
                        print(f"      item {count}: {type(item).__name__}: {_safe_str(item)}")
                        parsed = _try_parse(item)
                        if parsed:
                            print(f"        PARSED: O={parsed[0]}, H={parsed[1]}, L={parsed[2]}, C={parsed[3]}")
                        count += 1
                        if count >= 5:
                            break
                    break  # found working args, skip other patterns
                elif isinstance(result, (list, tuple)):
                    print(f"    List of {len(result)} items")
                    if result:
                        print(f"      first: {_safe_str(result[0])}")
                    break

            except TypeError as e:
                print(f"    {method_name}{args_label} -> TypeError: {e}")
            except asyncio.TimeoutError:
                print(f"    {method_name}{args_label} -> TIMEOUT")
            except Exception as e:
                print(f"    {method_name}{args_label} -> {type(e).__name__}: {e}")

    # Step 6: Try alternative asset names
    print("\n[6] Trying alternative asset names...")
    alt_names = [asset]
    base = asset.upper().replace("_OTC", "").replace("/", "")
    if len(base) == 6:
        alt_names.extend([
            f"{base[:3]}/{base[3:]}_otc",
            f"{base[:3]}/{base[3:]}",
            f"{base}_otc",
            base,
            f"#1#{asset}",  # some versions prefix with #N#
        ])
    # Dedupe
    seen = set()
    unique = []
    for a in alt_names:
        if a not in seen:
            seen.add(a)
            unique.append(a)

    for a in unique:
        if a == asset:
            continue  # already tried above
        try:
            raw = client.get_candles(a, timeframe)
            if hasattr(raw, "__await__"):
                raw = await asyncio.wait_for(raw, timeout=8.0)
            n = len(raw) if isinstance(raw, (list, tuple)) else 0
            if n > 0:
                print(f"  {a}: {n} candles ✓")
            else:
                print(f"  {a}: empty")
        except Exception as e:
            print(f"  {a}: {type(e).__name__}: {e}")

    print("\n" + "=" * 60)
    print("DONE. Share the output above so I can fix the parser.")
    print("=" * 60)


def _safe_str(obj, limit=250):
    """Safe string representation, truncated."""
    try:
        s = repr(obj)
    except Exception:
        s = str(type(obj))
    return s[:limit] + "..." if len(s) > limit else s


def _try_parse(item):
    """Try to extract (O, H, L, C) from a single candle item."""
    try:
        if isinstance(item, dict):
            for o_key in ("open", "o", "openPrice", "Open"):
                if o_key in item:
                    o = float(item[o_key])
                    for h_key in ("high", "h", "max", "High"):
                        if h_key in item:
                            h = float(item[h_key])
                            break
                    else:
                        return None
                    for l_key in ("low", "l", "min", "Low"):
                        if l_key in item:
                            l = float(item[l_key])
                            break
                    else:
                        return None
                    for c_key in ("close", "c", "closePrice", "Close"):
                        if c_key in item:
                            c = float(item[c_key])
                            return (o, h, l, c)
                    return None
            return None

        if isinstance(item, (list, tuple)):
            if len(item) >= 5:
                return (float(item[1]), float(item[2]), float(item[3]), float(item[4]))
            if len(item) >= 4:
                return (float(item[0]), float(item[1]), float(item[2]), float(item[3]))
            return None

        # Object with attributes
        if hasattr(item, "open") and hasattr(item, "close"):
            o = float(item.open)
            h = float(getattr(item, "high", getattr(item, "max", o)))
            l = float(getattr(item, "low", getattr(item, "min", o)))
            c = float(item.close)
            return (o, h, l, c)

    except (TypeError, ValueError):
        return None
    return None


if __name__ == "__main__":
    asyncio.run(main())
