"""Offline backtester for sniper engine.

Fetches recent candle data from PocketOption and simulates what the
sniper engine WOULD have done.  Reports win rate, trade count, and
per-signal breakdown.

Usage (standalone):
    python -m athena.tools.backtest_sniper --asset EURUSD_otc --expiry 300

Usage (from bot, after connecting):
    from athena.tools.backtest_sniper import run_backtest
    results = await run_backtest(client, "EURUSD_otc", expiry_s=300)
"""
from __future__ import annotations

import asyncio
import math
import time
from dataclasses import dataclass, field


@dataclass
class BacktestTrade:
    bar_idx: int
    direction: str       # "call" or "put"
    entry_price: float
    exit_price: float
    won: bool
    source: str          # signal source detail
    confluence: int
    regime: str


@dataclass  
class BacktestResult:
    asset: str
    expiry_bars: int      # how many bars forward to check outcome
    total_bars: int
    signals: int          # how many times sniper fired
    trades: list[BacktestTrade] = field(default_factory=list)
    
    @property
    def wins(self) -> int:
        return sum(1 for t in self.trades if t.won)
    
    @property
    def losses(self) -> int:
        return sum(1 for t in self.trades if not t.won)
    
    @property
    def win_rate(self) -> float:
        return self.wins / len(self.trades) if self.trades else 0.0
    
    @property
    def trade_frequency(self) -> float:
        """Fraction of bars that produced a trade."""
        return self.signals / self.total_bars if self.total_bars else 0.0
    
    def ev(self, payout: float = 0.92) -> float:
        wr = self.win_rate
        return wr * payout - (1 - wr)
    
    def summary(self, payout: float = 0.92) -> str:
        lines = [
            f"=== Backtest: {self.asset} | expiry={self.expiry_bars} bars ===",
            f"Bars analyzed: {self.total_bars}",
            f"Signals fired: {self.signals} ({self.trade_frequency:.1%} of bars)",
            f"Wins: {self.wins} | Losses: {self.losses} | Total: {len(self.trades)}",
            f"Win Rate: {self.win_rate:.1%}",
            f"EV per trade (at {payout:.0%} payout): {self.ev(payout):+.4f}",
        ]
        if self.ev(payout) > 0 and len(self.trades) >= 5:
            lines.append(f"✅ PROFITABLE — edge of {self.ev(payout):.4f} per unit risked")
        elif len(self.trades) < 5:
            lines.append(f"⚠ Too few trades for meaningful statistics")
        else:
            lines.append(f"❌ NOT PROFITABLE at this payout")
        
        # Show diagnostics
        diag = getattr(self, "_diag", None)
        if diag:
            lines.append(f"\n--- Engine Diagnostics ---")
            lines.append(f"  Bars tested: {diag.get('bars_tested', '?')}")
            lines.append(f"  Max confluence seen: {diag.get('max_confluence', '?')}/6")
            lines.append(f"  Near misses (conf-1): {diag.get('near_misses', 0)}")
            
            regimes = diag.get("regimes", {})
            if regimes:
                parts = [f"{k}={v}" for k, v in sorted(regimes.items(), key=lambda x: -x[1])]
                lines.append(f"  Market regimes: {', '.join(parts)}")
            
            layer_votes = diag.get("layer_votes", {})
            if layer_votes:
                lines.append(f"  Layer activity:")
                for layer in ["trend", "momentum", "candle", "regime", "reversion", "higher_tf"]:
                    votes = layer_votes.get(layer, {})
                    if votes:
                        parts = [f"{d}={n}" for d, n in sorted(votes.items(), key=lambda x: -x[1])]
                        lines.append(f"    {layer:12s}: {', '.join(parts)}")
        
        if self.signals == 0 and diag:
            mc = diag.get("max_confluence", 0)
            nm = diag.get("near_misses", 0)
            if mc < 3:
                lines.append(f"\n  💡 Max confluence was only {mc}. Layers rarely agree on 1-min data.")
                lines.append(f"     Consider: longer timeframe (TF=300), or reduce min_confluence to 3.")
            elif nm > 0:
                lines.append(f"\n  💡 {nm} near-misses at confluence={mc}. Lowering threshold by 1 may help.")
        
        # Breakdown by regime
        if self.trades:
            from collections import Counter
            regimes = Counter(t.regime for t in self.trades)
            lines.append(f"\nBy regime:")
            for regime, count in regimes.most_common():
                regime_wins = sum(1 for t in self.trades if t.regime == regime and t.won)
                regime_wr = regime_wins / count if count else 0
                lines.append(f"  {regime}: {regime_wins}/{count} = {regime_wr:.1%}")
            
            # Breakdown by confluence level
            confluences = Counter(t.confluence for t in self.trades)
            lines.append(f"\nBy confluence:")
            for conf, count in sorted(confluences.items()):
                conf_wins = sum(1 for t in self.trades if t.confluence == conf and t.won)
                conf_wr = conf_wins / count if count else 0
                lines.append(f"  {conf} layers: {conf_wins}/{count} = {conf_wr:.1%}")
        
        return "\n".join(lines)


def backtest_on_ohlc(
    ohlc: list[tuple[float, float, float, float]],
    asset: str = "TEST",
    expiry_bars: int = 5,
    min_confluence: int = 4,
    higher_tf_ratio: int = 5,
    min_gap_bars: int = 5,
) -> BacktestResult:
    """Run sniper engine backtest on pre-loaded OHLC data.
    
    Args:
        ohlc: List of (open, high, low, close) tuples, one per bar.
        expiry_bars: How many bars forward to check the outcome.
                     If primary TF is 1min and you want 5min expiry, use 5.
        min_confluence: Minimum agreeing layers to trade.
        higher_tf_ratio: Aggregate this many primary bars into one higher TF bar.
        min_gap_bars: Minimum bars between consecutive trades.
    """
    from athena.models.sniper_engine import SniperEngine
    
    engine = SniperEngine(min_confluence=min_confluence)
    result = BacktestResult(asset=asset, expiry_bars=expiry_bars, total_bars=len(ohlc), signals=0)
    
    # Indicators need at most 50 bars (MA50 is the longest).
    # Use 60 as lookback to be safe, leaving maximum bars for testing.
    lookback = 60
    if len(ohlc) < lookback + expiry_bars + 5:
        # Not enough data for any meaningful analysis
        return result
    last_trade_bar = -999

    # Diagnostic tracking: what is the engine seeing?
    max_confluence_seen = 0
    regime_counts: dict[str, int] = {}
    layer_vote_counts: dict[str, dict[str, int]] = {}  # layer -> direction -> count
    near_miss_count = 0  # confluence was 1 below threshold
    
    for i in range(lookback, len(ohlc) - expiry_bars):
        # Enforce minimum gap between trades
        if i - last_trade_bar < min_gap_bars:
            continue
        
        # Primary TF: last `lookback` bars
        primary = ohlc[max(0, i - lookback):i + 1]
        
        # Build higher TF by aggregating
        higher = []
        for j in range(0, len(primary) - higher_tf_ratio + 1, higher_tf_ratio):
            chunk = primary[j:j + higher_tf_ratio]
            ho = chunk[0][0]
            hh = max(c[1] for c in chunk)
            hl = min(c[2] for c in chunk)
            hc = chunk[-1][3]
            higher.append((ho, hh, hl, hc))
        
        # Run sniper engine
        signal = engine.evaluate(primary, higher if len(higher) >= 20 else None)

        # Track diagnostics
        if signal.confluence > max_confluence_seen:
            max_confluence_seen = signal.confluence
        if signal.regime:
            regime_counts[signal.regime] = regime_counts.get(signal.regime, 0) + 1
        for v in signal.votes:
            if v.layer not in layer_vote_counts:
                layer_vote_counts[v.layer] = {}
            d = v.direction
            layer_vote_counts[v.layer][d] = layer_vote_counts[v.layer].get(d, 0) + 1
        if signal.confluence == min_confluence - 1:
            near_miss_count += 1
        
        if not signal.trade:
            continue
        
        result.signals += 1
        
        # Determine outcome: check price after expiry_bars
        entry_price = ohlc[i][3]  # close of signal bar
        exit_price = ohlc[i + expiry_bars][3]  # close after expiry
        
        if signal.direction == "call":
            won = exit_price > entry_price
        else:  # put
            won = exit_price < entry_price
        
        detail = " | ".join(
            f"{v.layer}={v.direction}" 
            for v in signal.votes if v.direction != "abstain"
        )
        
        result.trades.append(BacktestTrade(
            bar_idx=i,
            direction=signal.direction,
            entry_price=entry_price,
            exit_price=exit_price,
            won=won,
            source=detail,
            confluence=signal.confluence,
            regime=signal.regime,
        ))
        
        last_trade_bar = i
    
    # Store diagnostics on the result for external display
    result._diag = {
        "max_confluence": max_confluence_seen,
        "near_misses": near_miss_count,
        "regimes": regime_counts,
        "layer_votes": layer_vote_counts,
        "bars_tested": max(0, len(ohlc) - expiry_bars - lookback),
    }

    return result


async def fetch_and_backtest(
    client,
    asset: str,
    timeframe: int = 60,
    expiry_s: int = 300,
    min_confluence: int = 4,
    candle_count: int = 2000,
) -> BacktestResult | None:
    """Fetch candles from broker and run backtest.
    
    Args:
        client: PocketOption client with get_candles()
        asset: e.g. "EURUSD_otc"
        timeframe: candle timeframe in seconds
        expiry_s: trade expiry in seconds
        min_confluence: sniper engine threshold
        candle_count: how many candles to fetch
    """
    from athena.models.market_signal import fetch_ohlc
    
    ohlc = await fetch_ohlc(client, asset, timeframe, min_candles=candle_count)
    if len(ohlc) < 300:
        print(f"Not enough data: got {len(ohlc)} candles, need 300+")
        return None
    
    expiry_bars = max(1, expiry_s // timeframe)
    higher_tf_ratio = max(2, 300 // timeframe)  # aggregate to ~5min
    
    print(f"Running backtest: {len(ohlc)} candles, expiry={expiry_bars} bars, confluence>={min_confluence}")
    
    result = backtest_on_ohlc(
        ohlc, asset, 
        expiry_bars=expiry_bars,
        min_confluence=min_confluence,
        higher_tf_ratio=higher_tf_ratio,
    )
    
    return result


def backtest_sweep(
    ohlc: list[tuple[float, float, float, float]],
    asset: str = "TEST",
) -> str:
    """Test multiple configurations and show which works best.
    
    Sweeps across expiry lengths and confluence thresholds to find
    the optimal configuration for this data.
    """
    lines = ["=== CONFIGURATION SWEEP ===", ""]
    lines.append(f"{'Expiry':>8} {'Conf':>5} {'Trades':>7} {'Wins':>5} {'WR':>7} {'EV@92%':>8} {'Freq':>6}")
    lines.append("-" * 55)
    
    best_ev = -999
    best_config = ""
    
    for expiry_bars in [1, 3, 5, 10, 15]:
        for min_conf in [3, 4, 5]:
            result = backtest_on_ohlc(
                ohlc, asset,
                expiry_bars=expiry_bars,
                min_confluence=min_conf,
            )
            
            ev = result.ev(0.92)
            wr = result.win_rate
            freq = result.trade_frequency
            n = len(result.trades)
            w = result.wins
            
            marker = ""
            if ev > best_ev and n >= 10:
                best_ev = ev
                best_config = f"expiry={expiry_bars} conf={min_conf}"
                marker = " ← BEST"
            
            lines.append(
                f"{expiry_bars:>8} {min_conf:>5} {n:>7} {w:>5} "
                f"{wr:>6.1%} {ev:>+7.4f} {freq:>5.1%}{marker}"
            )
    
    lines.append("")
    if best_ev > 0:
        lines.append(f"✅ Best config: {best_config} (EV={best_ev:+.4f})")
    else:
        lines.append(f"❌ No profitable configuration found on this data")
    
    return "\n".join(lines)


# ── CLI entry point ──────────────────────────────────────────────────────────

if __name__ == "__main__":
    import argparse
    import random
    
    parser = argparse.ArgumentParser(description="Backtest sniper engine")
    parser.add_argument("--asset", default="EURUSD_otc")
    parser.add_argument("--expiry", type=int, default=5, help="Expiry in bars")
    parser.add_argument("--confluence", type=int, default=4)
    parser.add_argument("--demo", action="store_true", help="Run on synthetic data")
    parser.add_argument("--bars", type=int, default=5000)
    args = parser.parse_args()
    
    if args.demo:
        # Generate synthetic data with regime changes
        print("Generating synthetic data with trending + ranging regimes...")
        random.seed(42)
        ohlc = []
        base = 1.1000
        
        for i in range(args.bars):
            # Alternate between trending and ranging
            phase = (i // 500) % 4
            if phase in [0, 2]:  # trending
                drift = 0.0002 * (1 if phase == 0 else -1)
                vol = 0.0003
            else:  # ranging
                drift = 0.0
                vol = 0.0002
            
            noise = random.gauss(0, vol)
            o = base
            c = base + drift + noise
            h = max(o, c) + abs(random.gauss(0, vol * 0.5))
            l = min(o, c) - abs(random.gauss(0, vol * 0.5))
            ohlc.append((o, h, l, c))
            base = c
        
        print(f"Generated {len(ohlc)} bars\n")
        
        # Run sweep
        print(backtest_sweep(ohlc, args.asset))
        
        print("\n")
        
        # Run detailed backtest with best-guess config
        result = backtest_on_ohlc(ohlc, args.asset, expiry_bars=args.expiry, min_confluence=args.confluence)
        print(result.summary())
    else:
        print("Use --demo for synthetic data, or call fetch_and_backtest() with a live client")
