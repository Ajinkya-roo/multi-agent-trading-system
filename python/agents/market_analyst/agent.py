"""
Market Analyst Agent

Consumes real-time OHLCV candles and produces structured MarketAnalysis.
Implements ICT (Inner Circle Trader) concepts: order blocks, fair value gaps,
liquidity pools, sweeps, kill zones, premium/discount zones.
Also computes: market regime (TRENDING/SIDEWAYS/VOLATILE), PDH/PDL, 4H trend.

Subscribes to: feeds:candles:{symbol}:*  (pattern match — all symbols, all timeframes)
Publishes to:  market:analysis:{symbol}:{tf}
Persists to:   Redis Hash  market:latest_analysis:{symbol}  (for dashboard REST API)
"""
import asyncio, json
from collections import defaultdict
from datetime import datetime, timezone, timedelta
import pandas as pd
from ..base_agent import BaseAgent
from ...core.models import Message, MarketAnalysis
from ...core.enums import Timeframe
from .support_resistance import detect_sr_zones, detect_market_structure
from .liquidity_engine import (
    detect_order_blocks, detect_fair_value_gaps, detect_liquidity_pools,
    detect_liquidity_sweep, get_premium_discount_zone,
    obs_to_price_zones, fvgs_to_price_zones, _calculate_atr,
)
from .price_action import analyze_last_candle
from .kill_zones import get_active_kill_zone
from .regime_detector import detect_regime

IST = timezone(timedelta(hours=5, minutes=30))


class MarketAnalystAgent(BaseAgent):
    """
    The eyes and ears of the trading system.
    Converts raw price data into structured market intelligence.
    """

    def __init__(self):
        super().__init__(agent_id="market_analyst_01", agent_type="market_analyst")
        self._candle_buffers: dict[str, dict[str, list]] = defaultdict(lambda: defaultdict(list))
        self._4h_buffers:     dict[str, list]            = defaultdict(list)
        self._4h_accum:       dict[str, list]            = defaultdict(list)
        self._max_buffer_size = 500

    async def setup(self):
        await self._bus.subscribe_pattern("feeds:candles:*", self._on_candle)
        self.set_activity("Listening for price feeds")

    async def run(self):
        while self._running:
            await asyncio.sleep(1)

    async def _on_candle(self, msg: Message):
        try:
            candle = msg.payload
            symbol = candle["symbol"]
            tf     = candle["timeframe"]

            buf = self._candle_buffers[symbol][tf]
            buf.append(candle)
            if len(buf) > self._max_buffer_size:
                buf.pop(0)

            if tf == "1h":
                self._accumulate_4h(symbol, candle)

            # Skip publishing during historical replay — stale zones cause false signals
            if candle.get("replay"):
                return

            if tf in ("15m", "1h", "1d") and len(buf) >= 50:
                self.set_activity(f"Analyzing {symbol} {tf} ({len(buf)} candles)")
                analysis = await self._run_analysis(symbol, tf, buf)
                if analysis:
                    payload = analysis.model_dump(mode="json")
                    await self.publish(f"market:analysis:{symbol}",      payload)
                    await self.publish(f"market:analysis:{symbol}:{tf}", payload)
                    await self._bus.set_state(
                        f"market:latest_analysis:{symbol}", tf, json.dumps(payload)
                    )
                    await self._bus._pub.expire(f"market:latest_analysis:{symbol}", 7200)

        except Exception as e:
            self.logger.error("Candle processing error", error=str(e))

    def _accumulate_4h(self, symbol: str, candle_1h: dict):
        """Build 4H bars by aggregating 4 consecutive 1H candles."""
        acc = self._4h_accum[symbol]
        acc.append(candle_1h)
        if len(acc) >= 4:
            bar = {
                "symbol":    symbol,
                "timeframe": "4h",
                "timestamp": acc[-1]["timestamp"],
                "open":      acc[0]["open"],
                "high":      max(c["high"] for c in acc),
                "low":       min(c["low"]  for c in acc),
                "close":     acc[-1]["close"],
                "volume":    sum(c.get("volume", 0) for c in acc),
                "replay":    acc[-1].get("replay", False),
            }
            buf = self._4h_buffers[symbol]
            buf.append(bar)
            if len(buf) > self._max_buffer_size:
                buf.pop(0)
            self._4h_accum[symbol] = []

    def _get_4h_trend(self, symbol: str) -> str:
        buf = self._4h_buffers[symbol]
        if len(buf) < 10:
            return "ranging"
        try:
            df        = pd.DataFrame(buf)[["open", "high", "low", "close", "volume"]].astype(float)
            structure = detect_market_structure(df)
            return structure["trend"]
        except Exception:
            return "ranging"

    def _compute_session_context(self, symbol: str, df: pd.DataFrame, atr: float) -> dict:
        """
        Computes:
          PDH/PDL       — previous day high/low (from 1H bars grouped by IST date)
          Weekly open   — first candle of current ISO week
          Session H/L   — since NSE open 09:15 IST (equity) or rolling 24H (crypto)
          price_vs_pdh/pdl — "above" | "below" | "at"  (tolerance = 0.5 × ATR)
        """
        ctx = {
            "pdh": None, "pdl": None, "weekly_open": None,
            "session_high": None, "session_low": None,
            "price_vs_pdh": "unknown", "price_vs_pdl": "unknown",
        }
        if len(df) < 2 or "timestamp" not in df.columns:
            return ctx
        try:
            df          = df.copy()
            df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True)
            df          = df.sort_values("timestamp")
            price       = float(df["close"].iloc[-1])
            now_ist     = datetime.now(IST)

            df["date_ist"] = df["timestamp"].dt.tz_convert(IST).dt.date
            today_ist      = now_ist.date()

            prev = df[df["date_ist"] < today_ist]
            if not prev.empty:
                last_date      = prev["date_ist"].max()
                day_df         = prev[prev["date_ist"] == last_date]
                ctx["pdh"]     = round(float(day_df["high"].max()), 2)
                ctx["pdl"]     = round(float(day_df["low"].min()), 2)

            df["week_ist"] = df["timestamp"].dt.tz_convert(IST).dt.isocalendar().week
            week_df        = df[df["week_ist"] == now_ist.isocalendar().week]
            if not week_df.empty:
                ctx["weekly_open"] = round(float(week_df["open"].iloc[0]), 2)

            is_indian = any(x in symbol for x in ("NIFTY", "BANKNIFTY", "SENSEX"))
            if is_indian:
                session_start = now_ist.replace(hour=9, minute=15, second=0, microsecond=0)
                session_df    = df[df["timestamp"] >= session_start.astimezone(timezone.utc)]
            else:
                cutoff     = pd.Timestamp.utcnow().tz_localize(None) - pd.Timedelta(hours=24)
                session_df = df[df["timestamp"].dt.tz_localize(None) >= cutoff]

            if not session_df.empty:
                ctx["session_high"] = round(float(session_df["high"].max()), 2)
                ctx["session_low"]  = round(float(session_df["low"].min()),  2)

            tol = atr * 0.5
            if ctx["pdh"] is not None:
                ctx["price_vs_pdh"] = "above" if price > ctx["pdh"] + tol else \
                                      "below" if price < ctx["pdh"] - tol else "at"
            if ctx["pdl"] is not None:
                ctx["price_vs_pdl"] = "below" if price < ctx["pdl"] - tol else \
                                      "above" if price > ctx["pdl"] + tol else "at"
        except Exception as e:
            self.logger.warning("Session context error", error=str(e))
        return ctx

    async def _run_analysis(self, symbol: str, tf: str, candles: list) -> MarketAnalysis | None:
        try:
            df = (pd.DataFrame(candles)
                    [["open", "high", "low", "close", "volume", "timestamp"]]
                    .astype({"open": float, "high": float, "low": float,
                             "close": float, "volume": float}))

            atr_series = _calculate_atr(df)
            atr        = atr_series.iloc[-1] or 1.0
            avg_atr_20 = atr_series.tail(20).mean() or atr
            atr_ratio  = atr / avg_atr_20

            market_condition = ("volatile" if atr_ratio > 1.4 else
                                "slow"     if atr_ratio < 0.7 else "normal")

            structure      = detect_market_structure(df)
            trend_1h       = structure["trend"]
            trend_4h       = self._get_4h_trend(symbol)
            effective_trend = trend_1h

            # Inherit 4H bias if 1H is ranging
            if trend_1h == "ranging" and trend_4h != "ranging":
                effective_trend = trend_4h

            # Market Structure Break overrides ranging
            msb = structure.get("msb")
            if msb and effective_trend == "ranging":
                effective_trend = "bullish" if msb["type"] == "bullish_msb" else "bearish"

            regime_info  = detect_regime(df)
            session_ctx  = self._compute_session_context(symbol, df.copy(), atr)

            support_zones, resistance_zones = detect_sr_zones(
                df, tf,
                lookback=self._config.get("sr_lookback_candles", 5),
                tolerance_pct=self._config.get("sr_touch_tolerance_pct", 0.002),
            )

            obs      = detect_order_blocks(df, min_impulse_atr_mult=1.5, timeframe=tf)
            ob_zones = obs_to_price_zones(obs)

            fvgs      = detect_fair_value_gaps(df, timeframe=tf)
            fvg_zones = fvgs_to_price_zones(fvgs)

            liquidity_pools = detect_liquidity_pools(df)
            sweeps          = detect_liquidity_sweep(df, liquidity_pools)
            kill_zone       = get_active_kill_zone(symbol)
            patterns        = analyze_last_candle(df, atr)
            pd_zone         = get_premium_discount_zone(df)

            analysis = MarketAnalysis(
                symbol=symbol,
                timestamp=pd.Timestamp.utcnow(),
                trend=effective_trend,
                market_structure={
                    **structure,
                    "trend_1h": trend_1h, "trend_4h": trend_4h,
                    "regime": regime_info, "session_context": session_ctx,
                    "premium_discount": pd_zone,
                    "candlestick_patterns": patterns,
                    "liquidity_sweeps": sweeps, "msb": msb,
                },
                support_zones=support_zones, resistance_zones=resistance_zones,
                order_blocks=ob_zones, fair_value_gaps=fvg_zones,
                liquidity_pools=liquidity_pools, kill_zone_active=kill_zone,
                atr=round(atr, 2), atr_in_points=round(atr, 2),
                market_condition=market_condition,
                volume_above_avg=any(p["pattern"] == "volume_spike" for p in patterns),
            )

            self.set_activity(
                f"{symbol} {tf}: {effective_trend.upper()} "
                f"[{regime_info.get('regime', '?')}] | "
                f"{len(ob_zones)} OBs, {len(fvg_zones)} FVGs | ATR {round(atr, 1)}"
            )
            return analysis

        except Exception as e:
            self.logger.error("Analysis failed", symbol=symbol, error=str(e))
            return None

    def get_metrics(self) -> dict:
        return {
            "symbols_tracked": len(self._candle_buffers),
            "total_candles_buffered": sum(
                sum(len(v) for v in tf_dict.values())
                for tf_dict in self._candle_buffers.values()
            ),
        }
