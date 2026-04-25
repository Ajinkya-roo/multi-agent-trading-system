"""
Multi-Agent Trading System — Entry Point

Usage:
  python -m python.main                    # paper trading mode (default)
  TRADING_MODE=live python -m python.main  # live mode (requires REVIEW state first)

Boots all 15 agents and connects them via the MessageBus (Redis Pub/Sub + Streams).
"""
import asyncio, os, signal
from dotenv import load_dotenv

load_dotenv()

from redis.asyncio import Redis as AsyncRedis

from .core.message_bus import MessageBus
from .core.logger import setup_logging, get_logger
from .data.feed_consumer import FeedConsumer
from .agents.orchestrator.agent import OrchestratorAgent
from .agents.market_analyst.agent import MarketAnalystAgent
from .agents.stock_screener.agent import StockScreenerAgent
from .agents.valuation_engine.agent import ValuationEngineAgent
from .agents.risk_manager.agent import RiskManagerAgent
from .agents.competitive_intel.agent import CompetitiveIntelAgent
from .agents.quant_patterns.agent import QuantPatternsAgent
from .agents.execution_engine.agent import ExecutionEngineAgent
from .agents.portfolio_manager.agent import PortfolioManagerAgent
from .agents.backtester.agent import BacktesterAgent
from .agents.insights_aggregator.agent import InsightsAggregatorAgent
from .agents.signal_generator.agent import SignalGeneratorAgent
from .agents.telegram_agent.agent import TelegramBotAgent
from .agents.equity_analyst.agent import EquityAnalystAgent
from .agents.pattern_memory.agent import PatternMemoryAgent
from .data.historical_loader import preload_historical
from .agents.risk_manager.position_sizer import init_live_lot_sizes, refresh_usdinr_rate, init_shark_leverage
from .brokers.zerodha.adapter import ZerodhaAdapter
from .brokers.zerodha.auth import ZerodhaAuthHandler
from .brokers.shark_exchange.adapter import SharkExchangeAdapter

setup_logging("main")
logger = get_logger("main")


async def _zerodha_token_watcher(auth: ZerodhaAuthHandler):
    """Polls Redis every 5s for request_token from /callback, auto-exchanges it."""
    while True:
        try:
            if await auth.auto_exchange_from_redis():
                logger.info("Zerodha access token exchanged automatically via /callback")
        except Exception as e:
            logger.error("Zerodha token watcher error", error=str(e))
        await asyncio.sleep(5)


async def _forex_rate_refresher():
    """Refreshes USD/INR rate every hour (open.er-api.com — no key required)."""
    while True:
        await asyncio.sleep(3600)
        try:
            rate = await refresh_usdinr_rate()
            logger.info("Hourly forex refresh complete", usdinr=rate)
        except Exception as e:
            logger.warning("Hourly forex refresh failed", error=str(e))


async def main():
    redis_url    = os.getenv("REDIS_URL", "redis://localhost:6379")
    trading_mode = os.getenv("TRADING_MODE", "paper")

    logger.info("System starting", mode=trading_mode, redis=redis_url)

    bus          = MessageBus(redis_url)
    broker_redis = AsyncRedis.from_url(redis_url, decode_responses=False)
    await bus.connect()

    # Zerodha needs a browser-based login once per day — print the URL
    zerodha_auth = ZerodhaAuthHandler(redis_client=broker_redis)
    login_url    = zerodha_auth.get_login_url()
    logger.info(
        "\n" + "=" * 70 +
        f"\n  ZERODHA LOGIN REQUIRED (once per day)\n  Open in browser:\n  {login_url}"
        "\n  The system auto-completes auth after you log in."
        "\n" + "=" * 70
    )

    feed_consumer    = FeedConsumer(bus)
    execution_engine = ExecutionEngineAgent()
    await feed_consumer.start()

    if trading_mode == "live":
        logger.warning("LIVE TRADING MODE — loading real broker adapters")
        zerodha = ZerodhaAdapter(redis_client=broker_redis)
        shark   = SharkExchangeAdapter()
        if await zerodha.connect():
            execution_engine.load_live_broker("zerodha", zerodha)
        if await shark.connect():
            execution_engine.load_live_broker("shark_exchange", shark)
        execution_engine.switch_to_live()

    agents = [
        OrchestratorAgent(),
        MarketAnalystAgent(),
        SignalGeneratorAgent(),
        RiskManagerAgent(),
        execution_engine,
        PortfolioManagerAgent(),
        BacktesterAgent(),
        InsightsAggregatorAgent(),
        StockScreenerAgent(),
        ValuationEngineAgent(),
        CompetitiveIntelAgent(),
        QuantPatternsAgent(),
        TelegramBotAgent(zerodha_auth=zerodha_auth),
        EquityAnalystAgent(),
        PatternMemoryAgent(),
    ]

    await asyncio.gather(*[agent.start(bus) for agent in agents])
    logger.info(f"All {len(agents)} agents online", agents=[a.agent_id for a in agents])

    token_watcher = asyncio.create_task(_zerodha_token_watcher(zerodha_auth))
    listen_task   = asyncio.create_task(bus.listen())
    await asyncio.sleep(1)  # let listen loop start before publishing historical candles

    await init_live_lot_sizes()
    startup_rate = await refresh_usdinr_rate()
    logger.info("Startup USD/INR rate", rate=startup_rate)

    shark_for_leverage = SharkExchangeAdapter()
    if await shark_for_leverage.connect():
        await init_shark_leverage(shark_for_leverage)
        await shark_for_leverage.disconnect()
    else:
        logger.warning("SharkExchange leverage unavailable — using config defaults")

    forex_task = asyncio.create_task(_forex_rate_refresher())

    logger.info("Preloading historical candles...")
    await preload_historical(bus)
    logger.info("Historical preload complete — all agents ready")

    def shutdown(sig, frame):
        logger.info("Shutdown signal received", signal=sig)
        listen_task.cancel()
        token_watcher.cancel()
        forex_task.cancel()

    signal.signal(signal.SIGINT,  shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    try:
        await listen_task
    except asyncio.CancelledError:
        logger.info("System shutting down...")
    finally:
        token_watcher.cancel()
        forex_task.cancel()
        await asyncio.gather(*[agent.stop() for agent in agents], return_exceptions=True)
        await broker_redis.aclose()
        await bus.disconnect()
        logger.info("Shutdown complete")


if __name__ == "__main__":
    asyncio.run(main())
