# Multi-Agent AI Trading System

A production-grade algorithmic trading system for Indian equity and crypto markets. 15 specialized Python agents run in parallel, communicating through a Redis-backed message bus. A Node.js/TypeScript layer handles real-time market data ingestion. Designed with a hard separation between market intelligence, risk governance, and order execution.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                  Node.js Feed Manager                        │
│     Fastify · Socket.io · BullMQ · Kiteconnect WebSocket    │
│     Assembles tick data → OHLCV candles → Redis Pub/Sub     │
└──────────────────────────┬──────────────────────────────────┘
                           │  feeds:candles:{symbol}:{tf}
┌──────────────────────────▼──────────────────────────────────┐
│                     Message Bus                              │
│              Redis Pub/Sub + Redis Streams                   │
│   Pub/Sub: fire-and-forget broadcasts (analysis, signals)   │
│   Streams: guaranteed delivery (execution commands only)    │
└──┬──────────┬──────────┬──────────┬────────────┬───────────┘
   │          │          │          │            │
   ▼          ▼          ▼          ▼            ▼
Market     Signal     Risk       Execution  Portfolio
Analyst   Generator  Manager     Engine     Manager
   │          │          │          │            │
   │ ICT      │ MTF      │ Position │ Zerodha   │ P&L
   │ analysis │ confluenc│ sizing   │ Shark     │ tracking
   │ OB/FVG   │ scoring  │ circuit  │ Exchange  │ profit
   │ regime   │          │ breakers │           │ protection
   │
   ▼
┌──────────────────────────────────────────────────────────┐
│                  Orchestrator (Wazza)                     │
│  State machine: PAPER → REVIEW → LIVE → HALTED           │
│  Final GO/NO-GO on every trade                           │
│  WazzaBrain: Claude-powered AI CEO (natural language)    │
│  Circuit breakers: daily loss cap, drawdown, consec.loss │
└──────────────────────────────────────────────────────────┘
         │                          │
         ▼                          ▼
  Telegram Bot               Backtester
  (commands + alerts)        (vectorbt)
```

---

## The 15 Agents

| Agent | Role |
|-------|------|
| **Orchestrator** | State machine CEO. Final GO/NO-GO on every trade. Manages circuit breakers. Hosts WazzaBrain (Claude AI). |
| **Market Analyst** | Processes OHLCV candles. Runs ICT analysis: order blocks, FVGs, liquidity, S&R, market regime. |
| **Signal Generator** | Multi-timeframe confluence scoring. Produces `TradeSignal` with entry/SL/TP. |
| **Risk Manager** | Position sizing, daily loss cap, drawdown limits. Approves or rejects each signal. |
| **Execution Engine** | Routes orders to Zerodha or SharkExchange in live mode. Paper fills in paper mode. |
| **Portfolio Manager** | Tracks open positions, P&L, realized/unrealized. Fires profit protection events. |
| **Backtester** | Historical validation via vectorbt. Runs before any strategy goes live. |
| **Stock Screener** | Filters the universe by liquidity, volume, sector, momentum. |
| **Valuation Engine** | Fundamental analysis: P/E, P/B, growth vs peers. |
| **Competitive Intel** | Sector-relative analysis for equity positions. |
| **Quant Patterns** | Statistical pattern detection: mean reversion, breakout, momentum. |
| **Insights Aggregator** | Web scraping: earnings news, filings, corporate actions (HTTPX + BeautifulSoup). |
| **Equity Analyst** | AI-powered stock research using Claude API. |
| **Telegram Agent** | Two-way Telegram interface: alerts out, commands in. |
| **Pattern Memory** | Learns which patterns worked. Stores outcomes for adaptive improvement. |

---

## Message Bus Design

`core/message_bus.py` is the nervous system. Two primitives:

**Redis Pub/Sub** — fire-and-forget broadcasts. Used for: market analysis, signals proposed, portfolio state, system state, agent heartbeats.

**Redis Streams** — guaranteed delivery with consumer groups. Used only for `execution:commands` (trade orders) — the one channel where losing a message costs money.

```
Channel naming:
  feeds:ticks:{symbol}           Raw tick data (Node.js → Python)
  feeds:candles:{symbol}:{tf}    Completed OHLCV candles
  market:analysis:{symbol}:{tf}  Market Analyst output
  signals:proposed               Signal Generator → Orchestrator
  risk:assessment                Risk Manager → Orchestrator
  execution:commands             Orchestrator → Execution Engine  (Stream)
  trades:executed                Execution Engine output
  portfolio:state                Portfolio Manager broadcast
  agents:heartbeat               All agents → Orchestrator
  system:state                   Global state (PAPER/LIVE/HALTED)
```

---

## Market Analysis (ICT Methodology)

`agents/market_analyst/agent.py` implements Inner Circle Trader concepts:

- **Order Blocks** — identifies institutional entry candles before strong moves
- **Fair Value Gaps** — three-candle imbalances that price tends to fill
- **Liquidity Pools** — equal highs/lows where stop orders cluster
- **Liquidity Sweeps** — detects stop hunts before reversals
- **Premium/Discount** — Fibonacci-based zone classification
- **Market Structure** — Higher Highs/Higher Lows, Market Structure Breaks
- **Kill Zones** — London open, NY open, Asian session time-based filters
- **4H Trend** — built by aggregating 1H candles; used as higher-timeframe bias

---

## Risk Governance (Orchestrator)

```
Circuit breakers (hard halt):
  - Daily loss > 5% of capital → HALTED
  - Portfolio drawdown > 10%   → HALTED

Soft blocks:
  - Daily loss > DAILY_LOSS_CAP_PCT (configurable) → no new entries
  - Profit protection: P&L peak drops 20% → lock gains, no new entries
  - Consecutive losses ≥ N → PAUSED (requires /resume)

State machine:
  PAPER_TRADING → REVIEW → LIVE_TRADING
                         ↘ HALTED ← circuit breaker
                         ↘ PAUSED ← consecutive losses
```

---

## Tech Stack

| Layer | Tech |
|-------|------|
| **Python agents** | Python 3.11, AsyncIO, 15 specialized agents |
| **Node.js feed** | Fastify, Socket.io, BullMQ, TypeScript |
| **Message bus** | Redis Pub/Sub + Redis Streams |
| **AI / LLM** | Anthropic Claude API (Orchestrator WazzaBrain, Equity Analyst) |
| **Brokers** | Zerodha Kiteconnect, SharkExchange |
| **Market data** | WebSocket tick streams → OHLCV candle assembly |
| **Backtesting** | vectorbt |
| **Database** | PostgreSQL (trade history, portfolio) |
| **Notifications** | Telegram Bot API (python-telegram-bot) |
| **Containerization** | Docker Compose (all services) |

---

## Running It

```bash
# Start all services (Redis, PostgreSQL, Node feed, Python agents)
docker-compose up

# Paper trading mode (default)
python -m python.main

# Live trading (only after REVIEW state confirmed)
TRADING_MODE=live python -m python.main

# Send commands via Redis
redis-cli PUBLISH system:commands '{"command": "halt"}'
redis-cli PUBLISH system:commands '{"command": "resume_paper"}'
redis-cli PUBLISH system:commands '{"command": "enter_review"}'
redis-cli PUBLISH system:commands '{"command": "go_live"}'
```

---

## Project Structure

```
multi-agent-trading-system/
├── python/
│   ├── main.py                    # Bootstrap: init bus, all agents, brokers
│   ├── requirements.txt
│   ├── core/
│   │   ├── message_bus.py         # Redis Pub/Sub + Streams abstraction
│   │   ├── models.py              # Pydantic: TradeSignal, MarketAnalysis, etc.
│   │   ├── enums.py               # SystemState, AgentStatus, Timeframe
│   │   └── logger.py              # Structured logging (structlog)
│   └── agents/
│       ├── base_agent.py          # BaseAgent: start/stop, heartbeat, publish
│       ├── orchestrator/
│       │   ├── agent.py           # State machine, risk governor, WazzaBrain
│       │   ├── state_machine.py
│       │   ├── risk_governor.py
│       │   ├── task_router.py
│       │   └── wazza_brain.py     # Claude-powered AI CEO
│       └── market_analyst/
│           ├── agent.py           # ICT analysis engine
│           ├── support_resistance.py
│           ├── liquidity_engine.py
│           ├── regime_detector.py
│           ├── kill_zones.py
│           └── price_action.py
├── node/
│   ├── package.json
│   └── src/                       # Fastify feed manager + WebSocket
├── docker-compose.yml
└── .env.example
```

---

## Environment Variables

```
# Trading mode
TRADING_MODE=paper                 # paper | live

# Brokers
ZERODHA_API_KEY=
ZERODHA_API_SECRET=
SHARK_API_KEY=
SHARK_API_SECRET=

# Risk parameters
DAILY_TARGET_INR=100000
DAILY_LOSS_CAP_PCT=1.5

# Infrastructure
REDIS_URL=redis://localhost:6379
DATABASE_URL=postgresql://user:pass@localhost:5432/trading

# AI
ANTHROPIC_API_KEY=

# Notifications
TELEGRAM_BOT_TOKEN=
TELEGRAM_CHAT_ID=
```
