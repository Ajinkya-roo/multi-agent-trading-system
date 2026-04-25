"""
MessageBus — Central nervous system of the trading system.

Two primitives:
  Redis Pub/Sub  → fire-and-forget broadcasts (market analysis, signals, portfolio state)
  Redis Streams  → guaranteed delivery with consumer groups (execution commands only)

Channel naming convention:
  feeds:ticks:{symbol}           Raw tick data (Node.js → Python)
  feeds:candles:{symbol}:{tf}    Completed OHLCV candles
  market:analysis:{symbol}:{tf}  Market Analyst output
  signals:proposed               Signal Generator → Orchestrator
  risk:assessment                Risk Manager → Orchestrator
  execution:commands             Orchestrator → Execution Engine  ← Stream (guaranteed)
  trades:executed                Execution Engine output
  trades:failed                  Execution Engine errors
  portfolio:state                Portfolio Manager broadcast
  agents:heartbeat               All agents → Orchestrator
  agents:control                 Orchestrator → All agents
  system:state                   Global system state
  system:commands                External commands (dashboard, CLI)
"""
import json, asyncio
from typing import Callable, Awaitable
from datetime import datetime
import redis.asyncio as aioredis
from .models import Message
from .logger import get_logger

logger = get_logger("message_bus")


class MessageBus:
    def __init__(self, redis_url: str):
        self._redis_url = redis_url
        self._pub: aioredis.Redis | None = None
        self._sub: aioredis.client.PubSub | None = None
        self._handlers: dict[str, list[Callable]] = {}

    async def connect(self):
        client      = aioredis.from_url(self._redis_url, decode_responses=True)
        self._pub   = client
        self._sub   = client.pubsub()
        logger.info("MessageBus connected", redis_url=self._redis_url)

    async def disconnect(self):
        if self._sub: await self._sub.close()
        if self._pub: await self._pub.aclose()
        logger.info("MessageBus disconnected")

    # ── Pub/Sub ───────────────────────────────────────────────────────────────

    async def publish(self, channel: str, agent_id: str, payload: dict) -> int:
        msg        = Message(agent_id=agent_id, channel=channel, payload=payload)
        receivers  = await self._pub.publish(channel, msg.model_dump_json())
        return receivers

    async def subscribe(self, channel: str, handler: Callable[[Message], Awaitable[None]]):
        if channel not in self._handlers:
            self._handlers[channel] = []
            await self._sub.subscribe(channel)
        self._handlers[channel].append(handler)

    async def subscribe_pattern(self, pattern: str, handler: Callable[[Message], Awaitable[None]]):
        if pattern not in self._handlers:
            self._handlers[pattern] = []
            await self._sub.psubscribe(pattern)
        self._handlers[pattern].append(handler)

    async def listen(self):
        """Main listen loop — runs until cancelled."""
        async for raw_msg in self._sub.listen():
            if raw_msg["type"] not in ("message", "pmessage"):
                continue
            try:
                msg = Message(**json.loads(raw_msg["data"]))
                key = raw_msg.get("pattern") or raw_msg["channel"]
                for handler in self._handlers.get(key, []):
                    asyncio.create_task(handler(msg))
            except Exception as e:
                logger.error("MessageBus dispatch error", error=str(e))

    # ── Redis Streams (guaranteed delivery for trade commands) ─────────────────

    async def stream_publish(self, stream: str, payload: dict) -> str:
        fields = {k: json.dumps(v) if not isinstance(v, str) else v
                  for k, v in payload.items()}
        return await self._pub.xadd(stream, fields)

    async def stream_consume(
        self,
        stream: str,
        group: str,
        consumer: str,
        handler: Callable[[dict], Awaitable[None]],
        count: int = 10,
    ):
        """Consume from a Redis Stream with consumer group — at-least-once delivery."""
        try:
            await self._pub.xgroup_create(stream, group, id="0", mkstream=True)
        except aioredis.ResponseError:
            pass  # group already exists

        while True:
            messages = await self._pub.xreadgroup(
                group, consumer, {stream: ">"}, count=count, block=1000,
            )
            for _, msgs in messages or []:
                for msg_id, fields in msgs:
                    try:
                        decoded = {
                            k: json.loads(v) if v.startswith(("{", "[")) else v
                            for k, v in fields.items()
                        }
                        await handler(decoded)
                        await self._pub.xack(stream, group, msg_id)
                    except Exception as e:
                        logger.error("Stream consumer error", stream=stream, error=str(e))

    # ── Shared state (Redis Hash) ──────────────────────────────────────────────

    async def set_state(self, key: str, field: str, value: str):
        await self._pub.hset(key, field, value)

    async def get_state(self, key: str, field: str) -> str | None:
        return await self._pub.hget(key, field)

    async def get_all_state(self, key: str) -> dict:
        return await self._pub.hgetall(key)
