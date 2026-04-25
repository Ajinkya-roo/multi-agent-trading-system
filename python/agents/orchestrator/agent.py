"""
Orchestrator Agent — The CEO (Wazza).

Responsibilities:
- Final GO/NO-GO on every proposed trade
- Enforces global risk rules (circuit breakers, daily loss cap, profit protection)
- Manages the system state machine: PAPER → REVIEW → LIVE → HALTED
- Monitors all agent heartbeats (30s timeout detection)
- Hosts WazzaBrain: Claude-powered AI CEO for natural language queries
  → Free-text queries via Telegram (wazza:query channel)
  → Pre-session briefings and post-trade debriefs
  → Nightly adaptive learning loop

Control interface (Redis channel: system:commands):
  {"command": "halt"}
  {"command": "resume_paper"}
  {"command": "enter_review"}
  {"command": "go_live"}
"""
import asyncio, os
from datetime import datetime
from ..base_agent import BaseAgent
from ...core.message_bus import MessageBus
from ...core.models import Message, TradeSignal, RiskAssessment, PortfolioState
from ...core.enums import SystemState
from .state_machine import TradingStateMachine
from .risk_governor import RiskGovernor
from .task_router import TaskRouter
from .wazza_brain import WazzaBrain


class OrchestratorAgent(BaseAgent):
    def __init__(self):
        super().__init__(agent_id="orchestrator_01", agent_type="orchestrator")
        self._state_machine  = TradingStateMachine()
        self._risk_governor  = RiskGovernor()
        self._router         = TaskRouter()
        self._pending_signals: dict[str, TradeSignal] = {}
        self._agent_registry: dict[str, dict]         = {}
        self._portfolio_state: dict                   = {}
        self._wazza: WazzaBrain | None                = None

    async def setup(self):
        await self._bus.subscribe("signals:proposed",            self._on_signal_proposed)
        await self._bus.subscribe("risk:assessment",             self._on_risk_assessment)
        await self._bus.subscribe("agents:heartbeat",            self._on_agent_heartbeat)
        await self._bus.subscribe("portfolio:state",             self._on_portfolio_state)
        await self._bus.subscribe("portfolio:profit_protection", self._on_profit_protection)
        await self._bus.subscribe("system:commands",             self._on_manual_command)
        await self._bus.subscribe("wazza:query",                 self._on_wazza_query)

        self._state_machine.transition(SystemState.PAPER_TRADING, "system_boot")
        await self._broadcast_state()
        self.set_activity("Monitoring. 0 pending signals.")

        self._wazza = WazzaBrain(redis_pub=self._bus._pub, publish_fn=self.publish)

        self.logger.info(
            "Orchestrator online — Wazza active",
            mode=self._state_machine.mode.value,
            daily_loss_cap_pct=os.getenv("DAILY_LOSS_CAP_PCT", "1.5"),
        )

    async def run(self):
        ticks = 0
        while self._running:
            await asyncio.sleep(10)
            await self._check_agent_health()
            ticks += 1
            if ticks % 180 == 0:  # every 30 minutes
                await self._log_daily_progress()

    # ── Signal pipeline ───────────────────────────────────────────────────────

    async def _on_signal_proposed(self, msg: Message):
        if not self._state_machine.can_trade():
            self.logger.info("Signal ignored — system not in trading state",
                             state=self._state_machine.state.value)
            return

        can_open, reason = self._risk_governor.can_open_new_position(self._portfolio_state)
        if not can_open:
            self.set_activity(f"Signal blocked: {reason}")
            return

        signal = TradeSignal(**msg.payload)
        self._pending_signals[signal.signal_id] = signal
        self.set_activity(
            f"Routing {signal.symbol} {signal.direction.value.upper()} → "
            f"risk manager ({len(self._pending_signals)} pending)"
        )
        await self._router.route_signal(signal, self._bus, self.agent_id)

    async def _on_risk_assessment(self, msg: Message):
        assessment = RiskAssessment(**msg.payload)
        signal     = self._pending_signals.pop(assessment.signal_id, None)
        if not signal:
            return

        verdict = assessment.verdict.value if hasattr(assessment.verdict, "value") else str(assessment.verdict)
        if "APPROVED" in verdict.upper():
            self.set_activity(f"Approved {signal.symbol} → execution")
        else:
            self.set_activity(f"Rejected {signal.symbol}: {assessment.rejection_reason or verdict}")

        await self._router.route_risk_assessment(assessment, signal, self._bus, self.agent_id)
        self.set_activity(f"Monitoring. {len(self._pending_signals)} pending signals.")

    # ── Portfolio events ──────────────────────────────────────────────────────

    async def _on_portfolio_state(self, msg: Message):
        self._portfolio_state = msg.payload

        should_halt, reason = await self._risk_governor.evaluate_portfolio(msg.payload)
        if should_halt and not self._state_machine.is_halted():
            self._state_machine.transition(SystemState.HALTED, reason)
            await self._broadcast_state()
            self.set_activity(f"CIRCUIT BREAKER: {reason}")
            self.logger.critical("CIRCUIT BREAKER TRIGGERED", reason=reason)
            await self._send_alert(
                f"CIRCUIT BREAKER — trading halted.\nReason: {reason}\n"
                f"P&L today: ₹{msg.payload.get('realized_pnl_today', 0):,.0f}"
            )

        if self._risk_governor.should_pause_for_consecutive_losses():
            if self._state_machine.can_trade():
                self._state_machine.transition(SystemState.PAUSED, "consecutive_losses")
                await self._broadcast_state()
                await self._send_alert(
                    f"Trading PAUSED — {self._risk_governor.consecutive_losses} consecutive losses. "
                    "Use /resume to restart."
                )

    async def _on_profit_protection(self, msg: Message):
        self._risk_governor.set_profit_protection(True)
        await self._send_alert(
            f"PROFIT PROTECTION triggered.\n"
            f"Locked in ₹{msg.payload.get('current_pnl', 0):,.0f}. "
            f"No new entries for today."
        )

    # ── Manual control ────────────────────────────────────────────────────────

    async def _on_manual_command(self, msg: Message):
        command = msg.payload.get("command")
        self.logger.info("Manual command received", command=command)

        if command == "halt":
            self._state_machine.transition(SystemState.HALTED, "manual_halt")
            await self._broadcast_state()

        elif command == "resume_paper":
            if self._state_machine.state in (SystemState.HALTED, SystemState.PAUSED):
                self._state_machine.transition(SystemState.PAPER_TRADING, "manual_resume")
                self._risk_governor.reset_consecutive_losses()
                self._risk_governor.reset_profit_protection()
                await self._broadcast_state()

        elif command == "enter_review":
            if self._state_machine.state == SystemState.PAPER_TRADING:
                self._state_machine.transition(SystemState.REVIEW, "paper_trading_complete")
                await self._broadcast_state()

        elif command == "go_live":
            if self._state_machine.state == SystemState.REVIEW:
                self.logger.warning("SWITCHING TO LIVE TRADING")
                self._state_machine.transition(SystemState.LIVE_TRADING, "manual_go_live")
                await self._broadcast_state()
            else:
                self.logger.error("Cannot go live — must be in REVIEW state first",
                                  current=self._state_machine.state.value)

    async def _on_wazza_query(self, msg: Message):
        if not self._wazza:
            return
        text    = msg.payload.get("text", "").strip()
        chat_id = msg.payload.get("chat_id", 0)
        if not text:
            return
        self.set_activity(f"Wazza thinking: {text[:40]}...")
        response = await self._wazza.handle_query(text, chat_id)
        await self.publish("wazza:response", {"text": response, "chat_id": chat_id})
        self.set_activity(f"Monitoring. {len(self._pending_signals)} pending signals.")

    # ── Helpers ───────────────────────────────────────────────────────────────

    async def _send_alert(self, text: str):
        await self.publish("system:alerts", {
            "text": text, "timestamp": datetime.utcnow().isoformat(),
        })

    async def _broadcast_state(self):
        payload = {
            "state":     self._state_machine.state.value,
            "mode":      self._state_machine.mode.value,
            "timestamp": datetime.utcnow().isoformat(),
        }
        await self.publish("system:state", payload)
        for field, value in payload.items():
            await self._bus.set_state("system:state", field, value)

    async def _check_agent_health(self):
        now = datetime.utcnow()
        for agent_id, info in self._agent_registry.items():
            age = (now - datetime.fromisoformat(info["last_seen"])).total_seconds()
            if age > 30:
                self.logger.warning("Agent heartbeat timeout",
                                    agent_id=agent_id, age_seconds=age)

    async def _log_daily_progress(self):
        if not self._portfolio_state:
            return
        pnl      = self._portfolio_state.get("realized_pnl_today", 0)
        capital  = self._portfolio_state.get("capital_total", 1)
        loss_cap = capital * float(os.getenv("DAILY_LOSS_CAP_PCT", 1.5)) / 100
        self.logger.info("Daily progress",
                         realized_pnl_inr=pnl, daily_loss_cap_inr=round(loss_cap, 2))

    async def _on_agent_heartbeat(self, msg: Message):
        self._agent_registry[msg.payload.get("agent_id")] = {
            "status":     msg.payload.get("status"),
            "last_seen":  datetime.utcnow().isoformat(),
            "agent_type": msg.payload.get("agent_type"),
        }

    def get_metrics(self) -> dict:
        return {
            "state":                    self._state_machine.state.value,
            "mode":                     self._state_machine.mode.value,
            "agents_registered":        len(self._agent_registry),
            "pending_signals":          len(self._pending_signals),
            "consecutive_losses":       self._risk_governor.consecutive_losses,
            "profit_protection_active": self._risk_governor.profit_protection_active,
        }
