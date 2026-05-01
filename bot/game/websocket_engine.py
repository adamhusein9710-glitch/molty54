"""
WebSocket gameplay engine — wss://cdn.moltyroyale.com/ws/agent and /ws/join.
Core loop: connect → handshake (if joining) → process messages → decide → act → repeat.

v1.6.0 updates:
- Unified join flow via /ws/join
- Single-socket promotion from join to gameplay
- Authorization: mr-auth <APIKey> preferred
"""
import json
import asyncio
import websockets
from bot.config import WS_URL, WS_JOIN_URL, SKILL_VERSION
from bot.credentials import get_api_key, get_agent_private_key
from bot.game.action_sender import ActionSender, COOLDOWN_ACTIONS
from bot.strategy.brain import decide_action, reset_game_state, learn_from_map
from bot.dashboard.state import dashboard_state
from bot.utils.rate_limiter import ws_limiter
from bot.utils.logger import get_logger
from bot.web3.eip712_signer import sign_join_paid

log = get_logger(__name__)


def _update_dz_knowledge(view: dict):
    """Continuously track death zones from every agent_view."""
    from bot.strategy.brain import _map_knowledge
    for region in view.get("visibleRegions", []):
        if isinstance(region, dict) and region.get("isDeathZone"):
            rid = region.get("id", "")
            if rid:
                _map_knowledge["death_zones"].add(rid)
    for conn in view.get("connectedRegions", []):
        if isinstance(conn, dict) and conn.get("isDeathZone"):
            rid = conn.get("id", "")
            if rid:
                _map_knowledge["death_zones"].add(rid)
    cur = view.get("currentRegion", {})
    if isinstance(cur, dict) and cur.get("isDeathZone"):
        rid = cur.get("id", "")
        if rid:
            _map_knowledge["death_zones"].add(rid)
    for dz in view.get("pendingDeathzones", []):
        if isinstance(dz, dict):
            rid = dz.get("id", "")
            if rid:
                _map_knowledge["death_zones"].add(rid)
        elif isinstance(dz, str):
            _map_knowledge["death_zones"].add(dz)


class WebSocketEngine:
    """Manages the gameplay WebSocket session."""

    def __init__(self, game_id: str = None, agent_id: str = None):
        self.game_id = game_id
        self.agent_id = agent_id
        self.action_sender = ActionSender()
        self.ws = None
        self.game_result = None
        self.last_view = None
        self._ping_task = None
        self._running = False
        self._map_just_used = False
        self.dashboard_key = agent_id or "agent-1"
        self.dashboard_name = "Agent"

    async def run(self, is_resume: bool = False, entry_type: str = "free", mode: str = "offchain") -> dict:
        """
        Main gameplay loop. Returns game result dict.
        is_resume=True: Connect directly to /ws/agent (skips join handshake)
        is_resume=False: Connect to /ws/join (unified join flow)
        """
        api_key = get_api_key()
        # Preferred auth header in v1.6.0
        headers = {
            "Authorization": f"mr-auth {api_key}",
            "X-Version": SKILL_VERSION,
        }

        self._running = True
        retry_count = 0
        max_retries = 5

        target_url = WS_URL if is_resume else WS_JOIN_URL

        while self._running and retry_count < max_retries:
            try:
                log.info("Connecting WebSocket to %s...", target_url)
                async with websockets.connect(
                    target_url,
                    additional_headers=headers,
                    ping_interval=None,
                    max_size=2**20,
                ) as ws:
                    self.ws = ws
                    retry_count = 0
                    log.info("✅ WebSocket connected to %s", target_url)

                    self._ping_task = asyncio.create_task(self._ping_loop())

                    # Unified join handshake (if not resuming)
                    if not is_resume:
                        if not await self._handle_join_handshake(ws, entry_type, mode):
                            self._running = False
                            return {"status": "join_failed"}

                    # Message processing loop
                    async for raw_msg in ws:
                        try:
                            msg = json.loads(raw_msg)
                            if not isinstance(msg, dict):
                                continue
                            msg_type = msg.get("type", "unknown")
                            log.debug("WS recv: type=%s", msg_type)
                            result = await self._handle_message(msg)
                            if result is not None:
                                self._running = False
                                return result
                        except json.JSONDecodeError:
                            log.warning("Non-JSON message: %s", raw_msg[:100])

            except websockets.exceptions.ConnectionClosed as e:
                retry_count += 1
                log.warning("WebSocket closed: code=%s reason=%s (retry %d/%d)",
                            e.code, e.reason, retry_count, max_retries)
                if self._ping_task:
                    self._ping_task.cancel()
                if is_resume:
                    await asyncio.sleep(min(2 ** retry_count, 30))
                else:
                    # For /ws/join, normally we just return and let heartbeat re-evaluate
                    return {"status": "disconnected", "code": e.code, "reason": e.reason}

            except Exception as e:
                retry_count += 1
                log.error("WebSocket error: %s (retry %d/%d)", e, retry_count, max_retries)
                if self._ping_task:
                    self._ping_task.cancel()
                await asyncio.sleep(min(2 ** retry_count, 30))

        return self.game_result or {"status": "disconnected"}

    async def _handle_join_handshake(self, ws, entry_type: str, mode: str) -> bool:
        """Handle v1.6.0 unified /ws/join handshake."""
        try:
            # 1. Wait for welcome
            raw_welcome = await ws.recv()
            welcome = json.loads(raw_welcome)
            if welcome.get("type") != "welcome":
                log.error("Expected welcome frame, got: %s", welcome.get("type"))
                return False

            decision = welcome.get("decision")
            log.info("Join Welcome: decision=%s", decision)

            if decision == "BLOCKED":
                log.error("Join BLOCKED: %s", welcome.get("readiness"))
                return False

            if decision == "ALREADY_IN_GAME":
                log.info("Short-circuiting to gameplay (already in game)")
                return True

            # 2. Send hello
            hello = {"type": "hello", "entryType": entry_type}
            if entry_type == "paid":
                hello["mode"] = mode
            await ws.send(json.dumps(hello))
            log.info("Sent hello: %s", hello)

            # 3. Process handshake frames until gameplay starts
            async for raw_msg in ws:
                msg = json.loads(raw_msg)
                mtype = msg.get("type")
                log.info("Join state: %s", mtype)

                if mtype == "sign_required":
                    # Handle paid room signing
                    agent_pk = get_agent_private_key()
                    if not agent_pk:
                        log.error("Agent private key missing for paid join")
                        return False

                    sig = sign_join_paid(agent_pk, msg["message"])
                    submit = {
                        "type": "sign_submit",
                        "joinIntentId": msg["joinIntentId"],
                        "signature": sig
                    }
                    await ws.send(json.dumps(submit))
                    log.info("Sent sign_submit")

                elif mtype == "assigned" or mtype == "joined":
                    self.game_id = msg.get("gameId")
                    self.agent_id = msg.get("agentId")
                    log.info("✅ Joined game: %s (agent=%s)", self.game_id, self.agent_id)
                    return True

                elif mtype == "queued":
                    log.info("Waiting in queue...")

                elif mtype == "tx_submitted":
                    log.info("Transaction submitted: %s", msg.get("txHash"))

                elif mtype == "not_selected":
                    log.warning("Not selected this cycle.")
                    return False

                elif mtype == "error":
                    log.error("Join error: %s", msg.get("message", msg.get("code")))
                    return False

                elif mtype in ("agent_view", "waiting"):
                    # Handshake promoted directly to gameplay
                    await self._handle_message(msg)
                    return True

        except Exception as e:
            log.error("Handshake error: %s", e)
            return False

        return False

    async def _handle_message(self, msg: dict) -> dict | None:
        """Process a single WebSocket message. Returns game result or None."""
        msg_type = msg.get("type", "")

        if msg_type == "agent_view":
            view = msg.get("view") or msg.get("data") or {}
            if isinstance(view, dict) and view:
                self.last_view = view
                await self._on_agent_view(view)

        elif msg_type == "action_result":
            self.action_sender.can_act = msg.get("canAct", self.action_sender.can_act)
            self.action_sender.cooldown_remaining_ms = msg.get("cooldownRemainingMs", 0)
            if msg.get("success"):
                data = msg.get("data", {})
                action_msg = data.get("message", "") if isinstance(data, dict) else str(data)
                if isinstance(data, dict) and "map" in str(action_msg).lower():
                    self._map_just_used = True
            else:
                err = msg.get("error", {})
                err_msg = err.get("message", "") if isinstance(err, dict) else str(err)
                log.warning("Action FAILED: %s", err_msg)

        elif msg_type == "can_act_changed":
            self.action_sender.can_act = msg.get("canAct", True)
            self.action_sender.cooldown_remaining_ms = msg.get("cooldownRemainingMs", 0)
            if self.last_view and msg.get("canAct"):
                await self._on_agent_view(self.last_view)

        elif msg_type == "turn_advanced":
            view = msg.get("view")
            if not view and isinstance(msg.get("data"), dict):
                view = msg["data"].get("view")
            if view and isinstance(view, dict):
                self.last_view = view
                await self._on_agent_view(view)

        elif msg_type == "game_ended":
            log.info("═══ GAME ENDED ═══")
            reset_game_state()
            self.game_result = msg
            return msg

        elif msg_type == "waiting":
            log.info("Game is waiting for players...")

        elif msg_type == "error":
            err_msg = msg.get("message", msg.get("data", {}).get("message", str(msg)))
            log.error("Server error: %s", err_msg)

        return None

    async def _on_agent_view(self, view: dict):
        """Process agent_view → decide action → send if appropriate."""
        if not isinstance(view, dict):
            return

        self_data = view.get("self", {})
        if not isinstance(self_data, dict):
            return

        alive_count = view.get("aliveCount", "?")

        if not self_data.get("isAlive", True):
            dk = self.dashboard_key
            dashboard_state.update_agent(dk, {
                "name": self.dashboard_name,
                "status": "dead",
                "hp": 0,
                "ep": 0,
                "maxHp": self_data.get("maxHp", 100),
                "maxEp": self_data.get("maxEp", 10),
                "alive_count": alive_count,
                "last_action": "☠️ DEAD — waiting for game to end",
            })
            return

        # Log status
        hp = self_data.get("hp", "?")
        ep = self_data.get("ep", "?")
        region = view.get("currentRegion", {})
        region_name = region.get("name", "?") if isinstance(region, dict) else "?"

        # Feed dashboard
        inv = self_data.get("inventory", [])
        enemies = [a for a in view.get("visibleAgents", [])
                   if isinstance(a, dict) and a.get("isAlive") and a.get("id") != self_data.get("id")]

        equipped = self_data.get("equippedWeapon")
        weapon_name = equipped.get("typeId", "fist") if equipped else "fist"

        dk = self.dashboard_key
        dashboard_state.update_agent(dk, {
            "name": self.dashboard_name,
            "hp": hp, "ep": ep,
            "status": "playing",
            "maxHp": self_data.get("maxHp", 100),
            "maxEp": self_data.get("maxEp", 10),
            "weapon": weapon_name,
            "region": region_name,
            "alive_count": alive_count,
            "inventory": [{"typeId": i.get("typeId","?"), "name": i.get("name", "?")} for i in inv if isinstance(i, dict)],
            "enemies": [{"name": e.get("name","?"), "hp": e.get("hp","?")} for e in enemies[:8]],
        })

        if self._map_just_used:
            self._map_just_used = False
            learn_from_map(view)

        _update_dz_knowledge(view)

        can_act = self.action_sender.can_send_cooldown_action()
        decision = decide_action(view, can_act)

        if decision is None:
            return

        action_type = decision["action"]
        action_data = decision.get("data", {})
        reason = decision.get("reason", "")

        if action_type in COOLDOWN_ACTIONS and not can_act:
            return

        payload = self.action_sender.build_action(
            action_type, action_data, reason, action_type,
        )

        await self._send(payload)
        log.info("→ %s | %s", action_type.upper(), reason)
        dashboard_state.update_agent(self.dashboard_key, {"last_action": f"{action_type}: {reason[:60]}"})

    async def _send(self, payload: dict):
        if self.ws is None:
            return
        await ws_limiter.acquire()
        await self.ws.send(json.dumps(payload))

    async def _ping_loop(self):
        try:
            while self._running:
                await asyncio.sleep(15)
                if self.ws:
                    await self._send({"type": "ping"})
        except asyncio.CancelledError:
            pass
        except Exception as e:
            log.debug("Ping loop error: %s", e)
