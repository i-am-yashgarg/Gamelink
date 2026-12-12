#!/usr/bin/env python3
"""
GameLink Stage 3 — authoritative two-player session manager.

Features:
- P1/P2 slot ownership validated by the server.
- Per-player browser session token for reconnect/resume.
- A short reservation grace period after disconnect.
- Duplicate tabs/connections cannot control the same player simultaneously.
- Old sockets cannot overwrite or release a newer session's inputs.
- Heartbeat timeout and safe input release.
"""
import asyncio
import json
import time
import secrets
from dataclasses import dataclass, field
from typing import Optional

from websockets.asyncio.server import serve

HOST = "0.0.0.0"
PORT = 8765
STALE_AFTER = 1.2       # No heartbeat for this long => close connection
RECONNECT_GRACE = 25.0  # Same browser session can reclaim within this window

ALLOWED_BUTTONS = {
    "UP", "DOWN", "LEFT", "RIGHT", "A", "B", "X", "Y",
    "L1", "L2", "R1", "R2", "START", "SELECT"
}

@dataclass
class PlayerSlot:
    session_token: Optional[str] = None
    websocket: object = None
    connected: bool = False
    disconnected_at: Optional[float] = None
    last_seen: float = 0.0
    buttons: set = field(default_factory=set)
    sequence: int = 0
    session_id: Optional[str] = None

slots = {1: PlayerSlot(), 2: PlayerSlot()}
state_lock = asyncio.Lock()

def log_status(prefix="STATE"):
    p1 = ",".join(sorted(slots[1].buttons)) or "—"
    p2 = ",".join(sorted(slots[2].buttons)) or "—"
    c1 = "ONLINE" if slots[1].connected else ("RESERVED" if slots[1].session_token else "FREE")
    c2 = "ONLINE" if slots[2].connected else ("RESERVED" if slots[2].session_token else "FREE")
    print(f"\r[{c1}] P1 [{p1}]    [{c2}] P2 [{p2}]      ", end="", flush=True)

async def send_json(ws, payload):
    try:
        await ws.send(json.dumps(payload))
    except Exception:
        pass

async def claim_slot(ws, claim):
    player_id = claim.get("player")
    token = claim.get("sessionToken")

    if player_id not in (1, 2):
        await send_json(ws, {
            "type": "error", "code": "INVALID_PLAYER",
            "message": "Choose Player 1 or Player 2."
        })
        return None

    if not isinstance(token, str) or len(token) < 16 or len(token) > 160:
        await send_json(ws, {
            "type": "error", "code": "INVALID_SESSION",
            "message": "This browser session is invalid. Reload the controller page."
        })
        return None

    now = time.monotonic()
    old_ws = None

    async with state_lock:
        slot = slots[player_id]
        same_session = secrets.compare_digest(slot.session_token or "", token)

        if slot.session_token and not same_session:
            reservation_active = (
                slot.connected or
                (slot.disconnected_at is not None and now - slot.disconnected_at <= RECONNECT_GRACE)
            )
            if reservation_active:
                await send_json(ws, {
                    "type": "error", "code": "SLOT_TAKEN",
                    "message": f"Player {player_id} is already assigned to another phone. Select the other player."
                })
                return None

        # Same session token reconnecting: replace its stale/old socket.
        if same_session and slot.websocket is not None and slot.websocket is not ws:
            old_ws = slot.websocket

        resumed = bool(same_session and slot.session_token)
        slot.session_token = token
        slot.websocket = ws
        slot.connected = True
        slot.disconnected_at = None
        slot.last_seen = now
        slot.buttons.clear()
        slot.sequence = 0
        slot.session_id = secrets.token_urlsafe(12)

    if old_ws is not None:
        try:
            await old_ws.close(code=4001, reason="Session resumed on a new connection")
        except Exception:
            pass

    await send_json(ws, {
        "type": "welcome",
        "player": player_id,
        "resumed": resumed,
        "sessionId": slots[player_id].session_id,
        "reconnectGraceSeconds": RECONNECT_GRACE
    })
    print(f"\n[{'RESUMED' if resumed else 'ASSIGNED'}] Phone owns Player {player_id}")
    log_status()
    return player_id

async def disconnect_player(player_id, ws):
    async with state_lock:
        slot = slots[player_id]
        # Critical: an old socket's finally block must not clear a newer connection.
        if slot.websocket is not ws:
            return
        slot.websocket = None
        slot.connected = False
        slot.disconnected_at = time.monotonic()
        slot.last_seen = 0.0
        slot.buttons.clear()
    print(f"\n[DISCONNECTED] P{player_id}; slot reserved for {RECONNECT_GRACE:.0f}s for this phone")
    log_status()

async def handler(ws):
    player_id = None
    try:
        raw = await asyncio.wait_for(ws.recv(), timeout=10)
        try:
            claim = json.loads(raw)
        except (json.JSONDecodeError, TypeError):
            await send_json(ws, {"type": "error", "code": "BAD_CLAIM", "message": "Invalid session request."})
            return

        if not isinstance(claim, dict) or claim.get("type") != "claim":
            await send_json(ws, {"type": "error", "code": "BAD_CLAIM", "message": "Send a player claim first."})
            return

        player_id = await claim_slot(ws, claim)
        if player_id is None:
            await ws.close(code=4003, reason="Player slot unavailable")
            return

        async for raw in ws:
            try:
                packet = json.loads(raw)
            except (json.JSONDecodeError, TypeError):
                continue
            if not isinstance(packet, dict) or packet.get("type") != "input":
                continue
            if packet.get("player") != player_id:
                continue
            buttons = packet.get("buttons", [])
            if not isinstance(buttons, list):
                continue

            clean = {
                str(button).upper() for button in buttons
                if isinstance(button, str) and str(button).upper() in ALLOWED_BUTTONS
            }

            async with state_lock:
                slot = slots[player_id]
                # Only the currently registered socket/session may update this player.
                if slot.websocket is not ws or not slot.connected:
                    continue
                slot.buttons = clean
                slot.last_seen = time.monotonic()
                try:
                    slot.sequence = max(slot.sequence, int(packet.get("sequence", 0)))
                except (ValueError, TypeError):
                    pass
            log_status()

    except asyncio.TimeoutError:
        await send_json(ws, {"type": "error", "code": "CLAIM_TIMEOUT", "message": "Player claim timed out."})
    except Exception as exc:
        print(f"\n[CLIENT ERROR] {type(exc).__name__}: {exc}")
    finally:
        if player_id is not None:
            await disconnect_player(player_id, ws)

async def watchdog():
    while True:
        now = time.monotonic()
        stale_connections = []
        expired = []

        async with state_lock:
            for player_id, slot in slots.items():
                if slot.connected and now - slot.last_seen > STALE_AFTER:
                    stale_connections.append((player_id, slot.websocket))
                elif (
                    not slot.connected and slot.session_token and
                    slot.disconnected_at is not None and
                    now - slot.disconnected_at > RECONNECT_GRACE
                ):
                    expired.append(player_id)

            for player_id in expired:
                slots[player_id] = PlayerSlot()

        for player_id, ws in stale_connections:
            print(f"\n[WATCHDOG] P{player_id} heartbeat expired; closing connection")
            try:
                await ws.close(code=4000, reason="Heartbeat timeout")
            except Exception:
                pass

        if expired:
            for player_id in expired:
                print(f"\n[SESSION EXPIRED] P{player_id} is now free for another phone")
            log_status()

        await asyncio.sleep(0.25)

async def main():
    print("==============================================")
    print(" GameLink Stage 3 — Player Session Manager")
    print(f" Listening on ws://{HOST}:{PORT}")
    print(f" Reconnect reservation: {RECONNECT_GRACE:.0f} seconds")
    print(" Slots: P1 and P2 | Server-authoritative claims")
    print("==============================================")
    async with serve(
        handler, HOST, PORT,
        ping_interval=20, ping_timeout=20, max_size=4096
    ):
        await watchdog()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nGameLink Stage 3 server stopped.")
