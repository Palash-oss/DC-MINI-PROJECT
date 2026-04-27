import argparse
import asyncio
import contextlib
import datetime
import json
import os
import time
import uuid
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from typing import List, Dict

try:
    from .skeen_algorithm import SkeenNode
except ImportError:
    from skeen_algorithm import SkeenNode

app = FastAPI()

frontend_path = os.path.join(os.path.dirname(__file__), "..", "frontend")
if os.path.exists(frontend_path):
    app.mount("/frontend", StaticFiles(directory=frontend_path), name="frontend")

# Add CORS middleware for frontend access
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# Global state
node_id = None
peers = []
self_url = ""
skeen_node = None
connected_clients: List[WebSocket] = []
peer_status: Dict[str, Dict] = {}
view_id = 1
view_lock = asyncio.Lock()
heartbeat_task = None
failure_timeout_seconds = 6.0
heartbeat_interval_seconds = 2.0
state_file_path = ""
quorum_mode = "majority"

class MessageRequest(BaseModel):
    text: str


class InternalMessage(BaseModel):
    msg_id: str
    text: str
    sender: str
    sender_node_id: str
    timestamp: str | None = None
    lamport_clock: int | None = None


class CommitMessage(BaseModel):
    msg_id: str
    final_sequence: int
    text: str | None = None
    sender: str | None = None
    sender_node_id: str | None = None
    timestamp: str | None = None


class JoinRequest(BaseModel):
    node_id: str
    url: str


class HeartbeatMessage(BaseModel):
    node_id: str
    url: str
    view_id: int


def normalize_peer(peer_url: str) -> str:
    return peer_url.strip().rstrip("/")


def required_quorum(total_participants: int) -> int:
    if quorum_mode == "best-effort":
        return 1
    return (total_participants // 2) + 1


def persist_state():
    if not state_file_path or not skeen_node:
        return

    payload = {
        "node_id": node_id,
        "view_id": view_id,
        "self_url": self_url,
        "peer_status": peer_status,
        "state": skeen_node.get_state_snapshot(),
    }

    os.makedirs(os.path.dirname(state_file_path), exist_ok=True)
    with open(state_file_path, "w", encoding="utf-8") as state_file:
        json.dump(payload, state_file, indent=2)


def load_state_from_disk():
    global view_id, peer_status

    if not state_file_path or not os.path.exists(state_file_path):
        return

    try:
        with open(state_file_path, "r", encoding="utf-8") as state_file:
            payload = json.load(state_file)
        skeen_node.load_state_snapshot(payload.get("state", {}))
        view_id = int(payload.get("view_id", view_id))
        restored_peer_status = payload.get("peer_status", {})
        if isinstance(restored_peer_status, dict):
            peer_status = restored_peer_status
    except Exception as exc:
        print(f"Failed to load state file: {exc}")


def get_live_peers() -> List[str]:
    active = []
    for peer_url, data in peer_status.items():
        if peer_url == self_url:
            continue
        if data.get("alive", False):
            active.append(peer_url)
    return sorted(active)


async def update_peer(peer_url: str, alive: bool):
    global view_id

    peer_url = normalize_peer(peer_url)
    now = time.time()
    prev = peer_status.get(peer_url)

    if prev is None:
        peer_status[peer_url] = {
            "alive": alive,
            "last_seen": now,
        }
        view_id += 1
        return

    was_alive = bool(prev.get("alive", False))
    prev["last_seen"] = now
    prev["alive"] = alive
    if was_alive != alive:
        view_id += 1


async def post_json_with_retry(peer_url: str, path: str, payload: dict, retries: int = 3, timeout: float = 2.0):
    peer_url = normalize_peer(peer_url)
    url = f"{peer_url}{path}"

    last_exc = None
    for attempt in range(retries):
        try:
            async with httpx.AsyncClient() as client:
                resp = await client.post(url, json=payload, timeout=timeout)
            if resp.status_code == 200:
                return resp.json()
        except Exception as exc:
            last_exc = exc
        await asyncio.sleep(0.2 * (2 ** attempt))

    if last_exc:
        raise last_exc
    raise RuntimeError(f"Failed request: {url}")


async def notify_clients():
    """Broadcast hold-back queue and current view to connected frontend clients."""
    data = {
        "queue": skeen_node.hold_back_queue,
        "view": {
            "id": view_id,
            "alive_peers": [self_url] + get_live_peers(),
        },
    }

    stale = []
    for client in connected_clients:
        try:
            await client.send_json(data)
        except Exception:
            stale.append(client)

    for client in stale:
        if client in connected_clients:
            connected_clients.remove(client)


async def heartbeat_monitor():
    global view_id

    while True:
        await asyncio.sleep(heartbeat_interval_seconds)
        now = time.time()

        async with view_lock:
            targets = [p for p in peer_status.keys() if p != self_url]

        for peer_url in targets:
            payload = {"node_id": node_id, "url": self_url, "view_id": view_id}
            try:
                await post_json_with_retry(peer_url, "/internal/heartbeat", payload, retries=1, timeout=1.5)
                async with view_lock:
                    await update_peer(peer_url, True)
            except Exception:
                async with view_lock:
                    entry = peer_status.get(peer_url)
                    if entry and entry.get("alive", False):
                        last_seen = float(entry.get("last_seen", now))
                        if now - last_seen >= failure_timeout_seconds:
                            await update_peer(peer_url, False)

        persist_state()
        await notify_clients()


async def attempt_join_cluster():
    global view_id

    joined_state = None
    seed_peers = [p for p in peers if p and p != self_url]

    for peer_url in seed_peers:
        try:
            response = await post_json_with_retry(
                peer_url,
                "/internal/join",
                {"node_id": node_id, "url": self_url},
                retries=2,
                timeout=2.0,
            )
            async with view_lock:
                await update_peer(peer_url, True)
                for known_peer in response.get("peers", []):
                    await update_peer(known_peer, True)
                remote_view = int(response.get("view_id", view_id))
                view_id = max(view_id, remote_view)

            state = response.get("state")
            if state and not joined_state:
                joined_state = state
        except Exception:
            async with view_lock:
                await update_peer(peer_url, False)

    # Catch-up on restart/new node by loading state from a healthy peer.
    if joined_state and len(skeen_node.hold_back_queue) == 0:
        skeen_node.load_state_snapshot(joined_state)
        persist_state()


async def startup_node():
    global heartbeat_task, node_id, skeen_node, self_url

    if skeen_node is None:
        node_id = node_id or "Node"
        skeen_node = SkeenNode(node_id)

    if not self_url:
        self_url = "http://localhost:8001"

    load_state_from_disk()

    async with view_lock:
        for peer_url in peers:
            if peer_url:
                await update_peer(peer_url, True)
        await update_peer(self_url, True)

    await attempt_join_cluster()
    heartbeat_task = asyncio.create_task(heartbeat_monitor())


async def shutdown_node():
    if heartbeat_task:
        heartbeat_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await heartbeat_task
    persist_state()


@asynccontextmanager
async def lifespan(_: FastAPI):
    await startup_node()
    try:
        yield
    finally:
        await shutdown_node()


app.router.lifespan_context = lifespan

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    connected_clients.append(websocket)
    try:
        # Send initial state
        await websocket.send_json(
            {
                "queue": skeen_node.hold_back_queue,
                "view": {"id": view_id, "alive_peers": [self_url] + get_live_peers()},
            }
        )
        while True:
            await websocket.receive_text() # Keep connection alive
    except WebSocketDisconnect:
        if websocket in connected_clients:
            connected_clients.remove(websocket)

@app.post("/client/send")
async def initiate_message(req: MessageRequest):
    """Local UI calls this to send a message to the P2P network."""
    msg_id = f"{node_id}_{uuid.uuid4().hex[:6]}"
    local_lamport = skeen_node.local_tick()
    message_payload = {
        "msg_id": msg_id,
        "text": req.text,
        "sender": node_id,
        "sender_node_id": node_id,
        "timestamp": datetime.datetime.now().strftime("%I:%M %p"),
        "lamport_clock": local_lamport,
    }

    proposals = [skeen_node.receive_multicast(message_payload)]

    remote_peers = get_live_peers()
    participants = [self_url] + remote_peers
    required = required_quorum(len(participants))

    async def get_proposal(peer_url):
        try:
            response = await post_json_with_retry(peer_url, "/internal/receive", message_payload, retries=2, timeout=2.0)
            return int(response["proposed_sequence"])
        except Exception as exc:
            print(f"Error getting proposal from {peer_url}: {exc}")
            async with view_lock:
                await update_peer(peer_url, False)
            return None

    proposal_tasks = [get_proposal(peer_url) for peer_url in remote_peers]
    results = await asyncio.gather(*proposal_tasks)
    proposals.extend([seq for seq in results if seq is not None])

    proposal_acks = len(proposals)
    if proposal_acks < required:
        skeen_node.remove_message(msg_id)
        persist_state()
        asyncio.create_task(notify_clients())
        return {
            "status": "error",
            "reason": "Proposal quorum not reached",
            "acks": proposal_acks,
            "required": required,
            "participants": participants,
        }

    # Phase 3: Finalize and Commit
    final_seq = max(proposals)

    async def send_commit(peer_url):
        try:
            response = await post_json_with_retry(
                peer_url,
                "/internal/commit",
                {
                    "msg_id": msg_id,
                    "final_sequence": final_seq,
                    "text": message_payload["text"],
                    "sender": message_payload["sender"],
                    "sender_node_id": message_payload["sender_node_id"],
                    "timestamp": message_payload["timestamp"],
                },
                retries=3,
                timeout=2.0,
            )
            return response.get("status") == "finalized"
        except Exception as exc:
            print(f"Error sending commit to {peer_url}: {exc}")
            async with view_lock:
                await update_peer(peer_url, False)
            return False

    commit_tasks = [send_commit(peer_url) for peer_url in remote_peers]
    commit_results = await asyncio.gather(*commit_tasks)
    commit_acks = 1 + sum(1 for ok in commit_results if ok)

    if commit_acks < required:
        skeen_node.remove_message(msg_id)
        persist_state()
        asyncio.create_task(notify_clients())
        return {
            "status": "error",
            "reason": "Commit quorum not reached",
            "acks": commit_acks,
            "required": required,
            "participants": participants,
        }

    skeen_node.finalize_message(msg_id, final_seq, message_payload)
    persist_state()
    asyncio.create_task(notify_clients())

    return {
        "status": "sent",
        "msg_id": msg_id,
        "final_sequence": final_seq,
        "view_id": view_id,
        "participants": participants,
        "acks": commit_acks,
        "required": required,
        "quorum_mode": quorum_mode,
    }

@app.post("/internal/receive")
async def internal_receive(msg: InternalMessage):
    """Phase 2: Receive multicast and return proposed sequence."""
    proposal = skeen_node.receive_multicast(msg.model_dump())
    persist_state()
    asyncio.create_task(notify_clients()) # Update UI
    return {"proposed_sequence": proposal}

@app.post("/internal/commit")
async def internal_commit(commit: CommitMessage):
    """Phase 3: Finalize message delivery."""
    skeen_node.finalize_message(
        commit.msg_id,
        commit.final_sequence,
        {
            "text": commit.text or "",
            "sender": commit.sender or "",
            "sender_node_id": commit.sender_node_id or "",
            "timestamp": commit.timestamp or "",
        },
    )
    persist_state()
    asyncio.create_task(notify_clients()) # Update UI
    return {"status": "finalized"}


@app.post("/internal/heartbeat")
async def internal_heartbeat(hb: HeartbeatMessage):
    async with view_lock:
        await update_peer(hb.url, True)
    return {"status": "ok", "node_id": node_id, "view_id": view_id}


@app.post("/internal/join")
async def internal_join(join_req: JoinRequest):
    async with view_lock:
        await update_peer(join_req.url, True)
    persist_state()
    return {
        "status": "joined",
        "node_id": node_id,
        "view_id": view_id,
        "peers": list(peer_status.keys()),
        "state": skeen_node.get_state_snapshot(),
    }


@app.get("/internal/state")
async def internal_state():
    return {
        "node_id": node_id,
        "view_id": view_id,
        "peers": peer_status,
        "state": skeen_node.get_state_snapshot(),
    }


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "node_id": node_id,
        "view_id": view_id,
        "alive_peers": [self_url] + get_live_peers(),
        "quorum_mode": quorum_mode,
    }

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8001)
    parser.add_argument("--peers", type=str, default="http://localhost:8001,http://localhost:8002,http://localhost:8003")
    parser.add_argument("--id", type=str, default="Node1")
    parser.add_argument("--quorum-mode", type=str, default="majority", choices=["majority", "best-effort"])
    args = parser.parse_args()

    import uvicorn

    node_id = args.id
    quorum_mode = args.quorum_mode
    peers = [normalize_peer(peer_url) for peer_url in args.peers.split(",") if peer_url.strip()]
    self_url = f"http://localhost:{args.port}"
    skeen_node = SkeenNode(node_id)

    state_dir = os.path.join(os.path.dirname(__file__), "state")
    state_file_path = os.path.join(state_dir, f"{node_id.lower()}_state.json")

    uvicorn.run(app, host="0.0.0.0", port=args.port)
