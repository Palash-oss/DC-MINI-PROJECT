# SyncChat - Fault-Tolerant Total-Order Group Chat

SyncChat is a replicated distributed chat system using a Skeen-style three-phase total-order multicast flow.

## Concepts Implemented

1. Logical time:
   - Lamport-style logical counters are maintained per node.
   - Sender includes logical time in multicast payloads.
   - Receivers merge logical time and increment before proposing sequence numbers.
2. Total-order multicast:
   - Proposal phase: peers propose sequence numbers.
   - Agreement phase: sender chooses max proposal as final sequence.
   - Commit phase: final sequence is multicast to replicas.
3. State machine replication:
   - Each node keeps a deterministic hold-back queue replica.
   - Queue sorting uses deterministic tie-breaking by sequence and node ID.
4. Membership and view tracking:
   - Nodes track active peers and maintain a view ID.
   - Join endpoint allows dynamic membership discovery.
5. Failure detection:
   - Heartbeats plus timeouts mark peers as suspect/dead.
   - Message flow uses the currently live view.
6. Reliability hardening:
   - Retry with backoff for inter-node proposal and commit RPCs.
   - Idempotent proposal handling protects against duplicate retries.
   - Majority quorum mode requires quorum in both proposal and commit phases.
7. Crash recovery support:
   - Node state (clock, queue, view/peers) is persisted to disk.
   - Restarted/new nodes can rejoin and catch up from peers.

## Prerequisites

- Python 3.8+
- fastapi
- uvicorn
- httpx

## Install

```powershell
cd "C:\Users\Palash\DC MINI PROJECT\sync-chat"
.\venv\Scripts\activate
pip install fastapi uvicorn httpx
```

## Run (Recommended)

```powershell
cd "C:\Users\Palash\DC MINI PROJECT\sync-chat"
.\stop_all.ps1
.\venv\Scripts\activate
python run_cluster.py
```

## Open Frontend Tabs

- http://localhost:8001/frontend/index.html?port=8001&id=Node1
- http://localhost:8002/frontend/index.html?port=8002&id=Node2
- http://localhost:8003/frontend/index.html?port=8003&id=Node3

## Useful Endpoints

- Health: /health
- View and state snapshot: /internal/state
- Join handler: /internal/join
- Heartbeat handler: /internal/heartbeat

## Quorum Modes

- `majority` (default): message is delivered only if proposal quorum and commit-ack quorum are both reached.
- `best-effort`: message delivery proceeds without strict majority constraints.

Single node example:

```powershell
python -m backend.main --port 8001 --id Node1 --peers http://localhost:8001,http://localhost:8002,http://localhost:8003 --quorum-mode majority
```

## Notes

- Browser tabs may cache old JS aggressively. Use Ctrl+F5 if status does not update.
- State files are written under backend/state per node.
