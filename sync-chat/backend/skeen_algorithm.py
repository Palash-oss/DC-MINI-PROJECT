class SkeenNode:
    def __init__(self, node_id):
        self.node_id = node_id
        self.clock = 0
        self.hold_back_queue = []  # List of dicts: {"msg_id", "text", "sender", "sequence", "status", "node_id"}

    def _sort_queue(self):
        # Deterministic tie-breaker keeps order identical on all replicas.
        self.hold_back_queue.sort(key=lambda x: (x["sequence"], x["node_id"]))

    def _find_message(self, msg_id):
        for msg in self.hold_back_queue:
            if msg["msg_id"] == msg_id:
                return msg
        return None

    def remove_message(self, msg_id):
        self.hold_back_queue = [msg for msg in self.hold_back_queue if msg["msg_id"] != msg_id]
        self._sort_queue()

    def local_tick(self):
        self.clock += 1
        return self.clock

    def receive_multicast(self, message):
        """
        Phase 1 & 2: Receive message, mark as PENDING, propose sequence number.
        """
        existing = self._find_message(message["msg_id"])
        if existing:
            # Idempotent proposal handling for retries.
            return existing["sequence"]

        # Lamport receive rule: merge sender logical time then increment.
        incoming_clock = int(message.get("lamport_clock", 0))
        self.clock = max(self.clock, incoming_clock) + 1
        proposed_sequence = self.clock

        # Add to queue
        msg_entry = {
            "msg_id": message["msg_id"],
            "text": message["text"],
            "sender": message["sender"],
            "sequence": proposed_sequence,
            "status": "PENDING",
            "node_id": message["sender_node_id"], # The node that sent the message
            "timestamp": message.get("timestamp", "")
        }
        self.hold_back_queue.append(msg_entry)

        self._sort_queue()

        return proposed_sequence

    def finalize_message(self, msg_id, final_sequence, message=None):
        """
        Phase 3: Update message with final sequence, mark as DELIVERED, update clock.
        """
        self.clock = max(self.clock, int(final_sequence)) + 1

        msg = self._find_message(msg_id)
        if msg:
            msg["sequence"] = int(final_sequence)
            msg["status"] = "DELIVERED"
        elif message:
            self.hold_back_queue.append(
                {
                    "msg_id": msg_id,
                    "text": message.get("text", ""),
                    "sender": message.get("sender", ""),
                    "sequence": int(final_sequence),
                    "status": "DELIVERED",
                    "node_id": message.get("sender_node_id", ""),
                    "timestamp": message.get("timestamp", ""),
                }
            )

        self._sort_queue()
        return self.hold_back_queue

    def get_state_snapshot(self):
        return {
            "clock": self.clock,
            "hold_back_queue": list(self.hold_back_queue),
        }

    def load_state_snapshot(self, snapshot):
        if not snapshot:
            return
        self.clock = int(snapshot.get("clock", 0))
        queue = snapshot.get("hold_back_queue", [])
        if isinstance(queue, list):
            self.hold_back_queue = queue
            self._sort_queue()
