const urlParams = new URLSearchParams(window.location.search);
const PORT = urlParams.get("port") || "8001";
const NODE_ID = urlParams.get("id") || "Node1";

const WS_URL = `ws://localhost:${PORT}/ws`;
const API_URL = `http://localhost:${PORT}`;

const chatMessages = document.getElementById("chat-messages");
const queueList = document.getElementById("queue-list");
const messageForm = document.getElementById("message-form");
const messageInput = document.getElementById("message-input");
const nodeInfo = document.getElementById("node-info");
const connectionDot = document.getElementById("connection-dot");

nodeInfo.textContent = `${NODE_ID} (Port ${PORT})`;

let socket;
let pingTimer;

function connectWS() {
	socket = new WebSocket(WS_URL);

	socket.onopen = () => {
		connectionDot.className = "dot green";
		nodeInfo.textContent = `${NODE_ID} (Port ${PORT})`;

		if (pingTimer) {
			clearInterval(pingTimer);
		}
		// Keep the WS session active for servers expecting client traffic.
		pingTimer = setInterval(() => {
			if (socket && socket.readyState === WebSocket.OPEN) {
				socket.send("ping");
			}
		}, 15000);
	};

	socket.onmessage = (event) => {
		const data = JSON.parse(event.data);
		if (data.queue) {
			updateUI(data.queue);
		}
	};

	socket.onclose = () => {
		connectionDot.className = "dot red";
		nodeInfo.textContent = "Connecting...";
		if (pingTimer) {
			clearInterval(pingTimer);
			pingTimer = null;
		}
		setTimeout(connectWS, 2000);
	};

	socket.onerror = (error) => {
		console.error("WebSocket error:", error);
	};
}

function updateUI(queue) {
	queueList.innerHTML = "";
	queue.forEach((msg) => {
		const div = document.createElement("div");
		div.className = "queue-item";
		div.innerHTML = `
			<div class="meta">
				<span>ID: ${msg.msg_id}</span>
				<span class="badge ${String(msg.status).toLowerCase()}">${msg.status}</span>
			</div>
			<div class="text">${msg.text}</div>
			<div class="meta" style="margin-top:5px">
				<span>Seq: ${msg.sequence}</span>
				<span>By: ${msg.sender}</span>
			</div>
		`;
		queueList.appendChild(div);
	});

	chatMessages.innerHTML = "";
	const deliveredMessages = queue
		.filter((m) => m.status === "DELIVERED")
		.sort((a, b) => a.sequence - b.sequence);

	deliveredMessages.forEach((msg) => {
		const isOwn = String(msg.sender) === String(NODE_ID);
		const div = document.createElement("div");
		div.className = `message ${isOwn ? "own" : "other"}`;
		div.innerHTML = `
			<div class="sender">${msg.sender}</div>
			<div class="text">${msg.text}</div>
			<div class="footer">
				<span class="time">${msg.timestamp || ""}</span>
				<span class="seq">#${msg.sequence}</span>
			</div>
		`;
		chatMessages.appendChild(div);
	});

	chatMessages.scrollTop = chatMessages.scrollHeight;
}

messageForm.addEventListener("submit", async (e) => {
	e.preventDefault();
	const text = messageInput.value.trim();
	if (!text) {
		return;
	}

	messageInput.value = "";

	try {
		await fetch(`${API_URL}/client/send`, {
			method: "POST",
			headers: { "Content-Type": "application/json" },
			body: JSON.stringify({ text }),
		});
	} catch (err) {
		console.error("Failed to send message:", err);
	}
});

connectWS();