import os
import subprocess
import sys
import time

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
peers = "http://localhost:8001,http://localhost:8002,http://localhost:8003"
quorum_mode = os.environ.get("SYNCCHAT_QUORUM_MODE", "majority")
stop_script = os.path.join(BASE_DIR, "stop_all.ps1")

commands = [
    [sys.executable, "-m", "backend.main", "--port", "8001", "--id", "Node1", "--peers", peers, "--quorum-mode", quorum_mode],
    [sys.executable, "-m", "backend.main", "--port", "8002", "--id", "Node2", "--peers", peers, "--quorum-mode", quorum_mode],
    [sys.executable, "-m", "backend.main", "--port", "8003", "--id", "Node3", "--peers", peers, "--quorum-mode", quorum_mode],
]

processes = []
ports = [8001, 8002, 8003]

print("=====================================================")
print("Starting SyncChat P2P Cluster (3 Nodes) in one terminal...")
print("=====================================================")

def cleanup_running(children):
    for child in children:
        if child.poll() is None:
            child.terminate()

try:
    # Ensure ports are clean before launching to avoid WinError 10048.
    subprocess.run(
        ["powershell", "-ExecutionPolicy", "Bypass", "-File", stop_script],
        cwd=BASE_DIR,
        check=False,
    )

    for cmd in commands:
        p = subprocess.Popen(cmd, cwd=BASE_DIR)
        processes.append(p)
        time.sleep(1)

    time.sleep(2)
    failed = []
    for idx, proc in enumerate(processes):
        if proc.poll() is not None:
            failed.append(ports[idx])

    if failed:
        print("\nCluster failed to start on ports:", ", ".join(str(p) for p in failed))
        for idx, proc in enumerate(processes):
            if proc.poll() is not None:
                print(f"Node on port {ports[idx]} exited with code {proc.returncode}")
        print("Run .\\stop_all.ps1, then retry python run_cluster.py")
        cleanup_running(processes)
        sys.exit(1)

    print("\nAll nodes are running.")
    print("Press Ctrl+C in this terminal to stop all 3 nodes.\n")

    for p in processes:
        p.wait()
except KeyboardInterrupt:
    print("\nShutting down cluster...")
    cleanup_running(processes)
    print("Cluster stopped.")
