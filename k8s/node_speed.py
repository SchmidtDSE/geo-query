"""NRP only: tell the query proxy how fast this pod's node is (#669, item 14).

NRP nodes differ widely in speed: one worldwide query took 134 s on one 64-core
node and 517 s on another. This runs as a sidecar next to the MCP server in the
NRP Deployments. The server does not know about it, and other deployments
(cirrus, a laptop) do not run it.

Every 2 minutes it counts how much work 32 processes do in half a second, which
depends on both the processor and how busy the node is. It answers each TCP
connection on port 8001 with a weight such as `40%`, the format of HAProxy's
agent-check. The best of the last 5 results counts, because a test that runs
during a query measures the query and not the node.
"""
import os
import socketserver
import sys
import threading
import time
from collections import deque

PORT = 8001
INTERVAL = 120.0
SECONDS = 0.5
PROCESSES = 32
# Work per second that earns full weight: 32 fast cores. Only the ratio between
# pods matters, so this needs no tuning for a new node.
FULL_SPEED = 32 * 20_000.0


def _work(start: float, seconds: float) -> int:
    """Units of fixed integer work done between `start` and `start + seconds`."""
    time.sleep(max(0.0, start - time.monotonic()))
    end, units, x = start + seconds, 0, 1
    while time.monotonic() < end:
        for _ in range(500):
            x = (x * 1103515245 + 12345) & 0xFFFFFFFF
        units += 1
    return units


def measure(processes: int = PROCESSES, seconds: float = SECONDS) -> float:
    """Units of work per second over all the processes together."""
    start = time.monotonic() + 0.2   # all of them begin together
    children = []
    try:
        for _ in range(processes):
            r, w = os.pipe()
            pid = os.fork()
            if pid == 0:
                try:
                    os.write(w, str(_work(start, seconds)).encode())
                finally:
                    os._exit(0)
            os.close(w)
            children.append((pid, r))
    finally:
        total = 0
        for pid, r in children:
            total += int(os.read(r, 32) or 0)
            os.close(r)
            os.waitpid(pid, 0)
    return total / seconds


def weight(speed: float) -> int:
    """1 to 100. Squared, so a pod at half speed gets a quarter of the queries."""
    return max(1, min(100, round(100 * (speed / FULL_SPEED) ** 2)))


class Agent(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True
    weight = 100   # until the first test is done

    def handle_error(self, request, client_address):
        pass       # a check that hung up early


class Reply(socketserver.BaseRequestHandler):
    def handle(self):
        self.request.sendall(f"{self.server.weight}%\n".encode())


def main():
    agent = Agent(("", PORT), Reply)
    threading.Thread(target=agent.serve_forever, daemon=True).start()
    recent = deque(maxlen=5)
    while True:
        # An exit here would make the whole pod not ready, so never stop.
        try:
            recent.append(measure())
            agent.weight = weight(max(recent))
            print(f"node speed {recent[-1]:.0f}, weight {agent.weight}%", flush=True)
        except Exception as e:
            print(f"speed test failed: {type(e).__name__}", file=sys.stderr, flush=True)
        time.sleep(INTERVAL)


if __name__ == "__main__":
    main()
