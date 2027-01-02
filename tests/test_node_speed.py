"""The NRP node-speed sidecar and the proxy settings that read it (#669)."""
import os
import re
import socket
import sys
import threading

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "k8s"))

import node_speed  # noqa: E402
import pytest  # noqa: E402
import yaml  # noqa: E402


def _read(*path):
    with open(os.path.join(ROOT, *path)) as f:
        return f.read()


def test_weight_falls_with_the_square_of_speed_and_never_reaches_zero():
    full = node_speed.FULL_SPEED
    assert node_speed.weight(full) == node_speed.weight(3 * full) == 100
    assert node_speed.weight(full / 2) == 25
    # HAProxy drains a server whose weight is 0.
    assert node_speed.weight(0) == 1


def test_measure_counts_the_work_of_every_process():
    assert node_speed.measure(processes=2, seconds=0.05) > 0


def test_agent_answers_with_a_percentage():
    agent = node_speed.Agent(("127.0.0.1", 0), node_speed.Reply)
    threading.Thread(target=agent.serve_forever, daemon=True).start()
    try:
        agent.weight = 37
        with socket.create_connection(agent.server_address, timeout=5) as c:
            assert c.makefile().read() == "37%\n"
    finally:
        agent.shutdown()
        agent.server_close()


@pytest.mark.parametrize("name", ["dev-proxy", "bench-proxy", "proxy", "schmidtdse-proxy"])
def test_proxies_read_the_port_and_balance_by_weight(name):
    text = _read("k8s", f"{name}.yaml")
    for backend in ("query_slots", "query_slots_any"):
        block = re.search(rf"    backend {backend}\n(.*?)(?=\n\n|\n---)", text, re.S)[1]
        assert "balance roundrobin" in block   # leastconn ignores weights between idle pods
        assert "maxconn 1 " in block
        assert f"agent-port {node_speed.PORT}" in block


def test_the_server_has_no_part_in_it():
    """NRP only: nothing the server loads may depend on the sidecar."""
    for name in os.listdir(ROOT):
        if name.endswith(".py"):
            assert "node_speed" not in _read(name), name


def test_dev_runs_one_image_in_both_containers():
    images = re.findall(r"^\s*image: (\S+)", _read("k8s", "dev-deployment.yaml"), re.M)
    assert len(images) == 2 and len(set(images)) == 1


@pytest.mark.parametrize("name", ["dev-deployment", "bench-deployment", "deployment",
                                  "schmidtdse-deployment"])
def test_the_sidecar_keeps_the_pod_within_the_nrp_exemption(name):
    spec = yaml.safe_load(_read("k8s", f"{name}.yaml"))["spec"]["template"]["spec"]
    requests = {c["name"]: c["resources"]["requests"] for c in spec["containers"]}
    assert set(requests) == {"server", "node-speed"}
    assert sum(int(r["memory"].removesuffix("Mi")) for r in requests.values()) <= 2048


def test_schmidtdse_policies_let_only_the_proxy_read_the_weight():
    """A blocked port is silent: every pod would count as fast."""
    def rules(path, name, direction):
        policies = {d["metadata"]["name"]: d for d in yaml.safe_load_all(_read("k8s", path))
                    if d["kind"] == "NetworkPolicy"}
        peer = {"ingress": "from", "egress": "to"}[direction]
        return [r[peer] for r in policies[name]["spec"][direction]
                if node_speed.PORT in [p["port"] for p in r["ports"]]]

    def pods(app):
        return [[{"podSelector": {"matchLabels": {"app": app}}}]]

    assert rules("schmidtdse-networkpolicy.yaml", "duckdb-mcp-containment",
                 "ingress") == pods("duckdb-mcp-proxy")
    assert rules("schmidtdse-proxy.yaml", "duckdb-mcp-proxy-containment",
                 "egress") == pods("duckdb-mcp")
