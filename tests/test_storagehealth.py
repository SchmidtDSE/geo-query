"""The pod's storage check (#675), against real local servers."""
import http.server
import os
import re
import socket
import sys
import threading
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import storagehealth as sh  # noqa: E402


class _Store(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.server.seen.append(dict(self.headers))
        size = sum(len(k) + len(v) for k, v in self.headers.items())
        if self.server.mode == "drop-large" and size > 1200:
            time.sleep(3)  # as on the bad node: the request never arrives
            return
        body = b"x" * self.server.size
        self.send_response(self.server.status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


@pytest.fixture
def store(monkeypatch):
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Store)
    srv.daemon_threads = True
    srv.mode, srv.status, srv.size, srv.seen = "ok", 200, 20000, []
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    srv.url = f"http://127.0.0.1:{srv.server_address[1]}/x"
    monkeypatch.setenv("STORAGE_PROBE", srv.url)
    monkeypatch.setattr(sh, "TIMEOUT", 0.4)
    monkeypatch.setattr(sh, "FRESH", 0.0)
    yield srv
    srv.shutdown()
    srv.server_close()


class TestCheck:
    def test_ok_with_padding(self, store):
        h = sh.StorageHealth()
        assert h.check() and not h.failing()
        assert len(store.seen[0]["X-Probe-Padding"]) == 4096
        assert store.seen[0]["Range"] == "bytes=0-65535"

    def test_large_packets_lost(self, store):
        store.mode = "drop-large"
        assert not sh.StorageHealth().check()

    def test_accepts_and_never_answers(self, monkeypatch, store):
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        s.listen()
        monkeypatch.setenv("STORAGE_PROBE", f"https://127.0.0.1:{s.getsockname()[1]}/x")
        t = time.monotonic()
        assert not sh.StorageHealth().check()
        assert time.monotonic() - t < 2
        s.close()

    @pytest.mark.parametrize("status", [403, 404, 500, 503])
    def test_any_answer_counts_as_reached(self, store, status):
        store.status = status
        assert sh.StorageHealth().check()

    def test_fails_after_three_and_clears_on_one(self, store, capsys):
        h = sh.StorageHealth()
        h.check()
        store.mode = "drop-large"
        assert [(h.check(), h.failing())[1] for _ in range(3)] == [False, False, True]
        assert h.problem() == "127.0.0.1: ReadTimeout"
        store.mode = "ok"
        assert h.check() and not h.failing() and h.problem() is None
        err = capsys.readouterr().err
        assert err.count("storage unreachable") == 1 and err.count("reachable again") == 1

    def test_a_pod_that_never_reached_storage_fails_at_once(self, store):
        store.mode = "drop-large"
        h = sh.StorageHealth()
        h.check()
        assert h.failing()

    def test_a_recent_result_is_reused(self, store, monkeypatch):
        monkeypatch.setattr(sh, "FRESH", 60)
        h = sh.StorageHealth()
        assert h.check() and h.check()
        assert len(store.seen) == 1

    def test_refuses_only_when_failing_and_a_new_check_fails(self, store):
        h = sh.StorageHealth()
        assert not h.cannot_reach() and store.seen == []  # healthy: no I/O
        store.mode = "drop-large"
        h.check()
        assert h.cannot_reach()
        store.mode = "ok"
        assert not h.cannot_reach()

    def test_background_thread(self, store, monkeypatch):
        monkeypatch.setattr(sh, "INTERVAL", 0.05)
        monkeypatch.setattr(sh, "RETRY_INTERVAL", 0.05)
        h = sh.StorageHealth()
        assert h.start()
        store.mode = "drop-large"
        end = time.monotonic() + 8
        while not h.failing() and time.monotonic() < end:
            time.sleep(0.05)
        assert h.failing()

    def test_off_without_the_setting(self, monkeypatch):
        monkeypatch.delenv("STORAGE_PROBE", raising=False)
        h = sh.StorageHealth()
        assert not h.start() and not h.failing()

    def test_s3_paths_use_the_default_endpoint(self, monkeypatch):
        monkeypatch.setenv("S3_DEFAULT_ENDPOINT", "store.example")
        monkeypatch.setenv("STORAGE_PROBE", "s3://b/k.json, https://other.example/x,junk")
        assert sh.probe_urls() == ["https://store.example/b/k.json", "https://other.example/x"]


class TestReadsDefaultStore:
    @pytest.mark.parametrize("sql,args,expected", [
        ("SELECT * FROM read_parquet('s3://public-x/a.parquet')", (), True),
        ("SELECT * FROM read_parquet('https://s3-west.nrp-nautilus.io/public-x/a.parquet')", (), True),
        ("SELECT 1", (), False),
        ("SELECT * FROM read_parquet('s3://us-west-2.opendata.source.coop/a.parquet')", (), False),
        ("SELECT * FROM read_parquet('s3://mine/a.parquet')", ("s3.example", None), False),
        ("SELECT * FROM read_parquet('s3://mine/a.parquet')", ("s3.example", "s3://mine"), False),
        ("SELECT * FROM read_parquet(['s3://mine/a.parquet', 's3://public-x/a.parquet'])",
         ("s3.example", "s3://mine"), True),
    ])
    def test_paths(self, sql, args, expected):
        assert sh.reads_default_store(sql, *args) is expected


def test_the_proxy_falls_back_when_no_pod_reaches_storage():
    """/storagez decides between pods, never whether the service is up."""
    with open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                           "k8s", "dev-proxy.yaml")) as f:
        text = f.read()
    checks = dict(re.findall(r"backend (\w+)\n\s+balance leastconn\n\s+option httpchk GET (\S+)", text))
    assert checks == {"query_slots": "/storagez", "other_calls": "/storagez",
                      "query_slots_any": "/readyz", "other_calls_any": "/readyz"}
    assert "default_backend other_calls_any" in text
