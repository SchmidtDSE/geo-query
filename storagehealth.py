"""Whether this pod can reach object storage (#675).

A pod can be healthy while its network is not: one node dropped packets over
about 1.2 KB, so small requests and the health checks passed, and every query
and upload sent to its pod hung until the client gave up.

With STORAGE_PROBE set to one or more objects (comma separated, s3:// on the
default endpoint or an http(s) URL), a background thread reads each of them
every 30 s. The request carries 4 KB of padding and asks for up to 64 KB, so
packets of full size must pass in both directions. Any HTTP answer counts as
reached, whatever its status: this checks the pod's network, not the store, and
an object that has been removed must not take every pod out.

`/storagez` reports the last result with no I/O. The proxy prefers pods that
pass it, and uses every ready pod when none does, so that a storage outage,
which all pods see, leaves the service up. `/readyz` does not change, because
Kubernetes would then remove all the pods at once.

Three failures in a row mark the pod as failing, or one if it has never reached
storage. One success clears it. While it is failing, a query or upload that
needs the store tries once more and is refused at once if that fails too.
"""
import os
import re
import sys
import threading
import time

import httpx

from s3config import default_object_url, get_sources, rewrite_sql_hrefs

INTERVAL = 30.0         # seconds between checks while all is well
RETRY_INTERVAL = 10.0   # after a failure
TIMEOUT = 5.0           # for one object, start to end
FAILURES = 3
FRESH = 5.0             # a result this recent is not checked again
_PADDING = "x" * 4096
_READ = 65536

QUERY_MESSAGE = ("SQL Error: this server cannot reach the data storage at the moment. "
                 "The SQL is not the cause. Run the same query again.")
UPLOAD_MESSAGE = "This server cannot reach storage at the moment. Try the upload again."


def probe_urls() -> list[str]:
    """The URLs in STORAGE_PROBE. Read per call, so tests can set it."""
    out = []
    for item in os.environ.get("STORAGE_PROBE", "").split(","):
        item = item.strip()
        if item.startswith("s3://"):
            out.append(default_object_url(item))
        elif item.startswith(("http://", "https://")):
            out.append(item)
    return out


def _reach(url: str) -> str | None:
    """None if `url` answered in full within TIMEOUT, else what went wrong."""
    deadline = time.monotonic() + TIMEOUT
    try:
        with httpx.stream("GET", url, timeout=TIMEOUT, headers={
                "Range": f"bytes=0-{_READ - 1}", "X-Probe-Padding": _PADDING}) as r:
            size = 0
            for chunk in r.iter_raw():
                size += len(chunk)
                if size >= _READ:
                    break
                if time.monotonic() > deadline:
                    return "SlowRead"
        return None
    except Exception as e:
        return type(e).__name__


class StorageHealth:
    def __init__(self):
        self._lock = threading.Lock()        # guards the fields below
        self._checking = threading.Lock()    # one check at a time
        self._failures = 0
        self._reached = False
        self._failing = False
        self._problem = None
        self._checked_at = None

    def failing(self) -> bool:
        with self._lock:
            return self._failing

    def problem(self) -> str | None:
        with self._lock:
            return self._problem if self._failing else None

    def check(self) -> bool:
        """Read every probe object now; True if all answered. A result newer
        than FRESH, from another thread, is used as it is."""
        with self._checking:
            with self._lock:
                if self._checked_at is not None and time.monotonic() - self._checked_at < FRESH:
                    return self._failures == 0
            problem = None
            for url in probe_urls():
                if (what := _reach(url)):
                    problem = f"{httpx.URL(url).host}: {what}"
                    break
            self._record(problem)
            return problem is None

    def _record(self, problem: str | None) -> None:
        with self._lock:
            self._checked_at = time.monotonic()
            was = self._failing
            if problem is None:
                self._failures, self._reached, self._failing = 0, True, False
            else:
                self._failures += 1
                if self._failures >= FAILURES or not self._reached:
                    self._failing = True
            self._problem = problem
            now = self._failing
        if now and not was:
            print(f"⚠️ storage unreachable from this pod ({problem})", file=sys.stderr)
        elif was and not now:
            print("✅ storage reachable again", file=sys.stderr)

    def cannot_reach(self) -> bool:
        """Whether to refuse a request that needs storage: the pod is already
        failing and a new check fails too. Blocks for up to TIMEOUT per object,
        and only while failing; a healthy pod does no I/O here."""
        return self.failing() and not self.check()

    def start(self) -> bool:
        """Start the background checks; False if STORAGE_PROBE names nothing."""
        if not probe_urls():
            return False

        def loop():
            while True:
                try:
                    ok = self.check()
                except Exception as e:  # the check must not die
                    print(f"⚠️ storage check failed to run: {type(e).__name__}", file=sys.stderr)
                    ok = True
                time.sleep(INTERVAL if ok else RETRY_INTERVAL)

        threading.Thread(target=loop, name="storage-health", daemon=True).start()
        return True


HEALTH = StorageHealth()

_S3_LITERAL = re.compile(r"'(s3://[^']*)'", re.IGNORECASE)


def reads_default_store(sql: str, s3_endpoint: str | None = None, s3_scope: str | None = None) -> bool:
    """Whether `sql` names a path on the default endpoint, the one the probe
    checks. Paths under a registry source's scope or the caller's own endpoint
    are elsewhere, and may still work."""
    if s3_endpoint and not s3_scope:
        return False
    elsewhere = [s for s in [(src.get("secret") or {}).get("scope") for src in get_sources()] if s]
    if s3_endpoint:
        elsewhere.append(s3_scope)
    sql, _ = rewrite_sql_hrefs(sql)
    return any(not path.startswith(tuple(elsewhere)) for path in _S3_LITERAL.findall(sql))
