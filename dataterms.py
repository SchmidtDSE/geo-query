"""Download terms from STAC: rows of a `"glen:download": false` dataset are not
exported, summaries of it are (#388).

Cooperative, not a security control: anyone who can query a dataset already
sees its rows. The rule (agreed on #388):

- A SELECT reads a flagged dataset when a string literal in it, after the
  https-to-s3 rewrite, names one of the collection's asset paths. Asset hrefs
  may be globs (hex partitions), and a literal that is only a prefix of an
  asset path (a glob over the bucket, or one piece of a path built with ||)
  counts too.
- It is a summary, and allowed, when every route from the outermost SELECT
  down to the flagged table passes through a SELECT with a GROUP BY or an
  aggregate function. DISTINCT and window functions do not count.
- Anything that does not parse, or a shape this does not recognise, is
  restricted. A GROUP BY on a unique id still passes; that gap is accepted.

The server reads the flags from the collections listed in
DOWNLOAD_TERMS_COLLECTIONS (default: KBA), so it never walks the whole catalog.
Records are cached for DOWNLOAD_TERMS_TTL seconds. Private datasets' records
sit behind their apps' sign-in; glen applies the flag for those.
"""
import fnmatch
import json
import os
import re
import threading
import time
import urllib.request

import duckdb

from s3config import rewrite_href, rewrite_sql_hrefs

_DEFAULT_COLLECTIONS = "https://s3-west.nrp-nautilus.io/public-kba/kba-2026-03/sites/collection.json"
_WILD = "*?["

_lock = threading.Lock()
_cache: dict = {}  # url -> (fetched_at, record or None)


def _collection_urls() -> list[str]:
    raw = os.environ.get("DOWNLOAD_TERMS_COLLECTIONS", _DEFAULT_COLLECTIONS)
    return [u.strip() for u in raw.split(",") if u.strip()]


def _ttl() -> float:
    try:
        return float(os.environ.get("DOWNLOAD_TERMS_TTL", "3600"))
    except ValueError:
        return 3600.0


def _fetch(url: str) -> dict:
    with urllib.request.urlopen(url, timeout=10) as r:
        return json.load(r)


def _restricted_collections() -> list[dict]:
    """[{id, title, license, assets: [s3 paths], url}] for each listed collection
    whose record says "glen:download": false. A record that cannot be fetched
    and was never fetched comes back with assets=None: its terms are unknown."""
    out = []
    now = time.time()
    for url in _collection_urls():
        with _lock:
            hit = _cache.get(url)
        if hit is None or now - hit[0] > _ttl():
            try:
                rec = _fetch(url)
            except Exception:
                rec = hit[1] if hit else None  # keep the last good copy
            with _lock:
                _cache[url] = (now, rec)
        else:
            rec = hit[1]
        if rec is None:
            out.append({"id": url, "title": url, "license": "", "assets": None, "url": url})
            continue
        if rec.get("glen:download", True) is not False:
            continue
        assets = [rewrite_href(a["href"]) for a in (rec.get("assets") or {}).values() if a.get("href")]
        out.append({"id": rec.get("id", url), "title": rec.get("title") or rec.get("id", url),
                    "license": rec.get("license", ""), "assets": assets, "url": url})
    return out


def _literal_prefix(path: str) -> str:
    cut = min([path.index(c) for c in _WILD if c in path] or [len(path)])
    return path[:cut]


def _names_asset(literal: str, asset: str) -> bool:
    """True when the SQL string `literal` names (part of) `asset`. Only URL
    strings count: a bare word could be a column name."""
    if "://" not in literal:
        return False
    if any(c in literal for c in _WILD):
        # A glob: it names the asset when their fixed parts overlap.
        lp, ap = _literal_prefix(literal), _literal_prefix(asset)
        return ap.startswith(lp) or lp.startswith(ap)
    if asset.startswith(literal):
        return True  # the path itself, a folder above it, or a piece joined with ||
    return any(c in asset for c in _WILD) and fnmatch.fnmatchcase(literal, asset)


def _strings(node) -> list[str]:
    """Every string value in a parse-tree subtree."""
    if isinstance(node, str):
        return [node]
    if isinstance(node, dict):
        return [s for v in node.values() for s in _strings(v)]
    if isinstance(node, list):
        return [s for v in node for s in _strings(v)]
    return []


_agg_names = None


def _aggregates() -> set[str]:
    global _agg_names
    if _agg_names is None:
        con = duckdb.connect(":memory:")
        try:
            con.sql("LOAD spatial")
        except duckdb.Error:
            pass
        _agg_names = {r[0].lower() for r in con.sql(
            "SELECT DISTINCT function_name FROM duckdb_functions() "
            "WHERE function_type = 'aggregate'").fetchall()}
        con.close()
    return _agg_names


def _has_aggregate(expr) -> bool:
    """An aggregate call in an expression, not inside a subquery or window."""
    if isinstance(expr, list):
        return any(_has_aggregate(e) for e in expr)
    if not isinstance(expr, dict):
        return False
    cls = expr.get("class")
    if cls in ("SUBQUERY", "WINDOW"):
        return False
    if cls == "FUNCTION" and (str(expr.get("function_name", "")).lower() in _aggregates()
                              or str(expr.get("function_name", "")).lower().endswith("_agg")):
        return True
    return any(_has_aggregate(v) for v in expr.values() if isinstance(v, (dict, list)))


class _Unknown(Exception):
    pass


def _ctes(node, outer: dict) -> dict:
    ctes = dict(outer)
    for entry in ((node.get("cte_map") or {}).get("map") or []):
        value = entry["value"]
        ctes[entry["key"]] = value.get("query_node") or value["query"]["node"]
    return ctes


def _leaks(node, flagged, ctes) -> bool:
    """True when un-aggregated rows of a flagged dataset can reach this query
    node's output."""
    kind = node.get("type")
    ctes = _ctes(node, ctes)
    if kind == "SELECT_NODE":
        if node.get("group_expressions") or (node.get("group_sets") or []) \
                or _has_aggregate(node.get("select_list")):
            return False
        return _ref_leaks(node.get("from_table"), flagged, ctes)
    if kind == "SET_OPERATION_NODE":
        parts = node.get("children") or [node.get("left"), node.get("right")]
        if not all(parts):
            raise _Unknown("set operation")
        return any(_leaks(p, flagged, ctes) for p in parts)
    raise _Unknown(kind)


def _ref_leaks(ref, flagged, ctes) -> bool:
    if not ref:
        return False
    kind = ref.get("type")
    if kind == "BASE_TABLE":
        name = ref.get("table_name", "")
        if not ref.get("schema_name") and name in ctes:
            cte = ctes.pop(name)  # a CTE cannot refer to itself here
            try:
                return _leaks(cte, flagged, ctes)
            finally:
                ctes[name] = cte
        return flagged(_strings(ref))
    if kind == "TABLE_FUNCTION":
        return flagged(_strings(ref))
    if kind == "JOIN":
        return _ref_leaks(ref["left"], flagged, ctes) or _ref_leaks(ref["right"], flagged, ctes)
    if kind == "SUBQUERY":
        return _leaks(ref["subquery"]["node"], flagged, ctes)
    if kind == "EMPTY_FROM":
        return False
    if flagged(_strings(ref)):
        raise _Unknown(kind)
    return False


def _parse(sql: str):
    con = duckdb.connect(":memory:")
    try:
        tree = json.loads(con.execute("SELECT json_serialize_sql(?)", [sql]).fetchall()[0][0])
    finally:
        con.close()
    if tree.get("error") or len(tree.get("statements") or []) != 1:
        raise _Unknown("parse")
    return tree["statements"][0]["node"]


def check(sql: str) -> dict:
    """{"allowed": bool, "dataset": id or None, "terms": text or None} for one
    SELECT. Allowed unless it returns rows of a flagged dataset."""
    sql, _ = rewrite_sql_hrefs(sql)
    literals = _strings_in_sql(sql)
    for col in _restricted_collections():
        if col["assets"] is None:
            # Terms unknown: refuse only SQL that names the record's bucket.
            bucket = rewrite_href(col["url"]).split("/")[2] if "://" in col["url"] else ""
            if bucket and any(bucket in s for s in literals):
                return {"allowed": False, "dataset": col["id"],
                        "terms": f"The download terms of {col['id']} could not be checked; try again later."}
            continue

        def flagged(strings, assets=col["assets"]):
            return any(_names_asset(s, a) for s in strings for a in assets)

        if not flagged(literals):
            continue
        try:
            leaks = _leaks(_parse(sql), flagged, {})
        except (_Unknown, KeyError, TypeError, duckdb.Error):
            leaks = True
        if leaks:
            lic = f" (license: {col['license']})" if col["license"] else ""
            return {"allowed": False, "dataset": col["id"],
                    "terms": (f"This reads rows of {col['title']}{lic}, whose terms do not allow "
                              f"downloads. Summaries such as counts or areas by country are allowed.")}
    return {"allowed": True, "dataset": None, "terms": None}


def _strings_in_sql(sql: str) -> list[str]:
    """String literals in `sql`, outside comments."""
    out = []
    for m in re.finditer(r"'(?:[^']|'')*'|--[^\n]*|/\*.*?\*/", sql, re.DOTALL):
        t = m.group(0)
        if t.startswith("'"):
            out.append(t[1:-1].replace("''", "'"))
    return out
