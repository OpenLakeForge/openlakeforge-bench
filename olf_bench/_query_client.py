"""Runs queries against Trino or DuckDB from inside the benchmark's query pod, and times them the same way.

Sent to the pod's `client` container on stdin, so it uses only the standard library and the image's own DuckDB. It
prints one JSON line per query. The container has the stage's environment, as a run pod does, and mints its own
Polaris token from it; no key or token is printed.

DuckDB is reached as the platform's query gateway reaches it: each statement goes through `quack_query`, after the
catalog is attached again with a fresh secret. That re-attach is part of the query's time. Trino is reached over its
REST protocol, as dbt and a BI tool reach it. Both are timed from the statement's start to its last row.
"""

from __future__ import annotations

import datetime as dt
import decimal
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

QUACK = "quack:127.0.0.1:9494"


class TimedOut(Exception):
    pass


def literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def mint_token(env) -> str:
    """As openlakeforge_runtime.polaris_token.mint_token, which the DuckDB image does not carry."""
    uri = env.get("OPENLAKEFORGE_CATALOG_TOKEN_URI", "")
    if not uri:
        return ""
    body = {
        "grant_type": "client_credentials",
        "client_id": env[env.get("OPENLAKEFORGE_CATALOG_FLOE_CLIENT_ID_KEY") or "POLARIS_FLOE_CLIENT_ID"],
        "client_secret": env[env.get("OPENLAKEFORGE_CATALOG_FLOE_CLIENT_SECRET_KEY") or "POLARIS_FLOE_CLIENT_SECRET"],
        "scope": env.get("OPENLAKEFORGE_CATALOG_OAUTH_SCOPE") or "PRINCIPAL_ROLE:ALL",
    }
    request = urllib.request.Request(uri, data=urllib.parse.urlencode(body).encode())
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)["access_token"]


def identity(env, token: str, credentials: str) -> list[str]:
    """What makes the pod's `lake` catalog readable: the gateway's own statements, plus the stage key when keyed."""
    keyed = credentials == "keyed"
    statements = [
        "DETACH DATABASE IF EXISTS lake",
        f"CREATE OR REPLACE SECRET person (TYPE iceberg, TOKEN {literal(token)})",
    ]
    if keyed:
        endpoint = env["OPENLAKEFORGE_STORAGE_ENDPOINT"]
        path_style = env.get("OPENLAKEFORGE_STORAGE_PATH_STYLE_ACCESS", "false") == "true"
        key = env[env.get("OPENLAKEFORGE_STORAGE_ACCESS_KEY_ID_KEY") or "AWS_ACCESS_KEY_ID"]
        secret = env[env.get("OPENLAKEFORGE_STORAGE_SECRET_ACCESS_KEY_KEY") or "AWS_SECRET_ACCESS_KEY"]
        statements.append(
            f"CREATE OR REPLACE SECRET stage_storage (TYPE s3, KEY_ID {literal(key)}, SECRET {literal(secret)}, "
            f"REGION {literal(env['OPENLAKEFORGE_STORAGE_REGION'])}, ENDPOINT {literal(endpoint.split('://')[-1])}, "
            f"USE_SSL {str(endpoint.startswith('https://')).lower()}, "
            f"URL_STYLE {literal('path' if path_style else 'vhost')})"
        )
    mode = "none" if keyed else "vended_credentials"
    statements.append(
        f"ATTACH {literal(env['OPENLAKEFORGE_CATALOG_NAME'])} AS lake (TYPE iceberg, "
        f"ENDPOINT {literal(env['OPENLAKEFORGE_CATALOG_REST_URI'])}, SECRET person, ACCESS_DELEGATION_MODE '{mode}')"
    )
    return statements


class DuckDb:
    def __init__(self, env, credentials: str) -> None:
        import duckdb

        self._env = env
        self._credentials = credentials
        self._quack_token = env["QUACK_TOKEN"]
        self._db = duckdb.connect(config={"extension_directory": env["DUCKDB_EXTENSION_DIRECTORY"]})
        self._db.execute("LOAD quack")
        self._token = mint_token(env)

    def _remote(self, sql: str) -> list:
        return (
            self._db.cursor()
            .execute(
                f"SELECT * FROM quack_query({literal(QUACK)}, {literal(sql)}, disable_ssl => true, "
                f"token => {literal(self._quack_token)})"
            )
            .fetchall()
        )

    def run(self, sql: str, timeout: float) -> dict:
        start = time.monotonic()
        box: dict = {}

        def work() -> None:
            try:
                for statement in identity(self._env, self._token, self._credentials):
                    self._remote(statement)
                box["attached"] = time.monotonic()
                box["rows"] = self._remote(sql)
            except Exception as exc:  # noqa: BLE001 - handed to the caller's thread
                box["error"] = exc

        # Quack does not hand control back while a statement runs, so the wait is bounded from another thread.
        thread = threading.Thread(target=work, daemon=True)
        thread.start()
        thread.join(timeout)
        if thread.is_alive():
            raise TimedOut(f"no result after {timeout:.0f} s")
        if "error" in box:
            raise box["error"]
        end = time.monotonic()
        return {"seconds": end - start, "attach_seconds": box["attached"] - start, "rows": box["rows"]}

    def recover(self) -> None:
        """After a failure the server may be restarting (an OOM kill): wait for it, so the next query is not lost."""
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            try:
                self._remote("SELECT 1")
                return
            except Exception:  # noqa: BLE001 - not back yet
                time.sleep(0.5)


class Trino:
    def __init__(self, env) -> None:
        self._base = f"http://{env['OPENLAKEFORGE_QUERY_TRINO_HOST']}:{env['OPENLAKEFORGE_QUERY_TRINO_PORT']}"
        self._headers = {
            "X-Trino-User": env.get("OPENLAKEFORGE_DBT_TRINO_USER") or "olf-bench",
            "X-Trino-Catalog": env["OPENLAKEFORGE_CATALOG_NAME"],
            "X-Trino-Source": "olf-bench",
        }
        token = mint_token(env)
        if token:
            self._headers["X-Trino-Extra-Credential"] = f"token={token}"

    def _call(self, url: str, method: str, data: bytes | None = None) -> dict:
        request = urllib.request.Request(url, data=data, headers=self._headers, method=method)
        try:
            with urllib.request.urlopen(request, timeout=120) as response:
                body = response.read()
                return json.loads(body) if body else {}
        except urllib.error.HTTPError as exc:
            # Trino's protocol: 502, 503 and 504 mean "ask again shortly". `run` does, until its timeout.
            if exc.code not in (502, 503, 504) or method != "GET":
                raise
            time.sleep(0.1)
            return {"nextUri": url}

    def run(self, sql: str, timeout: float) -> dict:
        start = time.monotonic()
        page = self._call(f"{self._base}/v1/statement", "POST", sql.encode())
        rows: list = []
        while True:
            rows += page.get("data") or []
            if page.get("error"):
                raise RuntimeError(f"{page['error'].get('errorName')}: {page['error'].get('message')}")
            following = page.get("nextUri")
            if not following:
                return {"seconds": time.monotonic() - start, "rows": rows}
            if time.monotonic() - start > timeout:
                self._call(following, "DELETE")
                raise TimedOut(f"no result after {timeout:.0f} s")
            page = self._call(following, "GET")

    def recover(self) -> None:
        """The coordinator is the platform's own; nothing here restarts it."""


def plain(value):
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, (dt.datetime, dt.date)):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return float(value)
    return str(value)


def reason(exc: Exception) -> str:
    """The first line only: DuckDB quotes the statement, secrets included, below it."""
    return f"{type(exc).__name__}: {str(exc).splitlines()[0] if str(exc) else ''}"[:500]


def main(request: dict, env) -> int:
    make = (lambda: DuckDb(env, request["credentials"])) if request["engine"] == "duckdb" else (lambda: Trino(env))
    if request.get("wait_seconds"):
        # Startup: ask until the engine answers, as the first person to query does.
        deadline = time.monotonic() + request["wait_seconds"]
        (sql,) = request["queries"].values()
        while True:
            try:
                rows = make().run(sql, 60)["rows"]
                print(json.dumps({"name": "ready", "rows": [[plain(v) for v in row] for row in rows]}), flush=True)
                return 0
            except Exception as exc:  # noqa: BLE001 - not up yet, until the deadline
                if time.monotonic() >= deadline:
                    print(json.dumps({"name": "ready", "error": reason(exc)}), flush=True)
                    return 0  # the line says it failed; a non-zero exit would make kubectl drop it
                time.sleep(0.25)
    engine = make()
    for name, sql in request["queries"].items():
        for turn in range(1, request["rounds"] + 1):
            head = {"name": name, "round": turn}
            try:
                result = engine.run(sql, request["timeout_seconds"])
            except TimedOut as exc:
                # The statement may still run in the server: stop here, and let the harness replace the pod.
                print(json.dumps({**head, "error": str(exc), "timed_out": True}), flush=True)
                return 0
            except Exception as exc:  # noqa: BLE001 - a failed query is a result
                print(json.dumps({**head, "error": reason(exc)}), flush=True)
                engine.recover()
                break
            rows = [[plain(value) for value in row] for row in result.pop("rows")]
            timings = {key: round(value, 4) for key, value in result.items()}
            shown = {"row_count": len(rows), "rows": rows[:1000]} if turn == 1 else {}
            print(json.dumps({**head, **timings, **shown}), flush=True)
    return 0


if __name__ == "__main__":
    code = main(json.loads(sys.argv[1]), os.environ)
    sys.stdout.flush()
    # A thread blocked on a timed-out statement would otherwise hold the process open.
    os._exit(code)
