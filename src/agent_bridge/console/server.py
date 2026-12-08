"""HTTP for the console: static page, token-protected JSON API and the live event stream."""

import argparse
import json
import os
import queue
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

import agent_bridge

from .. import _native, config
from ..errors import BridgeError, HistoryError
from ..validation import check_ident
from . import actions, admin, auth, capacity, events, kill, leaks, links, metrics, processes, sessions, usage, worktrees
from .processes import ERRORS, Refused

STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")
STATIC = {
    "/": ("index.html", "text/html"),
    "/app.js": ("app.js", "text/javascript"),
    "/app.css": ("app.css", "text/css"),
    "/markup.js": ("markup.js", "text/javascript"),
    "/links.js": ("links.js", "text/javascript"),
}
CSP = (
    "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; "
    "base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
)
REQUEST_MAX = 256 * 1024
DMS_SHOWN = 200
# /api/state's shape, documented in docs/API.md: additions keep it, a removed or changed key bumps it
STATE_SCHEMA = 1
ROOMS_SHOWN = 50
EXCERPT = 200


def agent_detail(query):
    v = sessions.find(query)
    out = {
        "agent": v,
        "activity": sessions.activity(v["session"]) if v["session"] else [],
        "dms": [],
        "dm_peers": [],
        "rooms": [],
        "ledger": None,
    }
    if v["addr"]:
        try:
            out["dms"] = admin.with_ids(_native.history_call("dms", as_=v["addr"], last=DMS_SHOWN)["messages"])
            out["dm_peers"] = dm_peers(v["addr"], out["dms"])
        except HistoryError as e:
            out["dms_error"] = str(e)
        out["rooms"] = room_activity(v["addr"], v.get("rooms") or [])
        try:
            out["ledger"] = admin.ledger_of(v["addr"], admin.dump())
        except Refused as e:
            out["ledger"] = {"error": str(e)}
    return out


def dm_peers(addr, dms):
    """Everyone addr exchanged DMs with in dms, newest first: the last message's time and its direction."""
    peers = {}
    for m in dms:
        to = m.get("topic", "").removeprefix("inbox/").split("/")[0]
        sent = m.get("from") == addr
        peer = to if sent else m.get("from")
        if not peer or peer == addr:
            continue
        if peer not in peers or m.get("ts", 0) > peers[peer]["last_ts"]:
            peers[peer] = {"addr": peer, "last_ts": m.get("ts", 0), "direction": "out" if sent else "in"}
    return sorted(peers.values(), key=lambda p: -p["last_ts"])


def room_activity(addr, rooms):
    """The rooms addr is in, each with its newest post (an excerpt), at most ROOMS_SHOWN of them."""
    out = []
    for room in rooms[:ROOMS_SHOWN]:
        row = {"room": room, "last_post": None}
        try:
            last = _native.history_call("room", as_=addr, room=room, last=1)["messages"]
        except HistoryError as e:
            row["error"] = str(e)
        else:
            if last:
                m = admin.with_ids(last)[0]
                body = m.get("body", "")
                row["last_post"] = {
                    "id": m.get("id"),
                    "ts": m.get("ts"),
                    "from": m.get("from"),
                    "excerpt": body if len(body) <= EXCERPT else body[: EXCERPT - 1] + "…",
                }
        out.append(row)
    return out


KINDS = {"agents", "audit", "broker", "job", "msg", "pin", "room"}


def stream_filter(query):
    """The events a stream keeps: ?kinds=a,b (default all) and ?room=R, which narrows msg, pin and room events to
    room R and leaves the other kinds alone."""
    kinds = {k for k in query.get("kinds", "").split(",") if k} or KINDS
    if bad := kinds - KINDS:
        raise BridgeError(f"kinds: unknown {', '.join(sorted(bad))} (known: {', '.join(sorted(KINDS))})")
    room = query.get("room")
    if room is not None:
        room = check_ident(room, "room")

    def room_of(e):
        if e["kind"] == "msg":
            topic = e["msg"].get("topic", "")
            return topic[5:] if topic.startswith("room/") else None
        if e["kind"] == "pin":
            return e.get("room")
        if e["kind"] == "room":
            return (e.get("info") or {}).get("room")
        return room

    return lambda e: e["kind"] in kinds and (room is None or room_of(e) == room)


def state(_query):
    return {
        "schema": STATE_SCHEMA,
        "agents": sessions.entities(),
        "messages": admin.backlog(),
        "audit": actions.audit_tail(),
        "jobs": processes.job_list(),
        "connected": admin.held["bus"] is not None,
        "rooms": admin.settings,
        "pins": admin.pins,
        "broker": {"dropped": admin.dropped()},
        "version": {"package": agent_bridge.__version__, "native": _native.__version__},
        "links": links.current,
        "auth": _native.auth_mode(),
    }


def kill_preview(query):
    """What a room kill or a single agent's stop would do, with the same options the POST takes."""
    room, addr = query.get("room"), query.get("addr")
    targets = kill.plan(room, query.get("signal", "terminate"), query.get("kill_sessions") == "true", addr=addr)
    return {"room": room, "addr": addr, "targets": [kill.public(t) for t in targets]}


def audit(query):
    def number(key):
        try:
            return float(query[key]) if key in query else None
        except ValueError:
            raise Refused(f"{key} must be a unix time") from None

    return actions.audit_query(query.get("action"), query.get("target"), number("since"), number("until"))


READS = {
    "/api/state": state,
    "/api/agent": agent_detail,
    "/api/room": lambda q: _native.rooms_info(q.get("room", "")),  # "" is refused as a bad room name, None a TypeError
    "/api/room/kill": kill_preview,
    "/api/agent/stop": lambda q: kill_preview({**q, "room": None}),
    "/api/ledger": lambda _q: admin.dump(),
    "/api/claims": lambda _q: admin.claims(),
    "/api/worktrees": worktrees.snapshot,
    "/api/capacity": lambda _q: capacity.snapshot(),
    "/api/leaks": lambda _q: leaks.report(),
    "/api/audit": audit,
    "/api/usage": lambda _q: usage.snapshot(),
}


class Handler(BaseHTTPRequestHandler):
    token = None
    headless = False

    def do_GET(self):
        url = urlsplit(self.path)
        if not auth.host_ok(self.headers):
            return self.send_error(403)
        if url.path == "/metrics":
            # Read-only and loopback-only like the page itself, so a scraper needs no token; session and agent names
            # (titles, branches) only go to one that sends it.
            names = auth.scraper_ok(self.headers, self.token)
            return self.reply(
                200, metrics.exposition(metrics.collect(names)).encode(), "text/plain; version=0.0.4; charset=utf-8"
            )
        if url.path in STATIC and self.headless:
            return self.json(404, {"error": "headless console: no web page, use the API or agent-bridge-admin"})
        if url.path in STATIC:
            name, ctype = STATIC[url.path]
            with open(os.path.join(STATIC_DIR, name), "rb") as f:
                return self.reply(200, f.read(), f"{ctype}; charset=utf-8")
        if not auth.token_ok(self.headers, self.token):
            return self.json(401, {"error": "admin token required"})
        query = {k: v[0] for k, v in parse_qs(url.query, keep_blank_values=True).items()}
        try:
            if url.path == "/api/stream":
                return self.stream(
                    stream_filter(query), self.headers.get("Last-Event-ID") or query.get("last_event_id")
                )
            if url.path in READS:
                return self.json(200, READS[url.path](query))
        except ERRORS as e:
            return self.json(400, {"error": str(e)})
        self.json(404, {"error": "not found"})

    def do_POST(self):
        peer, action = f"{self.client_address[0]}:{self.client_address[1]}", self.path.removeprefix("/api/")
        if not auth.host_ok(self.headers):
            return self.send_error(403)
        if self.path not in actions.ROUTES:
            return self.json(404, {"error": "not found"})
        if not auth.origin_ok(self.headers):
            actions.audit("unknown", peer, action, None, "refused: bad Origin")
            return self.json(403, {"error": "cross-origin request refused"})
        if not auth.token_ok(self.headers, self.token):
            actions.audit("unknown", peer, action, None, "refused: bad admin token")
            return self.json(401, {"error": "admin token required"})
        if self.headers.get_content_type() != "application/json":
            return self.json(415, {"error": "send Content-Type: application/json"})
        try:
            size = int(self.headers.get("Content-Length", ""))
            if not 0 < size <= REQUEST_MAX:
                raise ValueError
            body = json.loads(self.rfile.read(size))
            if not isinstance(body, dict):
                raise ValueError
        except (ValueError, RecursionError):
            return self.json(400, {"error": f"send a JSON object of at most {REQUEST_MAX} bytes"})
        target = actions.request_target(self.path, body)
        try:
            target, result, *extra = actions.ROUTES[self.path](body, peer)
        except ERRORS as e:
            actions.audit("admin", peer, action, target, f"refused: {e}")
            return self.json(400, {"error": str(e)})
        except Exception as e:  # noqa: BLE001  any failure still lands in the audit log
            actions.audit("admin", peer, action, target, f"error: {type(e).__name__}: {e}")
            return self.json(500, {"error": f"{type(e).__name__}: {e}"})
        actions.audit("admin", peer, action, target, result)
        self.json(200, {"ok": True, "result": result, **(extra[0] if extra else {})})

    def do_OPTIONS(self):
        self.send_error(405)

    def head(self, code, ctype):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Content-Security-Policy", CSP)

    def reply(self, code, body, ctype):
        self.head(code, ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def json(self, code, obj):
        self.reply(code, json.dumps(obj).encode(), "application/json")

    def stream(self, keep, after):
        """Server-sent events, each with an id. after (Last-Event-ID, or ?last_event_id= for a client that can't
        set headers) replays what the client missed; when that is gone from the ring, one {"kind": "reset"} event
        tells it to refetch /api/state. keep (stream_filter) drops events the client did not ask for."""
        q, missed = events.subscribe(after)
        self.head(200, "text/event-stream")
        self.end_headers()
        try:
            if missed is None:
                reset = {"kind": "reset", "reason": "events since Last-Event-ID are gone: refetch /api/state"}
                self.wfile.write(f"data: {json.dumps(reset)}\n\n".encode())
            for item in missed or []:
                if keep(item[1]):
                    self.wfile.write(f"id: {item[0]}\ndata: {item[2]}\n\n".encode())
            self.wfile.flush()
            while events.subscribed(q):
                try:
                    event_id, event, data = q.get(timeout=15)
                except queue.Empty:
                    chunk = b": ping\n\n"
                else:
                    if not keep(event):
                        continue
                    chunk = f"id: {event_id}\ndata: {data}\n\n".encode()
                self.wfile.write(chunk)
                self.wfile.flush()
        except OSError:
            pass
        finally:
            events.unsubscribe(q)

    def log_message(self, *_):
        pass


def main():
    p = argparse.ArgumentParser(
        description="The agent bus admin console on 127.0.0.1 (MONITOR_PORT, default 10000).",
        epilog="Auto-links: rules read at start from $XDG_CONFIG_HOME/agent-bridge/console-links.json (or the file "
        "AGENT_BRIDGE_LINKS names), a JSON list of {name, pattern, url}; agent-bridge-admin status shows how many "
        "loaded, or why the file was refused.",
    )
    p.add_argument("--headless", action="store_true", help="serve the API and /metrics only, no web page")
    p.add_argument("-V", "--version", action="version", version=f"%(prog)s {agent_bridge.__version__}")
    a = p.parse_args()
    auth.use_admin_credentials()  # before any broker connection: under auth the console reads and writes as admin
    Handler.token, Handler.headless = auth.load_token(), a.headless
    links.load()
    server = ThreadingHTTPServer(("127.0.0.1", auth.PORT), Handler)
    admin.observe()
    for fn in (admin.hold_admin, sessions.watch):
        threading.Thread(target=fn, daemon=True).start()
    print(f"admin console for broker {config.HOST}:{config.PORT}", flush=True)
    if a.headless:
        print(
            f"headless: API on http://127.0.0.1:{auth.PORT}/api, token in {auth.TOKEN_FILE}; use agent-bridge-admin",
            flush=True,
        )
    else:
        # localhost, not 127.0.0.1: a security key (WebAuthn) works only on a domain, and the page is served on both.
        print(f"login: http://localhost:{auth.PORT}/#token={Handler.token}", flush=True)
    server.serve_forever()
