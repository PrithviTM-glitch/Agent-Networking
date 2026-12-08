"""The admin console end to end: a console on a free port with a fake HOME (token, transcripts, session registry)
and fake claude / gnome-terminal binaries, against a broker with ledgerd. Covers the token, Origin and Host checks,
messaging as admin, the event stream, friendly names, death detection, signals, restarts, ledger actions, the audit
log and the broadcast hook. The tests are one scenario in file order."""

import contextlib
import fcntl
import http.client
import http.server
import json
import os
import re
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
import uuid

import paho.mqtt.client as mqtt
import pytest
from conftest import BIN, free_port
from waits import holds_for, wait_until

from agent_bridge import _native, config

HOOK = str(BIN / "agent-bridge-broadcast-hook")
CONSOLE = str(BIN / "agent-bridge-console")
S1, S2, S3, S4, S5, S6, S7, S8, S9 = (str(uuid.uuid4()) for _ in range(9))
RUN_ID = uuid.uuid4().hex[:8]
TMP = HOME = FAKE_BIN = DATA = LOG = PROJ = REG = WEB = ORIGIN = HOST = None
procs = []
loose = []  # pids of double-forked test processes, which are nobody's child
state = {"token": None, "mon": None, "c": None}


def raw_subscribe(c, *topics):
    """Subscribe a raw client and return once the broker acknowledged every subscription (its SUBACKs), so a message
    published right after is never missed."""
    acked = set()
    c.on_subscribe = lambda _c, _u, mid, *_: acked.add(mid)
    mids = {c.subscribe(t, qos=1)[1] for t in topics}
    wait_until(lambda: mids <= acked, 10, f"the broker's SUBACK for {', '.join(topics)}")


def raw_client():
    """A raw MQTT 5 client, to publish as anyone and watch topics as they are; no bus API does either."""
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, protocol=mqtt.MQTTv5)
    up = threading.Event()
    c.on_connect = lambda *_: up.set()
    c.connect(config.HOST, config.PORT)
    c.loop_start()
    assert up.wait(5), "the broker did not accept the connection"
    return c


def wait_for(pred, timeout=10):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if v := pred():
            return v
        time.sleep(0.05)
    return None


def req(method, path, body=None, token=..., origin=..., host=..., ctype="application/json", raw=None):
    origin = ORIGIN if origin is ... else origin
    host = HOST if host is ... else host
    c = http.client.HTTPConnection("127.0.0.1", WEB, timeout=30)
    h = {"Host": host}
    if token is not None:
        h["X-Admin-Token"] = state["token"] if token is ... else token
    if origin:
        h["Origin"] = origin
    data = raw if raw is not None else body if body is None else json.dumps(body).encode()
    if data is not None:
        h["Content-Type"] = ctype
    c.request(method, path, body=data, headers=h)
    r = c.getresponse()
    out = r.read()
    try:
        return r.status, json.loads(out)
    except ValueError:
        return r.status, out


def post(path, body, **kw):
    return req("POST", path, body, **kw)


def ok(path, body):
    code, j = post(path, body)
    assert code == 200 and j["ok"], (path, body, code, j)
    return j


def refused(path, body, want):
    code, j = post(path, body)
    assert code == 400 and want in j["error"], (path, body, code, j)
    return j


class Events:
    """The console's SSE stream, collected on a thread."""

    def __init__(self, query="", headers=None):
        self.items, self.ids = [], []
        self.c = http.client.HTTPConnection("127.0.0.1", WEB, timeout=60)
        h = {"Host": HOST, "X-Admin-Token": state["token"], **(headers or {})}
        self.c.request("GET", "/api/stream" + (f"?{query}" if query else ""), headers=h)
        self.r = self.c.getresponse()
        assert self.r.status == 200
        threading.Thread(target=self.run, daemon=True).start()

    def run(self):
        event_id = None
        try:
            for line in self.r:
                if line.startswith(b"id: "):
                    event_id = line[4:].strip().decode()
                elif line.startswith(b"data: "):
                    self.ids.append(event_id)
                    self.items.append(json.loads(line[6:]))
                    event_id = None
        except (OSError, ValueError):
            pass

    def close(self):
        self.c.close()

    def find(self, pred, timeout=10):
        return wait_for(lambda: next((e for e in self.items if pred(e)), None), timeout)


def presence(addr, **extra):
    rec = {
        "name": addr.rsplit("-", 1)[0],
        "caps": [],
        "topics": extra.pop("topics", []),
        "keep": False,
        "seen": time.time(),
        **extra,
    }
    state["c"].publish(f"agents/{addr}", json.dumps(rec), qos=1, retain=True).wait_for_publish(5)


def agent(addr):
    return next((a for a in req("GET", "/api/state")[1]["agents"] if a["addr"] == addr), None)


def start_fake(path):
    """A fake claude: a copy of /bin/sh named claude, waiting on a sleep child. Not a copied sleep: coreutils that
    dispatch on argv[0] (uutils, as on Ubuntu 26.04) exit at once when the binary is called claude."""
    # Default SIGINT for the fake whatever this run inherited: a shell background job starts with SIGINT ignored, and a
    # non-interactive sh keeps a signal ignored on entry, so the console's "interrupt" would do nothing.
    p = subprocess.Popen(
        [path, "-c", "sleep 600 & wait"], preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL)
    )
    procs.append(p)
    loose.extend(wait_for(lambda: children(p.pid)) or ())
    with open(f"/proc/{p.pid}/stat") as f:
        s = f.read()
    return p, int(s[s.rfind(")") + 2 :].split()[19])


def write_transcript(sid, lines):
    d = os.path.join(HOME, ".claude", "projects", "-tmp-proj")
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, f"{sid}.jsonl"), "a") as f:
        for line in lines:
            f.write(json.dumps(line, separators=(",", ":")) + "\n")


def turn(sid, kind, content, **extra):
    return {
        "type": kind,
        "sessionId": sid,
        "cwd": PROJ,
        "gitBranch": "feature/login-fix",
        "entrypoint": "cli",
        "timestamp": "2026-10-27T10:00:00.000Z",
        "message": {"role": kind, "content": content},
        **extra,
    }


ASSISTANT = json.dumps(
    {
        "type": "assistant",
        "message": {"content": [{"type": "text", "text": "hello from resume"}, {"type": "tool_use", "name": "Bash"}]},
    },
    separators=(",", ":"),
)


USAGE = {
    "claude_code_cost_usage_USD_total": [({}, 12.5)],
    "claude_code_token_usage_tokens_total": [({"type": "input"}, 1200), ({"type": "output"}, 3400)],
    "claude_code_active_time_seconds_total": [({"type": "user"}, 600), ({"type": "cli"}, 1800)],
    "claude_code_lines_of_code_count_total": [({"type": "added"}, 120), ({"type": "removed"}, 7)],
    "claude_code_commit_count_total": [({}, 2)],
    "claude_code_pull_request_count_total": [({}, 1)],
}
fake = {"queries": []}


class FakePrometheus(http.server.BaseHTTPRequestHandler):
    """Answers /api/v1/query with USAGE for session S1, whatever the aggregation."""

    def do_GET(self):
        q = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)["query"][0]
        fake["queries"].append(q)
        metric = next((m for m in USAGE if m in q), None)
        rows = [{"metric": {"session_id": S1, **labels}, "value": [time.time(), str(v)]} for labels, v in USAGE[metric]]
        body = json.dumps({"status": "success", "data": {"resultType": "vector", "result": rows}}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass


def fake_server(handler):
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def fixtures():
    os.makedirs(FAKE_BIN)
    os.makedirs(PROJ)
    shutil.copy("/bin/sh", os.path.join(TMP, "claude"))
    desk = os.path.join(HOME, ".config", "Claude", "claude-code", "2.1.0", "abc")
    os.makedirs(desk)
    shutil.copy("/bin/sh", os.path.join(desk, "claude"))
    scripts = {
        "claude": f"""#!/bin/sh
printf '%s\\n' "$PWD" "$@" > {TMP}/claude-args
cat > {TMP}/claude-stdin
echo '{{"type":"system","subtype":"init"}}'
echo '{ASSISTANT}'
echo 'not json <b>'
echo '{{"type":"result","result":"done"}}'
""",
        "gnome-terminal": f"#!/bin/sh\nprintf '%s\\n' \"$@\" > {TMP}/terminal-args\n",
    }
    for name, text in scripts.items():
        with open(os.path.join(FAKE_BIN, name), "w") as f:
            f.write(text)
        os.chmod(os.path.join(FAKE_BIN, name), 0o755)
    write_transcript(
        S1,
        [
            {"type": "custom-title", "customTitle": "Fix login", "sessionId": S1},
            turn(
                S1,
                "user",
                "<system-reminder>ignore me</system-reminder>Please fix the login redirect loop on staging today",
            ),
            turn(S1, "user", "meta", isMeta=True),
            turn(
                S1,
                "assistant",
                [{"type": "text", "text": "Looking at it."}, {"type": "tool_use", "name": "Read", "input": {}}],
            ),
            turn(S1, "assistant", [{"type": "text", "text": "subagent"}], isSidechain=True),
        ],
    )
    write_transcript(S2, [turn(S2, "user", [{"type": "text", "text": "Add a dark theme to the settings page please"}])])
    desk_turn = turn(S3, "user", "desktop task")
    desk_turn.update(entrypoint="claude-desktop", gitBranch="HEAD")
    write_transcript(S3, [desk_turn])


@pytest.fixture(scope="module", autouse=True)
def console(ledgerd, historyd, state_dir):
    global TMP, HOME, FAKE_BIN, DATA, LOG, PROJ, REG, WEB, ORIGIN, HOST
    TMP = tempfile.mkdtemp()
    HOME, FAKE_BIN = (os.path.join(TMP, d) for d in ("home", "bin"))
    DATA, LOG = state_dir, config.LOG
    PROJ, REG = os.path.join(TMP, "proj"), os.path.join(HOME, ".claude", "sessions")
    WEB = free_port()
    ORIGIN, HOST = f"http://127.0.0.1:{WEB}", f"127.0.0.1:{WEB}"
    fixtures()
    state["c"] = raw_client()
    env = {k: v for k, v in os.environ.items() if k not in ("XDG_CONFIG_HOME", "CLAUDE_CONFIG_DIR")}
    prom = fake_server(FakePrometheus)
    with open(os.path.join(TMP, "links.json"), "w") as f:
        json.dump(LINK_RULES, f)
    env.update(
        AGENT_BRIDGE_LINKS=os.path.join(TMP, "links.json"),
        HOME=HOME,
        PATH=f"{FAKE_BIN}:{os.environ['PATH']}",
        MONITOR_PORT=str(WEB),
        AGENT_BRIDGE_PROMETHEUS_URL=f"http://127.0.0.1:{prom.server_port}",
        AGENT_BRIDGE_GRAFANA_URL="http://grafana.test:3000",
    )
    with open(os.path.join(TMP, "monitor.err"), "w") as err:
        state["mon"] = mon = subprocess.Popen([CONSOLE], env=env, stdout=subprocess.PIPE, stderr=err, text=True)
    mon.stdout.readline()
    login = mon.stdout.readline().strip()
    assert login.startswith(f"login: http://localhost:{WEB}/#token="), login  # a security key needs a domain
    state["token"] = login.split("#token=")[1]
    assert wait_for(lambda: (a := agent("admin")) and a), "admin never joined the bus"
    yield
    for p in procs:
        kill_tree(p.pid)
        p.kill()
    for pid in loose:
        with contextlib.suppress(OSError):
            os.kill(pid, signal.SIGKILL)
    state["mon"].kill()
    state["mon"].wait()
    prom.shutdown()
    state["c"].disconnect()
    state["c"].loop_stop()
    shutil.rmtree(TMP, ignore_errors=True)


def test_security():
    path = os.path.join(HOME, ".config", "agent-bridge", "admin-token")
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o600 and open(path).read().strip() == state["token"]
    assert stat.S_IMODE(os.stat(os.path.dirname(path)).st_mode) == 0o700
    code, page = req("GET", "/", token=None, origin=None)
    assert code == 200 and b"app.js" in page and state["token"].encode() not in page
    for path in ("/api/state", "/api/ledger", "/api/stream", "/api/agent?addr=admin"):
        assert req("GET", path, token=None)[0] == 401, path
        assert req("GET", path, token="x" * 43)[0] == 401, path
    for host in (f"evil.example:{WEB}", "127.0.0.1", f"localhost.evil:{WEB}", ""):
        assert req("GET", "/", host=host)[0] == 403, host
        assert post("/api/broadcast", {"text": "x"}, host=host)[0] == 403, host
    for origin in (None, "http://evil.example", f"http://127.0.0.1:{WEB}.evil", "null", f"https://127.0.0.1:{WEB}"):
        code, j = post("/api/broadcast", {"text": "nope"}, origin=origin)
        assert code == 403 and "cross-origin" in j["error"], (origin, code, j)
    assert post("/api/broadcast", {"text": "nope"}, token=None)[0] == 401
    assert post("/api/broadcast", {"text": "nope"}, token="wrong")[0] == 401
    assert req("OPTIONS", "/api/broadcast")[0] == 405
    assert post("/api/broadcast", None, raw=b"text=x", ctype="application/x-www-form-urlencoded")[0] == 415
    assert post("/api/broadcast", None, raw=b"[1]")[0] == 400
    assert post("/api/broadcast", None, raw=b"{bad")[0] == 400
    assert post("/api/nope", {"x": 1})[0] == 404
    code, _ = req("GET", "/", token=None, origin=None)
    c = http.client.HTTPConnection("127.0.0.1", WEB)
    c.request("GET", "/", headers={"Host": HOST})
    r = c.getresponse()
    assert "script-src 'self'" in r.getheader("Content-Security-Policy") and r.getheader("X-Frame-Options") == "DENY"
    log = [json.loads(x) for x in open(os.path.join(DATA, "admin-audit.jsonl"))]
    assert any(e["result"] == "refused: bad Origin" for e in log) and any(
        e["result"] == "refused: bad admin token" for e in log
    )
    assert not any("nope" in json.dumps(e) and e["result"] == "sent" for e in log)
    print("security ok")


def test_messaging():
    seen = []
    w = raw_client()
    w.on_message = lambda _c, _u, m: seen.append((m.topic, json.loads(m.payload)))
    for t in ("room/#", "inbox/#", "broadcast", "t/#"):
        w.subscribe(t, qos=1)
    presence("bob-1")
    assert wait_for(lambda: agent("bob-1"))
    ev = Events()
    ok("/api/send", {"kind": "room", "target": "ops", "text": "hello room"})
    ok("/api/send", {"kind": "dm", "target": "bob-1", "text": "hello bob\n<script>x</script>"})
    ok("/api/send", {"kind": "topic", "target": "t/x", "text": "hello topic"})
    ok("/api/broadcast", {"text": "everyone stop pushing to main"})
    got = wait_for(lambda: len(seen) >= 4 and seen)
    assert {(t, m["from"], m["body"]) for t, m in got} == {
        ("room/ops", "admin", "hello room"),
        ("inbox/bob-1", "admin", "hello bob\n<script>x</script>"),
        ("t/x", "admin", "hello topic"),
        ("broadcast", "admin", "everyone stop pushing to main"),
    }, got
    refused("/api/send", {"kind": "dm", "target": "nobody-1", "text": "x"}, "unknown recipient")
    # C1: an @word that names no member is sent as plain text, and the result says so.
    j = ok("/api/send", {"kind": "room", "target": "ops", "text": "ask @nobody-x or someone@example.com"})
    assert j["result"] == "sent; @nobody-x matches no member of #ops, so it mentions nobody", j
    # Q13: the reason for a wrong content type, not the generic one.
    code, j = req("POST", "/api/send", {"kind": "room", "target": "ops", "text": "x"}, ctype="text/plain")
    assert code == 415 and "Content-Type: application/json" in j["error"], (code, j)
    refused("/api/send", {"kind": "room", "target": "bad room", "text": "x"}, "bad room")
    refused("/api/send", {"kind": "topic", "target": "agents/x", "text": "x"}, "reserved")
    refused("/api/send", {"kind": "topic", "target": "broadcast", "text": "x"}, "reserved")
    refused("/api/send", {"kind": "room", "target": "ops", "text": "bell\x07"}, "control character")
    refused("/api/send", {"kind": "room", "target": "ops", "text": 5}, "must be a string")
    refused("/api/send", {"kind": "room", "target": "ops", "text": "\ud800"}, "text is not valid UTF-8")
    refused("/api/broadcast", {"text": "a\udfffb"}, "text is not valid UTF-8")
    refused("/api/send", {"kind": "shell", "target": "ops", "text": "x"}, "kind must be")
    refused("/api/send", {"kind": "room", "target": "ops", "text": "x" * 70000}, "limit")
    refused("/api/signal", {"addr": ["x"], "signal": "kill"}, "bad address")
    other = raw_client()
    # Service RPC traffic, like historyd's healthcheck, is never a message in the feed or the backlog.
    for topic, payload in (
        ("history/req", {"op": "ping"}),
        (f"history/resp/{RUN_ID}", {"ok": True}),
        (f"ledger/req/{RUN_ID}", {"op": "init", "as": RUN_ID}),
    ):
        other.publish(topic, json.dumps(payload), qos=1).wait_for_publish(5)
    other.publish(
        "room/ops", json.dumps({"from": "bob-1", "body": "from bob", "ts": time.time()}), qos=1
    ).wait_for_publish(5)
    assert ev.find(lambda e: e["kind"] == "msg" and e["msg"]["body"] == "from bob")
    services = [e for e in ev.items if e["kind"] == "msg" and e["msg"]["topic"].split("/")[0] in ("history", "ledger")]
    assert not services, services
    assert ev.find(lambda e: e["kind"] == "msg" and e["msg"]["topic"] == "broadcast")
    want = {("broadcast", "everyone stop pushing to main"), ("room/ops", "hello room")}
    # The backlog comes from historyd, which records what it sees on the bus a moment later.
    assert wait_for(lambda: want <= {(m["topic"], m["body"]) for m in req("GET", "/api/state")[1]["messages"]})
    bodies = {(m["topic"], m["body"]) for m in req("GET", "/api/state")[1]["messages"]}
    assert not [t for t, _ in bodies if t.split("/")[0] in ("history", "ledger")], bodies
    for c in (w, other):
        c.disconnect()
    print("messaging ok")


def hook(session=S1, event="UserPromptSubmit"):
    r = subprocess.run(
        [HOOK],
        capture_output=True,
        text=True,
        input=json.dumps({"session_id": session, "hook_event_name": event, "prompt": "hi"}),
        timeout=10,
    )
    assert r.returncode == 0 and not r.stderr, r
    if not r.stdout:
        return None
    out = json.loads(r.stdout)["hookSpecificOutput"]
    assert out["hookEventName"] == event and "agent-bridge admin console" in out["additionalContext"]
    return out["additionalContext"]


def test_hooks():
    # A raw client can publish on broadcast as anyone: historyd keeps it, but only admin's reach the hook.
    forged = json.dumps({"from": "bob-1", "body": "forged by bob", "ts": time.time()})
    state["c"].publish("broadcast", forged, qos=1).wait_for_publish(5)
    state["c"].publish("broadcast", "{not json", qos=1).wait_for_publish(5)
    recent = lambda: _native.history_call("recent", as_="admin", last=100)["messages"]  # noqa: E731
    assert wait_for(lambda: any(m["body"] == "forged by bob" for m in recent())), "historyd kept it"
    first = hook()
    assert "everyone stop pushing to main" in first and "forged" not in first, first
    assert hook() is None
    ok("/api/broadcast", {"text": "second notice"})
    second = hook()
    assert "second notice" in second and "everyone stop" not in second, second
    assert hook() is None
    other = hook(session=S2, event="SessionStart")
    assert "everyone stop pushing to main" in other and "second notice" in other
    assert hook(session="not-a-uuid") is None
    assert hook(session=S3, event="Stop") is None
    t0 = time.monotonic()
    hook(session=str(uuid.uuid4()))
    # ceiling: a hook that blocked on the broker would hang until Claude Code's own hook timeout, never return in 10 s
    assert time.monotonic() - t0 < 10
    t0 = time.monotonic()
    down = subprocess.run(
        [HOOK],
        input=json.dumps({"session_id": str(uuid.uuid4()), "hook_event_name": "SessionStart"}),
        capture_output=True,
        text=True,
        env={**os.environ, "AGENT_BRIDGE_PORT": str(free_port())},
    )
    assert down.returncode == 0 and not down.stdout and not down.stderr, down
    # ceiling: a hook that waited for an absent broker would hang until Claude Code's own hook timeout
    assert time.monotonic() - t0 < 10, "with no broker the hook shows nothing and returns at once"
    bad = subprocess.run([HOOK], input="garbage", capture_output=True, text=True)
    assert bad.returncode == 0 and not bad.stdout and not bad.stderr
    print("hook ok")


def test_agents():
    cli, cli_start = start_fake(os.path.join(TMP, "claude"))
    desk, desk_start = start_fake(os.path.join(HOME, ".config", "Claude", "claude-code", "2.1.0", "abc", "claude"))
    other, other_start = start_fake(os.path.join(TMP, "claude"))
    plain = subprocess.Popen(["sleep", "600"])
    procs.append(plain)
    with open(f"/proc/{plain.pid}/stat") as f:
        s = f.read()
    plain_start = int(s[s.rfind(")") + 2 :].split()[19])
    ev = Events()
    presence("cli-1", session=S1, pid=cli.pid, pid_start=cli_start, topics=["room/ops", "t/#"])
    presence("desk-1", session=S3, pid=desk.pid, pid_start=desk_start)
    presence("other-1", session=S2, pid=other.pid, pid_start=other_start)
    presence("reuse-1", session=S2, pid=other.pid, pid_start=other_start + 1)
    presence("plain-1", pid=plain.pid, pid_start=plain_start)
    a = wait_for(lambda: (x := agent("cli-1")) and x["friendly"] != "cli-1" and x)
    assert a["friendly"] == "login-fix · Fix login" and a["alive"] is True and a["kind"] == "cli", a
    assert a["cwd"] == PROJ and a["session"] == S1 and a["rooms"] == ["ops"] and a["topics"] == ["t/#"], a
    assert a["prompt"] == "Please fix the login redirect loop on staging today", a
    assert wait_for(lambda: agent("other-1")["friendly"] == "login-fix · Add a dark theme to the")
    d = wait_for(lambda: (x := agent("desk-1")) and x["kind"] == "desktop" and x)
    assert d["alive"] is True and d["friendly"] == "desktop task", d
    # plain-1 names no session: since 0.2.1 its pid is not taken as its process (C10, Q6), so liveness is unknown.
    assert agent("reuse-1")["alive"] is False and agent("plain-1")["alive"] is None
    assert agent("bob-1")["alive"] is None and agent("bob-1")["friendly"] == "bob-1"
    adm = agent("admin")
    assert adm["pid"] is None and adm["alive"] is None, adm
    write_transcript(
        S1,
        [
            {"type": "custom-title", "customTitle": "Renamed task", "sessionId": S1},
            turn(S1, "assistant", [{"type": "tool_use", "name": "Edit", "input": {}}]),
        ],
    )
    assert ev.find(
        lambda e: e["kind"] == "agents" and any(x["friendly"] == "login-fix · Renamed task" for x in e["agents"])
    )
    code, p = req("GET", "/api/agent?addr=cli-1")
    assert code == 200, p
    acts = [(x["role"], x["text"]) for x in p["activity"]]
    assert acts == [
        ("user", "Please fix the login redirect loop on staging today"),
        ("assistant", "Looking at it."),
        ("tool", "Read"),
        ("tool", "Edit"),
    ], acts
    assert [m["body"] for m in req("GET", "/api/agent?addr=bob-1")[1]["dms"]] == ["hello bob\n<script>x</script>"]
    assert req("GET", "/api/agent?addr=nobody-1")[0] == 400 and req("GET", "/api/agent?addr=%3Cx%3E")[0] == 400

    refused("/api/signal", {"addr": "reuse-1", "signal": "kill"}, "is dead")
    refused("/api/signal", {"addr": "plain-1", "signal": "kill"}, "not a claude session")
    refused("/api/signal", {"addr": "bob-1", "signal": "kill"}, "not a claude session")
    refused("/api/signal", {"addr": "cli-1", "signal": "hup"}, "signal must be")
    holds_for(lambda: other.poll() is None and plain.poll() is None, 0.2, "no process signalled by a refused request")
    refused("/api/restart/terminal", {"addr": "cli-1"}, "is alive")
    refused("/api/restart/resume", {"addr": "cli-1", "text": "hi"}, "is alive")

    ok("/api/signal", {"addr": "cli-1", "signal": "terminate"})
    assert cli.wait(5) == -signal.SIGTERM
    assert ev.find(
        lambda e: e["kind"] == "agents" and any(x["addr"] == "cli-1" and x["alive"] is False for x in e["agents"]), 10
    )
    assert agent("cli-1") and agent("cli-1")["alive"] is False, "dead agents stay listed"
    refused("/api/signal", {"addr": "cli-1", "signal": "kill"}, "is dead")
    ok("/api/signal", {"addr": "desk-1", "signal": "kill"})
    assert desk.wait(5) == -signal.SIGKILL
    ok("/api/signal", {"addr": "other-1", "signal": "interrupt"})
    assert other.wait(5) == -signal.SIGINT
    assert wait_for(lambda: agent("desk-1")["alive"] is False)
    refused("/api/restart/terminal", {"addr": "desk-1"}, "reopen it in the Claude Desktop app")
    refused("/api/restart/resume", {"addr": "desk-1", "text": "hi"}, "reopen it in the Claude Desktop app")
    refused("/api/restart/terminal", {"addr": "plain-1"}, "not a claude session")
    refused("/api/restart/terminal", {"addr": "bob-1"}, "not a claude session")

    ok("/api/restart/terminal", {"addr": "cli-1"})
    args = wait_for(lambda: os.path.exists(f"{TMP}/terminal-args") and open(f"{TMP}/terminal-args").read().splitlines())
    assert args == [f"--working-directory={PROJ}", "--", os.path.join(FAKE_BIN, "claude"), "--resume", S1], args
    refused("/api/restart/resume", {"addr": "cli-1", "text": "  "}, "empty")
    j = ok("/api/restart/resume", {"addr": "cli-1", "text": "--dangerously-skip-permissions continue please"})
    jid = j["result"].rsplit(" ", 1)[1]
    assert ev.find(lambda e: e["kind"] == "job" and e["id"] == jid and e.get("state") == "exit 0")
    lines = [e["line"] for e in ev.items if e["kind"] == "job" and e["id"] == jid and "line" in e]
    assert lines == ["[session started]", "hello from resume", "[tool] Bash", "not json <b>", "[result] done"], lines
    argv = open(f"{TMP}/claude-args").read().splitlines()
    assert argv == [PROJ, "-p", "--resume", S1, "--output-format", "stream-json", "--verbose"], argv
    assert open(f"{TMP}/claude-stdin").read() == "--dangerously-skip-permissions continue please"
    assert [j for j in req("GET", "/api/state")[1]["jobs"] if j["id"] == jid][0]["state"] == "exit 0"
    plain.kill()
    print("agents ok")


def test_agent_rooms_and_dm_peers():
    """/api/agent lists the agent's rooms with each room's newest post (an excerpt), and the agents it exchanged DMs
    with, newest first, for a terminal client (CommandCenterTUI)."""
    carol = _native.Bus.register("carol", [], False)
    dave = _native.Bus.register("dave", [], False)
    try:
        for room in ("rone", "rtwo"):
            carol.join(room)
        dave.join("rone")
        dave.say("rone", "first in one")
        carol.say("rone", "x" * 300)
        carol.say("rtwo", "only in two")
        carol.dm(dave.addr, "hi dave")
        dave.dm(carol.addr, "hi carol")

        def detail():
            p = req("GET", f"/api/agent?addr={carol.addr}")[1]
            ok = p.get("dm_peers") and all(r["last_post"] for r in p.get("rooms", []))
            return ok and len(p["rooms"]) == 2 and p["dm_peers"][0]["direction"] == "in" and p

        p = wait_for(detail)
        assert p, req("GET", f"/api/agent?addr={carol.addr}")[1]
        rooms = {r["room"]: r["last_post"] for r in p["rooms"]}
        assert rooms["rone"]["from"] == carol.addr and len(rooms["rone"]["excerpt"]) == 200, rooms
        assert rooms["rone"]["excerpt"].endswith("…") and rooms["rone"]["id"], rooms
        assert rooms["rtwo"]["excerpt"] == "only in two", rooms
        assert [(x["addr"], x["direction"]) for x in p["dm_peers"]] == [(dave.addr, "in")], p["dm_peers"]
        assert p["dm_peers"][0]["last_ts"] > 0
    finally:
        for b in (carol, dave):
            b.leave()


def test_stream_filters_and_resume():
    """/api/stream for terminal clients: every event has an id, ?kinds= and ?room= filter, and a reconnect with
    Last-Event-ID replays exactly what was missed; an id that is gone (or another console run's) gets one reset."""
    rooms_only = Events("kinds=msg&room=sa")
    ok("/api/send", {"kind": "room", "target": "sa", "text": "to sa"})
    ok("/api/send", {"kind": "room", "target": "sb", "text": "to sb"})
    ok("/api/send", {"kind": "dm", "target": "bob-1", "text": "a dm"})
    ok("/api/send", {"kind": "room", "target": "sa", "text": "sa again"})
    # events go out in order, so once "sa again" is in, "to sb" and the dm were dropped, not still on their way
    assert rooms_only.find(lambda e: e["kind"] == "msg" and e["msg"]["body"] == "sa again")
    assert [e["msg"]["body"] for e in rooms_only.items] == ["to sa", "sa again"], rooms_only.items
    first = Events("kinds=msg")
    ok("/api/send", {"kind": "room", "target": "sa", "text": "mark"})
    mark = first.find(lambda e: e["kind"] == "msg" and e["msg"]["body"] == "mark")
    assert mark, first.items
    mark_id = first.ids[first.items.index(mark)]
    assert mark_id and all(first.ids), first.ids
    first.close()
    for n in range(3):
        ok("/api/send", {"kind": "room", "target": "sa", "text": f"missed {n}"})
    ok("/api/send", {"kind": "room", "target": "sb", "text": "missed elsewhere"})
    again = Events("kinds=msg&room=sa", {"Last-Event-ID": mark_id})
    got = wait_for(lambda: len(again.items) >= 3 and again.items)
    assert [e["msg"]["body"] for e in got[:3]] == ["missed 0", "missed 1", "missed 2"], got
    ok("/api/send", {"kind": "room", "target": "sa", "text": "live again"})
    assert again.find(lambda e: e["kind"] == "msg" and e["msg"]["body"] == "live again")
    bodies = [e["msg"]["body"] for e in again.items]
    assert len(bodies) == len(set(bodies)) and "mark" not in bodies and "missed elsewhere" not in bodies, bodies
    ids = [int(i.split("-")[1]) for i in again.ids]
    assert ids == sorted(ids), "ids only grow"
    for stale in ("deadbeef-1", "garbage", mark_id.split("-")[0] + "-999999999"):
        gone = Events("kinds=msg", {"Last-Event-ID": stale})
        assert gone.find(lambda e: True)["kind"] == "reset", (stale, gone.items)
        gone.close()
    for c in (rooms_only, again):
        c.close()
    assert req("GET", "/api/stream?kinds=msg,bogus")[0] == 400
    assert req("GET", "/api/stream?room=%3Cx%3E")[0] == 400


def test_ledgers():
    for who in ("own-1", "hold-1"):
        _native.ledger_call("init", who)
        presence(who)
    _native.ledger_call("add", "own-1", name="db", visibility="public", max_level="write")
    rq = _native.ledger_call("request", "hold-1", resource="own-1/db", level="write")["request"]
    lease = _native.ledger_call("acquire", "hold-1", resource="own-1/db", level="write", ttl=60)["lease"]
    d = req("GET", "/api/ledger")[1]
    assert any(x["lease_id"] == lease["lease_id"] and x["token"] == lease["token"] for x in d["leases"]), d
    assert wait_for(lambda: agent("own-1"))
    p = req("GET", "/api/agent?addr=own-1")[1]["ledger"]
    assert [r["id"] for r in p["resources"]] == ["own-1/db"] and p["leases"][0]["lease_id"] == lease["lease_id"], p
    assert p["given"][0]["id"] == rq["id"]
    h = req("GET", "/api/agent?addr=hold-1")[1]["ledger"]
    assert h["held"][0]["id"] == rq["id"] and h["leases"][0]["holder"] == "hold-1", h
    ok("/api/ledger/release", {"lease_id": lease["lease_id"]})
    assert not req("GET", "/api/ledger")[1]["leases"]
    refused("/api/ledger/release", {"lease_id": lease["lease_id"]}, "no such lease")
    refused("/api/ledger/release", {"lease_id": "x; drop"}, "16 hex")
    refused("/api/ledger/revoke", {"request_id": 7}, "16 hex")
    lease = _native.ledger_call("acquire", "hold-1", resource="own-1/db", level="write", ttl=60)["lease"]
    ok("/api/ledger/revoke", {"request_id": rq["id"]})
    d = req("GET", "/api/ledger")[1]
    assert [r["status"] for r in d["requests"] if r["id"] == rq["id"]] == ["denied"] and not d["leases"], d
    refused("/api/ledger/revoke", {"request_id": "0" * 16}, "no such request")
    print("ledger ok")


def registry_file(file_pid, **fields):
    os.makedirs(REG, exist_ok=True)
    rec = {
        "cwd": PROJ,
        "startedAt": time.time() * 1000,
        "updatedAt": time.time() * 1000,
        "version": "2.1.299",
        "kind": "interactive",
        "entrypoint": "cli",
        "status": "idle",
        "nameSource": "user",
        "future": {"x": [1]},
        **fields,
    }
    with open(os.path.join(REG, f"{file_pid}.json"), "w") as f:
        json.dump(rec, f)


def session(sid):
    return next((a for a in req("GET", "/api/state")[1]["agents"] if a["session"] == sid), None)


def test_registry():
    p2, p3 = os.path.join(TMP, "proj2"), os.path.join(TMP, "proj3", "sub")
    os.makedirs(os.path.join(p2, ".git"))
    with open(os.path.join(p2, ".git", "HEAD"), "w") as f:
        f.write("ref: refs/heads/feature/registry-branch\n")
    os.makedirs(p3)
    os.makedirs(os.path.join(TMP, "gitdirs", "wt"))
    with open(os.path.join(TMP, "proj3", ".git"), "w") as f:
        f.write(f"gitdir: {TMP}/gitdirs/wt\n")
    with open(os.path.join(TMP, "gitdirs", "wt", "HEAD"), "w") as f:
        f.write("ref: refs/heads/wt-branch\n")
    live, live_start = start_fake(os.path.join(TMP, "claude"))
    joined, joined_start = start_fake(os.path.join(TMP, "claude"))
    other, other_start = start_fake(os.path.join(TMP, "claude"))
    gone, _ = start_fake(os.path.join(TMP, "claude"))
    gone.kill()
    gone.wait()
    write_transcript(S5, [turn(S5, "user", "Rotate the staging certificates before Friday please")])
    registry_file(
        live.pid,
        sessionId=S4,
        pid=live.pid,
        procStart=str(live_start),
        cwd=p2,
        name="Registry task",
        status="busy",
        hostSessionId="local_x",
    )
    registry_file(
        gone.pid, sessionId=S5, pid=gone.pid, procStart="12345", cwd=p3, name="proj3-1a", nameSource="derived"
    )
    registry_file(other.pid, sessionId=S6, pid=other.pid, procStart=str(other_start + 1), name="Mismatch")
    registry_file(joined.pid, sessionId=S7.upper(), pid=joined.pid, procStart=joined_start, name="Joined task")
    registry_file(4194301, sessionId=S8, pid=4194301, procStart="5", entrypoint="claude-desktop", name="Desk dead")
    registry_file(
        4194302,
        sessionId=S9,
        pid=4194302,
        procStart="5",
        name="Ancient",
        updatedAt=(time.time() - 4 * 86400) * 1000,
        startedAt=(time.time() - 5 * 86400) * 1000,
    )
    for name, text in (
        ("4194303.json", "{not json"),
        ("4194304.json", "[1, 2]"),
        ("notes.json", json.dumps({"sessionId": S9})),
        ("4194305.json", json.dumps({"sessionId": "nope", "pid": 1})),
        (
            "4194306.json",
            json.dumps(
                {
                    "sessionId": str(uuid.uuid4()),
                    "pid": True,
                    "procStart": [1],
                    "cwd": 7,
                    "name": {"x": 1},
                    "startedAt": "soon",
                }
            ),
        ),
        (f"{live.pid}.0123abcd.key", json.dumps({"sessionId": str(uuid.uuid4()), "name": "KEY FILE"})),
    ):
        with open(os.path.join(REG, name), "w") as f:
            f.write(text)
    presence("joined-1", session=S7)
    ev = Events()
    a = wait_for(lambda: (x := session(S4)) and x["friendly"] == "registry-branch · Registry task" and x)
    assert (
        a and a["key"] == S4 and not a["on_bus"] and a["addr"] is None and a["alive"] is True and a["kind"] == "cli"
    ), a
    assert a["status"] == "busy" and a["desktop_id"] == "local_x" and a["cwd"] == p2 and a["mode"] == "interactive", a
    assert a["branch"] == "feature/registry-branch" and a["relay"] is False, a
    d = wait_for(
        lambda: (
            (x := session(S5)) and x["friendly"] == "wt-branch · Rotate the staging certificates before Friday" and x
        )
    )
    assert d and d["alive"] is False and d["kind"] == "cli", d
    assert session(S6)["alive"] is False and session(S6)["friendly"] == "Mismatch"
    j = [x for x in req("GET", "/api/state")[1]["agents"] if x["session"] == S7]
    assert len(j) == 1 and j[0]["addr"] == "joined-1" and j[0]["alive"] is True and j[0]["pid"] == joined.pid, j
    assert j[0]["friendly"] == "Joined task" and j[0]["in_registry"], j
    assert session(S8)["kind"] == "desktop" and session(S8)["alive"] is False
    assert session(S9) is None, "a dead session idle past the stale period is hidden"
    names = json.dumps(req("GET", "/api/state")[1]["agents"])
    assert "KEY FILE" not in names
    code, p = req("GET", f"/api/agent?session={S5}")
    assert code == 200 and p["activity"][0]["text"].startswith("Rotate") and p["dms"] == [] and p["ledger"] is None, p
    assert req("GET", "/api/agent?session=not-a-uuid")[0] == 400

    refused("/api/signal", {"session": S6, "signal": "kill"}, "is dead")
    refused("/api/signal", {"session": "x", "signal": "kill"}, "session must be")
    refused("/api/restart/terminal", {"session": S4}, "is alive")
    refused("/api/restart/terminal", {"session": S8}, "reopen it in the Claude Desktop app")
    holds_for(lambda: other.poll() is None, 0.2, "no process signalled by a refused request")
    ok("/api/restart/terminal", {"session": S5})
    args = wait_for(lambda: (x := open(f"{TMP}/terminal-args").read().splitlines())[-1:] == [S5] and x)
    assert args and args[0] == f"--working-directory={p3}", args
    ok("/api/signal", {"session": S4, "signal": "terminate"})
    assert live.wait(5) == -signal.SIGTERM
    assert ev.find(lambda e: e["kind"] == "agents" and any(x["key"] == S4 and x["alive"] is False for x in e["agents"]))

    os.makedirs(os.path.join(DATA, "relay"), exist_ok=True)
    with open(os.path.join(DATA, "relay", f"{S4}.lock"), "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        lock.write(str(os.getpid()))
        lock.flush()
        assert wait_for(lambda: session(S4)["relay"] is True)
        assert hook(session=S4) is None, "a session with a live relay gets broadcasts from the relay, not the hook"
        fcntl.flock(lock, fcntl.LOCK_UN)
    assert "second notice" in hook(session=S4)
    assert wait_for(lambda: session(S4)["relay"] is False)
    print("registry ok")


def dead(pid):
    """True once pid is gone or a zombie, for processes this test did not start itself."""
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[0] in ("Z", "X")
    except OSError:
        return True


def children(pid):
    """argv of each live child of pid, by child pid."""
    out = {}
    for name in os.listdir("/proc"):
        try:
            with open(f"/proc/{name}/stat") as f:
                if int(f.read().rsplit(")", 1)[1].split()[1]) != pid or dead(int(name)):
                    continue
            with open(f"/proc/{name}/cmdline", "rb") as f:
                out[int(name)] = [a.decode() for a in f.read().split(b"\0")[:-1]]
        except (OSError, ValueError, IndexError):
            pass
    return out


def fake_tool(name):
    """A fake console script: python sleeping 600 s under the given name, so argv reads like the real command."""
    path = os.path.join(TMP, "kbin", name)
    if not os.path.exists(path):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as f:
            f.write("#!/usr/bin/env python3\nimport time\ntime.sleep(600)\n")
        os.chmod(path, 0o755)
    return path


def fake_session(agents, extra=""):
    """A fake claude process (a copy of /bin/sh named claude) running `agent-bridge recv <a>` for each agent plus any
    extra commands: (process, start ticks, recv pid by agent, every child's argv by pid)."""
    shclaude = os.path.join(TMP, "kbin", "shell", "claude")
    if not os.path.exists(shclaude):
        os.makedirs(os.path.dirname(shclaude), exist_ok=True)
        shutil.copy("/bin/sh", shclaude)
    ab = fake_tool("agent-bridge")
    script = " ".join(f"{ab} recv {a} --wait 600 &" for a in agents)
    claude = subprocess.Popen([shclaude, "-c", f"{script} {extra} while :; do sleep 1; done"])
    procs.append(claude)
    with open(f"/proc/{claude.pid}/stat") as f:
        start = int(f.read().rsplit(")", 1)[1].split()[19])
    want = len(agents) + extra.count(ab)
    kids = wait_for(lambda: len(c := {p: a for p, a in children(claude.pid).items() if a[1:2] == [ab]}) >= want and c)
    loose.extend(kids)
    by = {argv[3]: pid for pid, argv in kids.items() if len(argv) > 3 and argv[2] == "recv"}
    return claude, start, by, kids


def kill_tree(pid):
    """SIGKILL everything below pid, so no fake child outlives the test."""
    for child in children(pid):
        kill_tree(child)
        with contextlib.suppress(OSError):
            os.kill(child, signal.SIGKILL)


def test_room_kill():
    sk, sk2 = str(uuid.uuid4()), str(uuid.uuid4())
    # One fake claude session whose bus commands run as several agents, plus two decoys that must survive.
    agents = ("sub-k", "mark-k", "twin-k", "sub-2", "other-x")
    claude, start, by, kids = fake_session(agents, f"{fake_tool('agent-bridge')} dm other-x sub-k hi &")
    dm_pid = next(pid for pid, argv in kids.items() if argv[2:3] == ["dm"])
    registry_file(claude.pid, sessionId=sk, pid=claude.pid, procStart=str(start), name="Kill target")
    origin = {"pid": claude.pid, "pid_start": start}
    # The live case: sess-k and twin-k carry the same session and pid; only sess-k is held by the session's relay.
    presence("sess-k", session=sk, topics=["room/red"], **origin)
    presence("twin-k", session=sk, topics=["room/red"], **origin)
    presence("sub-k", topics=["room/red"], **origin)
    presence("mark-k", kind="subagent", parent=sk, topics=["room/red"], **origin)
    presence("ghost-k", pid=4194300, pid_start=5, topics=["room/red"])
    presence("claim-k", session=sk2, pid=4194300, pid_start=5, topics=["room/red"])
    presence("sub-2", topics=["room/red2"], **origin)
    presence("bystander-1", topics=["room/elsewhere"], **origin)
    for a in ("sess-k", "twin-k", "sub-k", "mark-k", "ghost-k", "claim-k", "sub-2", "bystander-1"):
        assert wait_for(lambda a=a: agent(a)), a
    os.makedirs(os.path.dirname(lock_path := _native.relay_lock_path(sk)), exist_ok=True)
    lock = open(lock_path, "w")
    fcntl.flock(lock, fcntl.LOCK_EX)
    lock.write(f"{os.getpid()}\nsess-k\n")
    lock.flush()

    def preview(room, **q):
        code, j = req("GET", f"/api/room/kill?room={room}&" + "&".join(f"{k}={v}" for k, v in q.items()))
        assert code == 200, j
        return {t["addr"]: t for t in j["targets"]}

    others = "bystander-1, mark-k, sub-2, sub-k, twin-k"
    plain = preview("red")
    assert sorted(plain) == ["claim-k", "ghost-k", "mark-k", "sess-k", "sub-k", "twin-k"], plain
    assert plain["sess-k"]["class"] == "session" and plain["sess-k"]["reason"] == f"the primary agent of session {sk}"
    assert plain["sess-k"]["action"] == (
        f"skip: would end the WHOLE session {sk}; this also ends {others} (tick kill whole sessions)"
    )
    assert plain["twin-k"]["reason"] == f"shares session {sk} with its own agent sess-k", plain["twin-k"]
    assert plain["mark-k"]["reason"] == "marked as a subagent" and plain["sub-k"]["reason"] == "no session"
    for a in ("sub-k", "mark-k", "twin-k"):
        assert plain[a]["class"] == "subagent" and [p["pid"] for p in plain[a]["procs"]] == [by[a]], plain[a]
        assert plain[a]["action"] == (
            f"SIGTERM its bus processes {by[a]}, then wipe the agent; parent claude pid {claude.pid} keeps running"
        )
    assert plain["ghost-k"]["class"] == "unverifiable" and plain["ghost-k"]["action"].startswith("wipe the agent only")
    assert plain["claim-k"]["action"].startswith("skip: claims a whole session")
    whole = preview("red", kill_sessions="true")
    assert (
        whole["sess-k"]["action"]
        == f"SIGTERM claude pid {claude.pid}, ending the WHOLE session {sk}; this also ends {others}"
    )
    assert whole["claim-k"]["action"].startswith("wipe the agent only")
    assert preview("red", kill_sessions="true", signal="kill")["sess-k"]["action"].startswith("SIGKILL claude pid")
    fcntl.flock(lock, fcntl.LOCK_UN)
    nobody = preview("red", kill_sessions="true")
    assert nobody["sess-k"]["class"] == "subagent" and "none primary" in nobody["sess-k"]["reason"], nobody["sess-k"]
    assert not any("ending the WHOLE session" in t["action"] for t in nobody.values()), (
        "without a known primary agent no whole session may be killed"
    )
    fcntl.flock(lock, fcntl.LOCK_EX)

    assert req("GET", "/api/room/kill?room=red", token=None)[0] == 401
    assert req("GET", "/api/room/kill?room=bad%20room")[0] == 400
    assert req("GET", "/api/room/kill?room=red&signal=hup")[0] == 400
    body = {"room": "red", "confirm": "red"}
    assert post("/api/room/kill", body, origin=None)[0] == 403
    assert post("/api/room/kill", body, origin="http://evil.example")[0] == 403
    assert post("/api/room/kill", body, token="wrong")[0] == 401
    refused("/api/room/kill", {**body, "confirm": "RED"}, "type the room name")
    refused("/api/room/kill", {**body, "kill_sessions": "yes"}, "true or false")
    holds_for(lambda: claude.poll() is None and not any(map(dead, kids)), 0.2, "no process touched by a refused kill")

    j = ok("/api/room/kill", body)
    got = {t["addr"]: t for t in j["targets"]}
    assert {a: (t["class"], t["action"]) for a, t in got.items()} == {
        a: (t["class"], t["action"]) for a, t in plain.items()
    }, "the kill must do what the preview showed"
    assert got["twin-k"]["result"] == f"subagent stopped: signalled {by['twin-k']}; wiped the agent", got
    assert got["ghost-k"]["result"] == "unverifiable: wiped the agent", got
    assert got["sess-k"]["result"].startswith("session: skip: would end the WHOLE session"), got
    assert wait_for(lambda: all(dead(by[a]) for a in ("sub-k", "mark-k", "twin-k")))
    holds_for(lambda: claude.poll() is None, 0.3, "the session's claude running after its room's subagents stopped")
    assert not dead(by["sub-2"]) and not dead(by["other-x"]) and not dead(dm_pid), "only the room's agents stop"
    assert wait_for(lambda: not any(agent(a) for a in ("sub-k", "mark-k", "twin-k", "ghost-k")))
    assert agent("sess-k") and agent("claim-k") and agent("bystander-1")

    j = ok("/api/room/kill", {"room": "red2", "confirm": "red2"})
    assert j["targets"][0]["result"].startswith("subagent stopped: signalled"), j
    assert wait_for(lambda: dead(by["sub-2"]))
    holds_for(lambda: claude.poll() is None, 0.3, "the parent claude running after its room's only subagent stopped")

    j = ok("/api/room/kill", {"room": "red", "confirm": "red", "signal": "kill", "kill_sessions": True})
    assert {t["addr"]: t["result"] for t in j["targets"]} == {
        "claim-k": "unverifiable: wiped the agent",
        "sess-k": f"session killed: sent SIGKILL to claude pid {claude.pid}",
    }, j
    assert claude.wait(5) == -signal.SIGKILL
    lock.close()
    assert ok("/api/room/kill", {"room": "nobody-here", "confirm": "nobody-here"})["result"] == "terminate: no members"

    log = [json.loads(x) for x in open(os.path.join(DATA, "admin-audit.jsonl"))]
    kills = [(e["target"], e["result"]) for e in log if e["action"] == "room/kill"]
    for target, result in [
        ("red:sub-k", "subagent stopped: signalled"),
        ("red:mark-k", "subagent stopped: signalled"),
        ("red:twin-k", "subagent stopped: signalled"),
        ("red:ghost-k", "unverifiable: wiped the agent"),
        ("red:sess-k", "session: skip: would end the WHOLE session"),
        ("red:sess-k", "session killed: sent SIGKILL"),
        ("red2:sub-2", "subagent stopped"),
        ("room:red", "terminate: 1 session, 3 subagent, 2 unverifiable"),
        ("room:red", "kill, whole sessions too: 1 session, 1 unverifiable"),
        ("room:red", "refused: type the room name"),
        (None, "refused: bad Origin"),
    ]:
        assert any(t == target and r.startswith(result) for t, r in kills), (target, result, kills)


def test_admin_mentions():
    seen = []
    w = raw_client()
    w.on_message = lambda _c, _u, m: seen.append(json.loads(m.payload))
    w.subscribe("room/men", qos=1)
    presence("men-a1b2c3", topics=["room/men"])
    presence("other-d4e5f6", topics=["room/men"])
    assert wait_for(lambda: agent("men-a1b2c3") and agent("other-d4e5f6"))
    time.sleep(0.3)
    ok("/api/send", {"kind": "room", "target": "men", "text": "@men-a1b2c3 please look"})
    got = wait_for(lambda: [m for m in seen if m["body"] == "@men-a1b2c3 please look"])
    assert got and got[0]["from"] == "admin" and got[0]["mentions"] == ["men-a1b2c3"], got
    # C1: an unknown @word no longer refuses the post; it goes out as plain text and the result says so.
    j = ok("/api/send", {"kind": "room", "target": "men", "text": "@nobody-zzz9 hello"})
    assert j["result"] == "sent; @nobody-zzz9 matches no member of #men, so it mentions nobody", j
    assert wait_for(lambda: [m for m in seen if m["body"] == "@nobody-zzz9 hello" and not m.get("mentions")])
    shown = [m for m in req("GET", "/api/state")[1]["messages"] if m["body"] == "@men-a1b2c3 please look"]
    assert shown and shown[0]["mentions"] == ["men-a1b2c3"], shown
    w.disconnect()
    w.loop_stop()


def git(*args, cwd=None):
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env.update(GIT_CONFIG_GLOBAL="/dev/null", GIT_CONFIG_NOSYSTEM="1")
    p = subprocess.run(["git", *args], cwd=cwd, env=env, capture_output=True, text=True, timeout=30)
    assert p.returncode == 0, (args, p.stderr)
    return p.stdout.strip()


def scratch_repo(base):
    """A repo with one commit and a linked worktree on its own branch: (main, lane)."""
    main, lane = os.path.join(base, "main"), os.path.join(base, "lane")
    git("init", "-q", "-b", "main", main)
    git("-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-q", "--allow-empty", "-m", "init", cwd=main)
    git("worktree", "add", "-q", lane, "-b", "lane", cwd=main)
    return os.path.realpath(main), os.path.realpath(lane)


def test_worktree_parts(tmp_path, monkeypatch):
    """The Worktrees view's local facts, without a broker: a path's worktree root and common dir, the git lock reason
    (only the ruled "agent-bridge lease <id> held by <addr>" names a holder), the resource id the CLI and hooks derive,
    the path guard read from the settings files, and Protect / Unprotect chaining an existing hook in the effective
    hooks dir (core.hooksPath honoured) and removing only its own."""
    from agent_bridge.console import worktrees as wt

    main, lane = scratch_repo(str(tmp_path))
    os.makedirs(os.path.join(lane, "src", "deep"))
    root, gitdir, common = wt.root_of(os.path.join(lane, "src", "deep"))
    assert (root, common) == (lane, os.path.join(main, ".git")) and gitdir != common, (root, gitdir, common)
    assert wt.root_of(main) == (main, os.path.join(main, ".git"), os.path.join(main, ".git"))
    assert wt.root_of(str(tmp_path)) is None
    assert wt.lock_of(gitdir, common) is None and wt.lock_of(common, common) is None, "unlocked; main can't lock"
    git(
        "worktree",
        "lock",
        "--reason",
        "agent-bridge lease 3f9a01b2c4d5e6f7 held by sentry-logging-400c35",
        lane,
        cwd=main,
    )
    reason = wt.lock_of(gitdir, common)
    assert wt.parse_lock(reason) == ("3f9a01b2c4d5e6f7", "sentry-logging-400c35"), reason
    assert wt.parse_lock("someone's own lock") is None and wt.parse_lock("") is None and wt.parse_lock(None) is None
    assert wt.wt_resource(lane) == "admin/wt-" + __import__("hashlib").sha256(lane.encode()).hexdigest()[:16]
    assert wt.wt_resource(os.path.join(lane, "src", "..")) == wt.wt_resource(lane), "the realpath"
    from agent_bridge.console import auth as console_auth
    from agent_bridge.console import sessions as sess

    creds = tmp_path / "admin.json"
    monkeypatch.setattr(console_auth, "ADMIN_CREDENTIALS", str(creds))
    # setenv first so monkeypatch records the variable (absent or not) and restores it at teardown: the helper
    # below sets it in os.environ itself, and a leak would make every later native call use this test's file.
    monkeypatch.setenv("AGENT_BRIDGE_CREDENTIALS", "unset")
    monkeypatch.delenv("AGENT_BRIDGE_CREDENTIALS")
    assert console_auth.use_admin_credentials() is None, "auth off: no admin.json, nothing set"
    creds.write_text("{}")
    assert console_auth.use_admin_credentials() == str(creds) and os.environ["AGENT_BRIDGE_CREDENTIALS"] == str(creds)
    monkeypatch.setenv("AGENT_BRIDGE_CREDENTIALS", "/explicit.json")
    assert console_auth.use_admin_credentials() is None and os.environ["AGENT_BRIDGE_CREDENTIALS"] == "/explicit.json"

    assert sess.worktree_root(os.path.join(lane, "src", "deep")) == lane and sess.worktree_root(str(tmp_path)) is None

    settings = tmp_path / "settings.json"
    monkeypatch.setattr(wt, "SETTINGS", (str(settings),))
    assert wt.guard() == {"installed": False, "where": []}
    hook = {"type": "command", "command": "agent-bridge hook guard", "onFailure": "block"}
    settings.write_text(json.dumps({"hooks": {"PreToolUse": [{"matcher": "Bash|Edit", "hooks": [hook]}]}}))
    assert wt.guard() == {"installed": True, "where": [{"file": str(settings), "blocks_on_failure": True}]}
    settings.write_text("not json")
    assert wt.guard()["installed"] is False, "an unreadable file is skipped, not an error"

    # Protect into the effective hooks dir: core.hooksPath (as husky sets it), chaining the hook already there.
    hooks = os.path.join(main, ".husky")
    os.makedirs(hooks)
    git("config", "core.hooksPath", hooks, cwd=main)
    theirs = os.path.join(hooks, wt.HOOK)
    with open(theirs, "w") as f:
        f.write('#!/bin/sh\necho theirs >> "$(dirname "$0")/ran"\n')
    os.chmod(theirs, 0o755)
    common_, result = wt.protect(lane)
    assert common_ == os.path.join(main, ".git") and "chaining the existing hook" in result, result
    with open(theirs) as f:
        mine = f.read()
    assert wt.MARKER in mine and " hook ref-guard " in mine and os.access(theirs, os.X_OK), mine
    assert os.path.isfile(os.path.join(hooks, wt.CHAINED)), "theirs kept, renamed"
    assert wt.protect(main)[1] == "already protected"
    assert wt.protected(hooks) and wt.repo_paths(lane) == (os.path.join(main, ".git"), hooks)
    with pytest.raises(wt.Refused, match="absolute"):
        wt.protect("relative/path")
    with pytest.raises(wt.Refused, match="not a git repository"):
        wt.protect(str(tmp_path))
    assert wt.unprotect(main)[1] == "unprotected, the earlier hook restored"
    with open(theirs) as f:
        assert "echo theirs" in f.read() and not os.path.exists(os.path.join(hooks, wt.CHAINED))
    with pytest.raises(wt.Refused, match="not agent-bridge's"):
        wt.unprotect(main)
    os.remove(theirs)
    with pytest.raises(wt.Refused, match="not protected"):
        wt.unprotect(main)


def test_worktrees_view():
    """A leased worktree in the Worktrees view (holder, lease, the git lock it wrote, no drift), Protect this repo
    installing the ref guard into the repo's hooks (a ref update in the leased worktree from another session is then
    refused, one on an unleased branch passes), Unprotect, and release clearing the row and the lock."""
    from agent_bridge.console import worktrees as wt

    main, lane = scratch_repo(tempfile.mkdtemp(dir=TMP))
    holder = _native.Bus.register("wt-holder", [], False)
    try:
        got = _native.worktree_acquire(holder.addr, lane, ttl=120)
        assert got["path"] == lane and got["resource"] == wt.wt_resource(lane), got
        rows = wait_for(lambda: [w for w in req("GET", "/api/worktrees")[1]["worktrees"] if w["path"] == lane])
        [row] = rows
        assert (row["holder"], row["drift"], row["protected"]) == (holder.addr, [], False), row
        assert wt.parse_lock(row["lock"]) == (row["lease_id"], holder.addr), row["lock"]
        assert row["branch"] == "lane" and row["repo"] == os.path.join(main, ".git"), row
        view = req("GET", "/api/worktrees")[1]
        assert view["guard"] == {"installed": False, "where": []}, "the fake HOME has no guard hook"

        ok("/api/repo/protect", {"repo": lane})
        [repo] = [r for r in req("GET", "/api/worktrees")[1]["repos"] if r["repo"] == os.path.join(main, ".git")]
        assert repo["protected"] is True, repo
        other = dict(CLAUDE_CODE_SESSION_ID=str(uuid.uuid4()))
        commit = ["-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-q", "--allow-empty", "-m", "x"]
        env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
        blocked = subprocess.run(["git", *commit], cwd=lane, env={**env, **other}, capture_output=True, text=True)
        assert blocked.returncode != 0 and "leased by" in blocked.stderr and holder.addr in blocked.stderr, blocked
        git(*commit, cwd=main)  # the main branch isn't leased: the guard lets it through
        ok("/api/repo/unprotect", {"repo": lane})
        refused("/api/repo/unprotect", {"repo": lane}, "not protected")
        refused("/api/repo/protect", {"repo": "relative"}, "absolute")
    finally:
        _native.worktree_release(holder.addr, lane)
        holder.leave()
    assert wait_for(lambda: not [w for w in req("GET", "/api/worktrees")[1]["worktrees"] if w["path"] == lane])
    log = [json.loads(x) for x in open(os.path.join(DATA, "admin-audit.jsonl"))]
    acts = [(e["action"], e["target"]) for e in log if e["action"].startswith("repo/")]
    assert ("repo/protect", f"repo:{os.path.join(main, '.git')}") in acts and len(acts) >= 3, acts


def test_claims_pins_replies():
    """0.3.1: the Claims view and admin release, the pinned message (set, shown, cleared, audited), replies sent
    from the console carrying reply_to, and an @admin mention reaching the console marked for_admin."""
    room = f"pins{RUN_ID}"
    ev = Events()
    asker = _native.Bus.register("asker", [], False)
    try:
        asker.join(room)
        _native.ledger_call("init", asker.addr)
        _native.ledger_call("claim", asker.addr, room=room, key="APP-9", note="mine")
        rows = req("GET", "/api/claims")[1]["claims"]
        assert [(c["room"], c["key"], c["holder"], c["note"]) for c in rows if c["room"] == room] == [
            (room, "APP-9", asker.addr, "mine")
        ], rows
        admin_ledger = "admin" in [x["owner"] for x in req("GET", "/api/ledger")[1]["ledgers"]]  # worktrees make one
        ok("/api/claims/release", {"room": room, "key": "APP-9"})
        assert not [c for c in req("GET", "/api/claims")[1]["claims"] if c["room"] == room]
        after = "admin" in [x["owner"] for x in req("GET", "/api/ledger")[1]["ledgers"]]
        assert after == admin_ledger, "releasing a claim creates no admin ledger"
        refused("/api/claims/release", {"room": room, "key": "APP-9"}, "no claim")

        ok("/api/room/pin", {"room": room, "text": "## digest\n!1 open"})
        got = ev.find(lambda e: e["kind"] == "pin" and e["room"] == room and e["pin"])
        assert got["pin"]["text"] == "## digest\n!1 open" and got["pin"]["by"] == "admin", got
        assert req("GET", "/api/state")[1]["pins"][room]["text"] == "## digest\n!1 open"
        refused("/api/room/pin", {"room": room, "text": "  "}, "clear it instead")
        refused("/api/room/pin", {"room": room, "clear": "yes"}, "clear must be")
        ok("/api/room/pin", {"room": room, "clear": True})
        assert ev.find(lambda e: e["kind"] == "pin" and e["room"] == room and e["pin"] is None)
        assert room not in req("GET", "/api/state")[1]["pins"]

        asker.say(room, "@admin can you look?")
        q = ev.find(lambda e: e["kind"] == "msg" and e["msg"]["body"] == "@admin can you look?")["msg"]
        assert q["for_admin"] is True and "admin" in q["mentions"] and len(q["id"]) == 16, q
        ok("/api/send", {"kind": "room", "target": room, "text": "on it", "reply_to": q["id"]})
        [m] = [x for x in asker.recv(5) if x["body"] == "on it"]
        assert m["reply_to"] == q["id"] and m["from"] == "admin", m
        # A freshly opened page gets history with the same ids, so replies thread there too.
        assert wait_for(lambda: "on it" in {x["body"] for x in req("GET", "/api/state")[1]["messages"]})
        backlog = {x["body"]: x for x in req("GET", "/api/state")[1]["messages"]}
        assert backlog["@admin can you look?"]["id"] == q["id"], "history carries the id live messages have"
        assert backlog["on it"]["reply_to"] == q["id"] and backlog["on it"]["id"] == m["id"]
        refused("/api/send", {"kind": "topic", "target": "t/x", "text": "x", "reply_to": q["id"]}, "only room and dm")
        refused("/api/send", {"kind": "room", "target": room, "text": "x", "reply_to": "nope"}, "bad reply_to")
    finally:
        asker.leave()
    log = [json.loads(x) for x in open(os.path.join(DATA, "admin-audit.jsonl"))]
    done = {(e["action"], e["target"], e["result"]) for e in log}
    for want in [
        ("claims/release", f"claim:{room}/APP-9", "released as admin"),
        ("room/pin", f"room:{room}", "pinned 17 chars"),
        ("room/pin", f"room:{room}", "pin cleared"),
    ]:
        assert want in done, (want, sorted(done)[-8:])


def test_room_settings():
    presence("mod-a1b2c3", topics=["room/set"])
    presence("loud-a1b2c3", topics=["room/set"])
    assert wait_for(lambda: agent("mod-a1b2c3") and agent("loud-a1b2c3"))
    ev = Events()
    ok("/api/room/settings", {"room": "set", "mode": "announce", "rules": "be brief\nno spam"})
    ok("/api/room/moderator", {"room": "set", "action": "add", "addr": "mod-a1b2c3"})
    ok("/api/room/member", {"room": "set", "action": "mute", "addr": "loud-a1b2c3"})
    ok("/api/room/member", {"room": "set", "action": "kick", "addr": "loud-a1b2c3"})
    info = req("GET", "/api/room?room=set")[1]
    assert info["mode"] == "announce" and info["rules"] == "be brief\nno spam", info
    assert (
        info["moderators"] == ["mod-a1b2c3"] and info["muted"] == ["loud-a1b2c3"] and info["banned"] == ["loud-a1b2c3"]
    )
    assert ev.find(lambda e: e["kind"] == "room" and e["info"]["banned"] == ["loud-a1b2c3"])
    assert req("GET", "/api/state")[1]["rooms"]["set"]["moderators"] == ["mod-a1b2c3"]
    assert not any(m["topic"].startswith("rooms/") for m in req("GET", "/api/state")[1]["messages"])
    ok("/api/room/member", {"room": "set", "action": "unban", "addr": "loud-a1b2c3"})
    ok("/api/room/moderator", {"room": "set", "action": "remove", "addr": "mod-a1b2c3"})
    info = req("GET", "/api/room?room=set")[1]
    assert info["banned"] == [] and info["moderators"] == [], info
    refused("/api/room/member", {"room": "set", "action": "nuke", "addr": "loud-a1b2c3"}, "action must be")
    refused("/api/room/member", {"room": "set", "action": "ban", "addr": "admin"}, "admin")
    refused("/api/room/settings", {"room": "set", "mode": "silent"}, "mode must be")
    refused("/api/room/settings", {"room": "bad room", "mode": "open"}, "bad room")
    assert post("/api/room/member", {"room": "set", "action": "mute", "addr": "x"}, origin=None)[0] == 403
    assert req("GET", "/api/room?room=set", token=None)[0] == 401
    log = [json.loads(x) for x in open(os.path.join(DATA, "admin-audit.jsonl"))]
    done = {(e["action"], e["target"], e["result"]) for e in log}
    for want in [
        ("room/settings", "room:set", "mode announce, rules 16 chars"),
        ("room/moderator", "set:mod-a1b2c3", "moderator add"),
        ("room/member", "set:loud-a1b2c3", "muted"),
        ("room/member", "set:loud-a1b2c3", "kicked"),
        ("room/member", "set:loud-a1b2c3", "unbanned"),
    ]:
        assert want in done, (want, sorted(done))


def test_capacity():
    sc = str(uuid.uuid4())
    claude, start, _, _ = fake_session(("cap-x",), "python3 -c 'while True: pass' &")
    registry_file(claude.pid, sessionId=sc, pid=claude.pid, procStart=str(start), name="Busy session")

    def busy_row():
        c = req("GET", "/api/capacity")[1]
        row = next((r for r in c["sessions"] if r["pid"] == claude.pid), None)
        return row and row["cpu"] > 30 and (c, row)

    got = wait_for(busy_row, 20)
    assert got, req("GET", "/api/capacity")[1]
    c, row = got
    assert row["key"] == sc and row["friendly"] == "Busy session" and row["procs"] >= 3 and row["rss"] > 0, row
    spinner = next(r for r in row["tree"] if "while True" in r["cmd"])
    assert spinner["cpu"] > 30 and any(r["pid"] == claude.pid for r in row["tree"]), row["tree"]
    assert c["machine"]["cpus"] >= 1 and c["machine"]["mem_total"] > 0 and len(c["machine"]["load"]) == 3, c
    # The machine-wide top list holds the busiest processes: under load others may crowd the spinner out, so it must be
    # there unless the list is full of processes at least as busy. Whatever of the session's is there names it.
    ours = {r["pid"] for r in row["tree"]}
    assert all(t["session"] == sc for t in c["top"] if t["pid"] in ours), c["top"]
    full = len(c["top"]) == 15 and min(t["cpu"] for t in c["top"]) >= spinner["cpu"]
    assert full or any(t["pid"] == spinner["pid"] for t in c["top"]), c["top"]
    assert req("GET", "/api/capacity", token=None)[0] == 401
    kill_tree(claude.pid)


def double_fork(cmd, **env):
    """Start cmd so that its parent exits at once: it is then nobody's child, like a leftover. Returns pid, start."""
    out = subprocess.run(
        ["sh", "-c", f"{cmd} >/dev/null 2>&1 & echo $!"],
        env={**os.environ, **env},
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    pid = int(out)
    loose.append(pid)
    with open(f"/proc/{pid}/stat") as f:
        return pid, int(f.read().rsplit(")", 1)[1].split()[19])


def test_leaks():
    from agent_bridge.console import leaks

    sd = str(uuid.uuid4())
    gone, gone_start = start_fake(os.path.join(TMP, "claude"))
    gone.kill()
    gone.wait()
    registry_file(gone.pid, sessionId=sd, pid=gone.pid, procStart=str(gone_start), name="Dead session")
    orphan, orphan_start = double_fork(
        f"{fake_tool('agent-bridge')} recv orphan-x --wait 600", CLAUDE_CODE_SESSION_ID=sd
    )
    leftover, leftover_start = double_fork(f"{fake_tool('agent-bridge-ledgerd')}")
    name = f"agent-bridge-test-{uuid.uuid4().hex[:6]}"
    subprocess.run(["docker", "create", "--name", name, "eclipse-mosquitto:2.0.22"], check=True, capture_output=True)
    try:
        d = wait_for(lambda: (r := req("GET", "/api/leaks")[1]) and orphan in [p["pid"] for p in r["processes"]] and r)
        assert d, req("GET", "/api/leaks")[1]
        found = {p["pid"]: p for p in d["processes"]}
        assert found[orphan]["kind"] == "session" and sd in found[orphan]["reason"], found
        assert found[leftover]["kind"] == "test", found
        assert state["mon"].pid not in found and os.getpid() not in found, (
            "the console and the test run are no leftovers"
        )
        assert d["busy"].startswith("a pytest run is in progress"), d
        assert name in [c["name"] for c in d["containers"]]
        assert not {"agent-bridge-mqtt", "agent-bridge-ledgerd"} & {c["name"] for c in d["containers"]}

        refused("/api/leaks/container", {"name": name}, "not now: a pytest run is in progress")
        refused("/api/leaks/container", {"name": "agent-bridge-mqtt"}, "only agent-bridge-test-")
        refused("/api/leaks/process", {"pid": leftover, "start": leftover_start}, "not now: a pytest run")
        refused("/api/leaks/process", {"pid": os.getpid(), "start": 1}, "not an orphaned")
        refused("/api/leaks/process", {"pid": "1", "start": 1}, "positive integers")
        assert post("/api/leaks/process", {"pid": orphan, "start": orphan_start}, origin=None)[0] == 403
        assert dead(leftover) is False and dead(orphan) is False
        ok("/api/leaks/process", {"pid": orphan, "start": orphan_start})
        assert wait_for(lambda: dead(orphan))
        assert not dead(leftover), "a test leftover waits while a test run may use it"
        assert req("GET", "/api/leaks", token=None)[0] == 401

        # The removal itself, once no test run is active, checked in this process with the guard lifted.
        real = leaks.busy
        leaks.busy = lambda _procs: None
        try:
            assert leaks.remove_container(name) == f"removed container {name}"
        finally:
            leaks.busy = real
        assert name not in [c["name"] for c in leaks.containers()]
    finally:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True)
    log = [json.loads(x) for x in open(os.path.join(DATA, "admin-audit.jsonl"))]
    assert any(
        e["action"] == "leaks/process" and e["result"].startswith(f"sent SIGTERM to orphaned pid {orphan}") for e in log
    )
    assert any(e["action"] == "leaks/container" and e["result"].startswith("refused: not now") for e in log)


def test_targeted_kill():
    ss = str(uuid.uuid4())
    claude, start, by, _ = fake_session(("pick-a", "pick-b", "sess-s"))
    registry_file(claude.pid, sessionId=ss, pid=claude.pid, procStart=str(start), name="Targeted")
    origin = {"pid": claude.pid, "pid_start": start}
    presence("pick-a", topics=["room/pick"], **origin)
    presence("pick-b", topics=["room/pick"], **origin)
    presence("sess-s", session=ss, topics=["room/pick"], **origin)
    assert wait_for(lambda: agent("pick-a") and agent("pick-b") and agent("sess-s"))

    refused("/api/room/kill", {"room": "pick", "confirm": "pick", "only": ["nobody-1"]}, "not members of #pick")
    refused("/api/room/kill", {"room": "pick", "confirm": "pick", "only": "pick-a"}, "non-empty list")
    j = ok("/api/room/kill", {"room": "pick", "confirm": "pick", "only": ["pick-a"]})
    assert [t["addr"] for t in j["targets"]] == ["pick-a"] and j["result"].endswith("1 selected: 1 subagent"), j
    assert wait_for(lambda: dead(by["pick-a"]))
    assert not dead(by["pick-b"]) and agent("pick-b"), "an unselected member is left alone"

    code, p = req("GET", "/api/agent/stop?addr=pick-b")
    assert code == 200 and [t["class"] for t in p["targets"]] == ["subagent"], p
    assert req("GET", "/api/agent/stop?addr=nobody-1")[0] == 400
    refused("/api/agent/stop", {"addr": "pick-b"}, "type the agent's address")
    j = ok("/api/agent/stop", {"addr": "pick-b", "confirm": "pick-b"})
    assert j["result"] == f"subagent stopped: signalled {by['pick-b']}; wiped the agent", j
    assert wait_for(lambda: dead(by["pick-b"]) and not agent("pick-b"))
    j = ok("/api/agent/stop", {"addr": "sess-s", "confirm": "sess-s"})
    assert j["result"].startswith("session: skip: would end the WHOLE session"), j
    holds_for(
        lambda: claude.poll() is None and not dead(by["sess-s"]),
        0.3,
        "the session left alone by a stop without sessions",
    )
    kill_tree(claude.pid)


def test_audit_filters():
    code, j = req("GET", "/api/audit?action=agent/stop")
    assert code == 200 and j["entries"] and {e["action"] for e in j["entries"]} == {"agent/stop"}, j
    assert {"room/kill", "agent/stop", "leaks/process", "send"} <= set(j["actions"])
    picked = req("GET", "/api/audit?target=pick-b")[1]["entries"]
    assert picked and all("pick-b" in e["target"] for e in picked), picked
    assert req("GET", f"/api/audit?since={time.time() + 100}")[1]["entries"] == []
    recent = req("GET", f"/api/audit?action=room/kill&since={time.time() - 600}")[1]["entries"]
    assert recent and all(e["action"] == "room/kill" for e in recent)
    assert req("GET", "/api/audit?since=yesterday")[0] == 400
    assert req("GET", "/api/audit", token=None)[0] == 401
    ops = req("GET", "/api/audit?action=send&target=room:ops")[1]["entries"]
    assert any(e["result"] == "sent" for e in ops) and any(e["result"].startswith("refused: ") for e in ops), ops
    dms = req("GET", "/api/audit?action=send&target=dm:nobody-1")[1]["entries"]
    assert dms and all(e["result"].startswith("refused: unknown recipient") for e in dms), dms
    # Q13: an empty query value is shown as the empty string it is, not as None.
    code, j = req("GET", "/api/agent?addr=")
    assert code == 400 and "bad address ''" in j["error"], j


def scraped(name):
    """The console's current /metrics samples for name, as label dicts with the value under "=", names included."""
    named = {"Authorization": f"Bearer {state['token']}"}
    return [labels | {"=": value} for labels, value in series(scrape(headers=named)[2]).get(name, [])]


def test_usage():
    from agent_bridge.console import usage

    code, u = req("GET", "/api/usage")
    assert code == 200 and u["enabled"] and u["error"] is None and u["grafana"] == "http://grafana.test:3000", u
    x = u["sessions"][S1]
    assert x == {
        "cost": 12.5,
        "tokens": {"input": 1200, "output": 3400},
        "active": {"user": 600, "cli": 1800},
        "lines": {"added": 120, "removed": 7},
        "commits": 2,
        "prs": 1,
    }, x
    asked = len(fake["queries"])
    assert asked == 6 and all("max_over_time(" in q and "[30d]" in q for q in fake["queries"]), fake["queries"]
    assert req("GET", "/api/usage")[1]["sessions"][S1]["cost"] == 12.5 and len(fake["queries"]) == asked, "cached"
    assert req("GET", "/api/usage", token=None)[0] == 401

    # The room join for Grafana: a session agent in a room, and a subagent of the same session in it too.
    presence("join-1", session=S1, topics=["room/joined", "room/other"])
    presence("join-sub", kind="subagent", parent=S1, topics=["room/joined"])
    want = {("join-1", "joined", S1), ("join-1", "other", S1), ("join-sub", "joined", S1)}

    def memberships():
        return {(p["addr"], p.get("room"), p.get("session_id")) for p in scraped("agent_bridge_membership")}

    assert wait_for(lambda: want <= memberships(), 15), memberships()
    assert {p["="] for p in scraped("agent_bridge_membership")} == {1}
    named = [p for p in scraped("agent_bridge_session") if p["session_id"] == S1]
    assert len(named) == 1 and named[0]["addr"] == "join-1" and named[0]["name"], named
    agents = {p["addr"]: p for p in scraped("agent_bridge_agent")}
    assert agents["join-sub"]["kind"] == "subagent" and agents["join-sub"]["session_id"] == S1, agents["join-sub"]

    # Fail soft, and off when unset, checked in this process.
    real = usage.PROMETHEUS, usage.state["snap"]
    try:
        usage.PROMETHEUS, usage.state["snap"] = f"http://127.0.0.1:{free_port()}", None
        s = usage.snapshot()
        assert s["enabled"] and s["error"].startswith("Prometheus at") and s["sessions"] == {}, s
        usage.PROMETHEUS, usage.state["snap"] = None, None
        s = usage.snapshot()
        assert not s["enabled"] and "AGENT_BRIDGE_PROMETHEUS_URL" in s["hint"] and s["sessions"] == {}, s
    finally:
        usage.PROMETHEUS, usage.state["snap"] = real


SAMPLE = re.compile(r'([a-z_]+)(\{(?:[a-z_]+="(?:[^"\\]|\\.)*",?)*\})? (-?[0-9.e+-]+|NaN)')


def scrape(**kw):
    c = http.client.HTTPConnection("127.0.0.1", kw.pop("port", WEB), timeout=30)
    c.request("GET", "/metrics", headers={"Host": kw.pop("host", HOST), **kw.pop("headers", {})})
    r = c.getresponse()
    return r.status, r.getheader("Content-Type"), r.read().decode()


def series(text):
    """name -> list of (labels dict, value) from Prometheus text, checking every line's syntax."""
    out = {}
    for line in text.splitlines():
        if line.startswith("# HELP ") or line.startswith("# TYPE "):
            continue
        m = SAMPLE.fullmatch(line)
        assert m, f"bad exposition line: {line!r}"
        labels = dict(re.findall(r'([a-z_]+)="((?:[^"\\]|\\.)*)"', m[2] or ""))
        out.setdefault(m[1], []).append((labels, float(m[3])))
    return out


def test_metrics():
    code, ctype, text = scrape()
    assert code == 200 and ctype.startswith("text/plain; version=0.0.4"), (code, ctype)
    assert scrape(host="evil.example:1")[0] == 403, "the Host check covers /metrics too"
    assert "# TYPE agent_bridge_console_cpu_seconds_total counter" in text
    s = wait_for(lambda: (x := series(scrape()[2])) and "agent_bridge_broker_clients" in x and x, 20)
    assert s, "the broker's $SYS statistics never arrived"
    states = {lab["state"] for lab, _ in s["agent_bridge_broker_clients"]}
    assert {"connected", "total"} <= states and any(lab.get("version") for lab, _ in s["agent_bridge_broker_info"]), s
    assert any(lab == {"kind": "messages_received", "window": "1min"} for lab, _ in s["agent_bridge_broker_load"])
    assert s["agent_bridge_machine_cpus"][0][1] >= 1 and len(s["agent_bridge_machine_load"]) == 3
    assert s["agent_bridge_console_open_fds"][0][1] > 0 and s["agent_bridge_console_threads"][0][1] >= 3
    assert any(lab.get("addr") == "join-1" and lab.get("room") == "joined" for lab, _ in s["agent_bridge_membership"])
    assert any(lab["room"] == "set" for lab, _ in s["agent_bridge_room_members"])
    assert any(lab.get("action") == "send" for lab, _ in s["agent_bridge_audit_entries"])
    assert "agent_bridge_ledgers" in s and "agent_bridge_leftover_containers" in s, sorted(s)
    assert "agent_bridge_scrape_error" not in s, s.get("agent_bridge_scrape_error")
    import agent_bridge

    build = {"version": agent_bridge.__version__, "native": _native.__version__}
    assert s["agent_bridge_console_build_info"] == [(build, 1.0)], "tokenless, one series"
    assert s["agent_bridge_console_auth_mode"] == [({"mode": "off"}, 1.0)], "auth ships off"
    sids = [lab["session_id"] for lab, _ in s["agent_bridge_session"]]
    assert len(sids) == len(set(sids)), "one agent_bridge_session series per session"
    assert "hello room" not in text and "please look" not in text, "no message text in metrics"
    named = ("agent_bridge_agent", "agent_bridge_membership", "agent_bridge_session")
    assert not any("name" in lab for n in named for lab, _ in s.get(n, [])), "names only with the token"
    with_token = series(scrape(headers={"X-Admin-Token": state["token"]})[2])
    assert any(lab.get("name") for lab, _ in with_token["agent_bridge_agent"]), "the token brings the names back"
    assert scrape(headers={"Authorization": "Bearer wrong"})[0] == 200, "a wrong token only means no names"
    assert not any(
        "name" in lab for lab, _ in series(scrape(headers={"Authorization": "Bearer x"})[2])["agent_bridge_agent"]
    )
    assert not any(k.startswith("claude_code") for k in s), "Claude's own metrics are not re-exported"


def test_headless():
    port, broker_port = free_port(), free_port()
    env = {k: v for k, v in os.environ.items() if k not in ("XDG_CONFIG_HOME", "CLAUDE_CONFIG_DIR")}
    # No broker on its port: the console keeps retrying the bus while its HTTP side works, without ever touching
    # the test broker's admin identity.
    env.update(HOME=HOME, MONITOR_PORT=str(port), AGENT_BRIDGE_PORT=str(broker_port))
    with open(os.path.join(TMP, "headless.err"), "w") as err:
        p = subprocess.Popen([CONSOLE, "--headless"], env=env, stdout=subprocess.PIPE, stderr=err, text=True)
    procs.append(p)
    p.stdout.readline()
    line = p.stdout.readline()
    assert line.startswith(f"headless: API on http://127.0.0.1:{port}/api") and state["token"] not in line, line
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    for path in ("/", "/app.js", "/app.css", "/markup.js", "/links.js"):
        c.request("GET", path, headers={"Host": f"127.0.0.1:{port}"})
        r = c.getresponse()
        r.read()
        assert r.status == 404, (path, r.status)
    c.request("GET", "/api/state", headers={"Host": f"127.0.0.1:{port}", "X-Admin-Token": state["token"]})
    r = c.getresponse()
    assert r.status == 200 and json.loads(r.read())["connected"] is False
    code, _, text = scrape(port=port, host=f"127.0.0.1:{port}")
    assert code == 200 and "agent_bridge_console_broker_connected 0" in text
    p.kill()
    p.wait()


def admin_cli(*args, home=None, port=None):
    env = {k: v for k, v in os.environ.items() if k not in ("XDG_CONFIG_HOME",)}
    env.update(HOME=home or HOME, MONITOR_PORT=str(port or WEB))
    r = subprocess.run(
        [sys.executable, "-m", "agent_bridge.console.cli", *args], env=env, capture_output=True, text=True, timeout=60
    )
    return (
        r.returncode,
        [json.loads(line) for line in r.stdout.splitlines()] if args[0] != "metrics" else r.stdout,
        r.stderr,
    )


def cli_ok(*args):
    code, out, err = admin_cli(*args)
    assert code == 0, (args, code, err)
    return out


def test_admin_cli():
    imports = subprocess.run(
        [sys.executable, "-c", "import sys, agent_bridge.console.cli; print(sorted(sys.modules))"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    assert "paho" not in imports and "agent_bridge.bus" not in imports, "the CLI must never open a bus of its own"

    [st] = cli_ok("status")
    assert st["connected"] is True and st["on_bus"] >= 3 and st["entries"] >= st["on_bus"], st
    assert st["sessions"] <= st["entries"] and "dropped" in st, st
    import agent_bridge

    assert st["version"] == agent_bridge.__version__, st
    assert st["links"] == len(LINK_RULES), "the console loaded the rules file named by AGENT_BRIDGE_LINKS"
    assert st["auth"] == "off" and req("GET", "/api/state")[1]["auth"] == "off", "auth ships off"
    assert req("GET", "/api/state")[1]["links"] == {"rules": LINK_RULES, "error": None}
    assert req("GET", "/links.js")[0] == 200, "the page loads links.js"
    assert req("GET", "/api/state")[1]["version"] == {
        "package": agent_bridge.__version__,
        "native": _native.__version__,
    }
    addrs = {a["addr"] for a in cli_ok("agents")}
    assert {"admin", "bob-1"} <= addrs, addrs
    seen = []
    w = raw_client()
    w.on_message = lambda _c, _u, m: seen.append((m.topic, json.loads(m.payload)))
    raw_subscribe(w, "room/cli-room", "broadcast")
    presence("cli-mod-a1b2c3", topics=["room/cli-room"])
    claude, start, by, _ = fake_session(("cli-sub",))
    presence("cli-sub", topics=["room/cli-room"], pid=claude.pid, pid_start=start)
    assert wait_for(lambda: agent("cli-mod-a1b2c3") and agent("cli-sub"))
    assert cli_ok("say", "cli-room", "hello from the cli") == [{"ok": True, "result": "sent"}]
    cli_ok("broadcast", "cli broadcast")
    assert wait_for(
        lambda: (
            {(t, m["body"]) for t, m in seen}
            >= {("room/cli-room", "hello from the cli"), ("broadcast", "cli broadcast")}
        )
    )
    assert all(m["from"] == "admin" for _, m in seen)
    cli_ok("room-set", "cli-room", "--mode", "announce", "--rules", "be brief")
    cli_ok("mod", "add", "cli-room", "cli-mod-a1b2c3")
    cli_ok("mute", "cli-room", "cli-sub")
    [info] = cli_ok("room", "cli-room")
    assert info["mode"] == "announce" and info["moderators"] == ["cli-mod-a1b2c3"] and info["muted"] == ["cli-sub"], (
        info
    )
    assert info["who"] == ["cli-mod-a1b2c3", "cli-sub"] and info["members"] == 2, info
    cli_ok("unmute", "cli-room", "cli-sub")
    assert any(r["room"] == "cli-room" and r["mode"] == "announce" for r in cli_ok("rooms"))

    code, out, err = admin_cli("kill-room", "cli-room")
    assert code == 0 and "preview only: add --confirm cli-room" in err, err
    assert {t["preview"]["addr"]: t["preview"]["class"] for t in out} == {
        "cli-mod-a1b2c3": "unverifiable",
        "cli-sub": "subagent",
    }
    assert not dead(by["cli-sub"]), "a preview changes nothing"
    out = cli_ok("kill-room", "cli-room", "--confirm", "cli-room", "--only", "cli-sub")
    assert out[0]["target"]["addr"] == "cli-sub" and out[0]["target"]["result"].startswith(
        "subagent stopped: signalled"
    ), out
    assert out[-1]["result"].endswith("1 selected: 1 subagent"), out
    assert wait_for(lambda: dead(by["cli-sub"])) and claude.poll() is None
    code, out, err = admin_cli("stop-agent", "cli-mod-a1b2c3")
    assert code == 0 and out[0]["preview"]["class"] == "unverifiable" and "--confirm cli-mod-a1b2c3" in err
    out = cli_ok("stop-agent", "cli-mod-a1b2c3", "--confirm", "cli-mod-a1b2c3")
    assert out[-1]["result"] == "unverifiable: wiped the agent", out
    assert wait_for(lambda: not agent("cli-mod-a1b2c3"))

    kills = cli_ok("audit", "--action", "room/kill", "--since", "10m")
    assert (
        kills
        and all(e["action"] == "room/kill" for e in kills)
        and any(e["target"] == "cli-room:cli-sub" for e in kills)
    )
    assert cli_ok("audit", "--since", str(time.time() + 100)) == []
    assert cli_ok("audit", "--action", "kill-room", "--since", "10m") == kills, "command names alias the action"
    muted = cli_ok("audit", "--action", "mute", "--target", "cli-room:cli-sub")
    assert muted and {e["action"] for e in muted} == {"room/member"}, muted
    for bad, want in (
        (["--action", "nope"], "no audit action 'nope'"),
        (["--last", "0"], "must be a positive whole number"),
        (["--since", "-5"], "bad time '-5'"),
    ):
        code, _, err = admin_cli("audit", *bad)
        assert code == 1 and want in err, (bad, err)
    h = subprocess.run(
        [sys.executable, "-m", "agent_bridge.console.cli", "audit", "--help"], capture_output=True, text=True
    )
    assert h.returncode == 0 and "room/member" in h.stdout and "room:ops" in h.stdout, h.stdout
    [machine, *_] = cli_ok("capacity")
    assert machine["machine"]["cpus"] >= 1
    assert {"busy", "containers", "processes"} <= set(cli_ok("leftovers")[0])
    assert all(isinstance(r["members"], int) and len(r["who"]) == r["members"] for r in cli_ok("rooms"))
    code, text, _ = admin_cli("metrics")
    assert code == 0 and "agent_bridge_console_uptime_seconds" in text

    # One-line errors and a non-zero exit.
    code, out, err = admin_cli("say", "bad room", "x")
    assert code == 1 and out == [] and err.strip().startswith("bad room") and err.count("\n") == 1, err
    code, _, err = admin_cli("status", port=free_port())
    assert code == 1 and "no admin console on 127.0.0.1:" in err and "agent-bridge-console" in err, err
    code, _, err = admin_cli("status", home=os.path.join(TMP, "no-home"))
    assert code == 1 and "no admin token at" in err, err
    code, _, err = admin_cli("audit", "--since", "yesterday")
    assert code == 1 and "bad time" in err, err
    code, _, err = admin_cli("cleanup", "process", "12")
    assert code == 1 and "PID START" in err, err
    log = [json.loads(x) for x in open(os.path.join(DATA, "admin-audit.jsonl"))]
    assert any(e["action"] == "room/settings" and e["target"] == "room:cli-room" for e in log), (
        "CLI actions are audited"
    )
    w.disconnect()
    w.loop_stop()
    kill_tree(claude.pid)


def test_audits():
    log = [json.loads(x) for x in open(os.path.join(DATA, "admin-audit.jsonl"))]
    shown = req("GET", "/api/state")[1]["audit"]
    assert shown == log[-len(shown) :]
    for e in log:
        assert set(e) == {"ts", "who", "peer", "action", "target", "result"}, e
    want = [
        ("send", "room:ops", "sent"),
        ("broadcast", "broadcast", "sent"),
        ("signal", "cli-1", "sent SIGTERM to pid"),
        ("signal", "reuse-1", "refused: reuse-1 is dead"),
        ("restart/terminal", "cli-1", "opened a terminal"),
        ("restart/resume", "cli-1", "resuming"),
        ("ledger/release", "own-1/db lease", "released as own-1"),
        ("ledger/revoke", "own-1/db write for hold-1", "denied as own-1 (was granted)"),
    ]
    for action, target, result in want:
        assert any(
            e["action"] == action
            and e["who"] == "admin"
            and (e["target"] or "").startswith(target)
            and e["result"].startswith(result)
            for e in log
        ), (action, target, result)
    print("audit ok")


def test_mcp_version_from_presence():
    """The MCP server's version, from its presence ("mcp", 0.3.0 on), reaches the agent list and the admin CLI; any
    other value (presence is writable by any client) shows as none."""
    presence("mcpv-a1b2c3", session=str(uuid.uuid4()), mcp="0.3.0")
    presence("mcpv-d4e5f6", mcp="<b>0.3.0</b>")
    assert wait_for(lambda: agent("mcpv-a1b2c3") and agent("mcpv-d4e5f6"))
    assert agent("mcpv-a1b2c3")["mcp"] == "0.3.0" and agent("mcpv-d4e5f6")["mcp"] is None
    assert [a["mcp"] for a in cli_ok("agents") if a["addr"] == "mcpv-a1b2c3"] == ["0.3.0"]


def test_sessionless_agent_owns_no_process():
    """An agent with no session and no parent owns no Claude process, whatever pid its record carries (records written
    before 0.2.1 kept the registering shell's claude): the page shows no process or liveness, and Capacity skips it."""
    with open("/proc/self/stat") as f:
        start = int(f.read().rsplit(")", 1)[1].split()[19])
    presence("lone-a1b2c3", pid=os.getpid(), pid_start=start)
    assert wait_for(lambda: agent("lone-a1b2c3"))
    v = req("GET", "/api/agent?addr=lone-a1b2c3")[1]["agent"]
    assert v["pid"] is None and v["alive"] is None, v


def test_token_dir_tightened(monkeypatch, tmp_path):
    from agent_bridge.console import auth

    cfg = tmp_path / "agent-bridge"
    cfg.mkdir()
    os.chmod(cfg, 0o755)
    monkeypatch.setattr(auth, "CONFIG", str(cfg))
    monkeypatch.setattr(auth, "TOKEN_FILE", str(cfg / "admin-token"))
    assert auth.load_token()
    assert stat.S_IMODE(os.stat(cfg).st_mode) == 0o700, "an existing token directory is tightened on start"
    assert stat.S_IMODE(os.stat(cfg / "admin-token").st_mode) == 0o600


def test_dropped_counter(monkeypatch):
    """mosquitto's dropped-publish count reaches the page as it changes, and only then."""
    from agent_bridge.console import admin, events

    pushed = []
    monkeypatch.setattr(events, "push", pushed.append)
    monkeypatch.setattr(admin, "broker", {})
    assert admin.dropped() is None
    for text in ("3", "3", "5"):
        admin._dispatch("sys", admin.DROPPED, text)
    assert admin.dropped() == 5 and pushed == [{"kind": "broker", "dropped": 3}, {"kind": "broker", "dropped": 5}]


def test_leftovers_skip_a_running_stack(monkeypatch):
    """A temp-log service whose broker is up and is not a test broker is a stack in use, not a leftover."""
    from agent_bridge.console import leaks, processes

    procs = {4242: {"uid": os.getuid(), "comm": "agent-bridge-hi", "argv": ["/x/agent-bridge-historyd"], "ppid": 1}}
    procs[4242] |= {"start": 7, "rss": 1}
    env = {"AGENT_BRIDGE_LOG": os.path.join(tempfile.gettempdir(), "qa", "history.jsonl"), "AGENT_BRIDGE_PORT": "18999"}
    up = {"v": True}
    monkeypatch.setattr(processes, "lineage", lambda pid=None: set())
    monkeypatch.setattr(processes, "session_names", lambda: set())
    monkeypatch.setattr(leaks, "_environ", lambda pid: env)
    monkeypatch.setattr(leaks, "_listening", lambda port: up["v"])
    assert leaks.orphans(procs, {}, frozenset()) == [], "its broker is up and is no test broker"
    assert [o["pid"] for o in leaks.orphans(procs, {}, frozenset({18999}))] == [4242], "its broker is a test leftover"
    up["v"] = False
    assert [o["pid"] for o in leaks.orphans(procs, {}, frozenset())] == [4242], "its broker is gone"


def test_ledger_no_reply_wording(monkeypatch):
    """A release or deny whose reply never came may still have been applied, so the console says so; a read does not."""
    from agent_bridge.console import admin
    from agent_bridge.errors import LedgerError

    class Lost:
        def ledger(self, op, as_, **fields):
            raise LedgerError({"ok": False, "error": "no reply from ledgerd within 5s, is it running?"})

    monkeypatch.setitem(admin.held, "bus", Lost())
    for op, applied in (("release", True), ("deny", True), ("dump", False)):
        with pytest.raises(admin.Refused) as e:
            admin.ledger_call(op, "admin")
        assert str(e.value).startswith("ledger: no reply from ledgerd within 5s"), e.value
        assert ("it may still have been applied, check the ledger view" in str(e.value)) == applied, (op, e.value)


# A loose backstop against runaway rendering only, never the proof of a fix: the slowest large case takes about 140 ms
# locally and 207 ms on a shared CI runner, and the old amplification took 0.9 s, so time can't tell a bug from a slow
# machine. The exact, machine-independent guards are the counts: cells built, lines scanned, blocks made.
MARKUP_BACKSTOP_MS = 5000
MARKUP_JS = """
const M = require(process.argv[1]);
// A stub document: elements record their tag, class, children, text and style; setting innerHTML throws.
const node = tag => {
  const n = {tag, className: "", kids: [], style: {}, _text: null};
  Object.defineProperty(n, "textContent", {set(v) { n._text = String(v); }, get() { return n._text; }});
  Object.defineProperty(n, "innerHTML", {set() { throw new Error("innerHTML used"); }});
  n.append = (...k) => n.kids.push(...k);
  return n;
};
const doc = {createElement: node, createTextNode: t => ({tag: "#text", text: t})};
const tree = n => n.tag === "#text" ? ["#text", n.text]
  : [n.tag, n.className, n._text, n.style.textAlign || "", n.kids.map(tree)];
const out = {};
for (const [name, text] of Object.entries(JSON.parse(require("fs").readFileSync(0, "utf8")))) {
  const root = node("div"), t0 = process.hrtime.bigint();
  M.render(doc, root, text, (p, t) => p.append(doc.createTextNode(t)));
  const ms = Number(process.hrtime.bigint() - t0) / 1e6;
  out[name] = {ms, scanned: M.stats.scanned, lines: text.split("\\n").length, tree: root.kids.map(tree)};
}
process.stdout.write(JSON.stringify(out));
"""


def markup(**cases):
    """markup.js's rendering of each case under node: {ms, scanned, lines, tree}, the tree as [tag, class, text, align,
    children], scanned the lines its look-ahead examined."""
    js = os.path.join(os.path.dirname(config.__file__), "console", "static", "markup.js")
    p = subprocess.run(
        ["node", "-e", MARKUP_JS, js], input=json.dumps(cases), capture_output=True, text=True, timeout=30
    )
    assert p.returncode == 0, p.stderr
    return json.loads(p.stdout)


def trees(**cases):
    return {name: r["tree"] for name, r in markup(**cases).items()}


@pytest.mark.skipif(not shutil.which("node"), reason="needs node to run the page's markup.js")
def test_message_markup():
    """Markdown pipe tables render as <table> and ``` fences as <pre>, built with textContent only: message text
    never becomes markup, and anything malformed stays plain text."""
    got = trees(
        table="before\n| name | state |\n|---|:-:|\n| <script>alert(1)</script> | a\\|b |\n| one |\nafter",
        nosep="| a | b |\n| c | d |",
        badsep="| a | b |\n|---|\n| c | d |",
        fence="intro\n```\n| x | y |\n<b>bold</b>\n```\nend",
        unclosed="```\nnot code\n| a | b |",
    )
    [before, wrap, after] = got["table"]
    assert before == ["#text", "before"] and after == ["#text", "after"], got["table"]
    assert wrap[:2] == ["div", "mdtable"]
    [table] = wrap[4]
    [thead, tbody] = table[4]
    assert [(c[0], c[2], c[3]) for c in thead[4][0][4]] == [("th", "name", ""), ("th", "state", "center")]
    assert {c[1] for c in thead[4][0][4]} == {"nw"}, "short cells never wrap"
    assert [c[1] for c in tbody[4][0][4]] == ["", "nw"], "a 25-character cell may wrap, a 3-character one not"
    rows = [[(c[0], c[2]) for c in tr[4]] for tr in tbody[4]]
    assert rows == [[("td", "<script>alert(1)</script>"), ("td", "a|b")], [("td", "one")]], "short rows unpadded"
    assert got["nosep"] == [["#text", "| a | b |\n| c | d |"]], "no separator: plain text"
    assert got["badsep"] == [["#text", "| a | b |\n|---|\n| c | d |"]], "a separator of the wrong width: plain text"
    assert got["fence"] == [
        ["#text", "intro"],
        ["pre", "out code", "| x | y |\n<b>bold</b>", "", []],
        ["#text", "end"],
    ], got["fence"]
    assert got["unclosed"] == [["#text", "```\nnot code\n| a | b |"]], "an unclosed fence stays plain text"
    # Bounded work: a table over 50 columns or 500 rows stays plain text, and unclosed fences are scanned once.
    row = lambda n: "|" + " x |" * n  # noqa: E731
    sep = lambda n: "|" + "---|" * n  # noqa: E731
    big = markup(
        cols50="\n".join([row(50), sep(50), row(50)]),
        cols51="\n".join([row(51), sep(51), row(51)]),
        rows500="\n".join([row(1), sep(1), *[row(1)] * 500]),
        rows501="\n".join([row(1), sep(1), *[row(1)] * 501]),
        # bridge-core's attack: a 5000-column header, its separator, then 22000 one-pipe rows, in one 64 KiB body.
        amplify="\n".join(["|" * 5001, "|" + "-|" * 5000, *["|"] * 22000]),
        fences="```a\n" * 13000,  # openers that a lone ``` never closes, about 64 KiB
        closed="```\nx\n```\n" * 5000,  # many closed fences: each closer search starts at its opener
        tiny="```\n```\n" * 8000,  # 8000 empty fences in about 64 KiB: at most 200 blocks, then one text run
        # bridge-core's padding case: 54 tables (a 50-column header, its separator, 500 one-pipe rows), each apart.
        padded="\nx\n".join(["\n".join(["|" + "a|" * 50, "|" + "-|" * 50, *["|"] * 500])] * 54),
    )
    assert big["cols50"]["tree"][0][:2] == ["div", "mdtable"] and big["rows500"]["tree"][0][:2] == ["div", "mdtable"]
    for name, r in big.items():
        assert r["scanned"] <= r["lines"], f"{name}: each line is looked ahead at most once ({r['scanned']} scanned)"
        # ceiling: MARKUP_BACKSTOP_MS, a runaway guard only; the counts above are the real checks
        assert r["ms"] < MARKUP_BACKSTOP_MS, (name, r["ms"])
    for name in ("cols51", "rows501", "amplify", "fences"):
        assert [n[0] for n in big[name]["tree"]] == ["#text"], f"{name} stays plain text"

    def count(n):
        return (n[0] in ("th", "td")) + sum(count(k) for k in (n[4] if n[0] != "#text" else []))

    tables = [n for n in big["padded"]["tree"] if n[:2] == ["div", "mdtable"]]
    assert len(tables) == 54, f"each of the 54 tables renders ({len(tables)})"
    cells_made = sum(count(n) for n in big["padded"]["tree"])
    assert cells_made <= 32 * 1024, f"rows are never padded ({cells_made} cells)"
    for name in ("closed", "tiny"):
        kinds = [n[0] for n in big[name]["tree"]]
        assert kinds == ["pre"] * 200 + ["#text"], (name, len(kinds))
    assert len("\n".join(["|" * 5001, "|" + "-|" * 5000, *["|"] * 22000]).encode()) <= 65536
    static = os.path.join(os.path.dirname(config.__file__), "console", "static")
    with open(os.path.join(static, "app.js")) as f:
        assert 'button("Refresh"' not in f.read(), "views refresh themselves (live updates), no Refresh buttons"
    for name in ("markup.js", "app.js"):
        with open(os.path.join(static, name)) as f:
            used = re.findall(r"\.innerHTML\b|\.outerHTML\b|insertAdjacentHTML|document\.write", f.read())
            assert not used, f"{name} must build markup with textContent only, found {used}"


LINK_RULES = [
    {"name": "mr", "pattern": "!([0-9]+)", "url": "https://git.example.com/g/p/-/merge_requests/{1}"},
    {"name": "issue", "pattern": "([A-Z][A-Z0-9_]*-[A-Z0-9]+)", "url": "https://issues.example.com/issues/?q={1}"},
]
LINKS_JS = """
const L = require(process.argv[1]), M = require(process.argv[2]);
const node = tag => {
  const n = {tag, className: "", kids: [], _text: null};
  Object.defineProperty(n, "textContent", {set(v) { n._text = String(v); }, get() { return n._text; }});
  Object.defineProperty(n, "innerHTML", {set() { throw new Error("innerHTML used"); }});
  n.append = (...k) => n.kids.push(...k);
  return n;
};
const doc = {createElement: node, createTextNode: t => ({tag: "#text", text: t})};
const tree = n => n.tag === "#text" ? ["#text", n.text]
  : [n.tag, n.className, n._text, n.href || "", n.rel || "", n.target || "", n.kids.map(tree)];
const q = JSON.parse(require("fs").readFileSync(0, "utf8")), out = {};
// Each pattern as the page compiles it, against every token: the groups, or null.
if (q.slow) {
  const res = q.patterns.map(p => new RegExp("^(?:" + p + ")$")), t0 = process.hrtime.bigint();
  for (const re of res) for (const w of q.slow) re.exec(w);
  out.slow_ms = Number(process.hrtime.bigint() - t0) / 1e6;
}
out.match = q.patterns.map(p => q.tokens.map(t => {
  const m = new RegExp("^(?:" + p + ")$").exec(t);
  return m && Array.from(m).slice(1).map(g => g === undefined ? null : g);
}));
const rules = L.compile(q.rules);
out.compiled = rules.map(r => r.name);
out.render = q.cases.map(t => {
  const root = node("div");
  L.render(doc, root, t, rules, () => {});
  return root.kids.map(tree);
});
const cell = (p, t) => L.render(doc, p, t, rules, () => {});
const root = node("div");
M.render(doc, root, q.table, (p, t) => p.append(doc.createTextNode(t)), cell);
out.table = root.kids.map(tree);
process.stdout.write(JSON.stringify(out));
"""


def links_js(**q):
    static = os.path.join(os.path.dirname(config.__file__), "console", "static")
    p = subprocess.run(
        ["node", "-e", LINKS_JS, os.path.join(static, "links.js"), os.path.join(static, "markup.js")],
        input=json.dumps({"patterns": [], "tokens": [], "rules": [], "cases": [], "table": "", **q}),
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert p.returncode == 0, p.stderr
    return json.loads(p.stdout)


def test_link_rules():
    """console-links.json: only a regex subset that means the same in Python and JavaScript, in a bounded shape, and
    URLs whose scheme and host no message text can reach. A bad rule refuses the whole file, with the reason."""
    from agent_bridge.console import links

    good = [
        "!([0-9]+)",
        "([A-Z][A-Z0-9_]*-[A-Z0-9]+)",
        "(?:SENTRY|APP)-([0-9A-Z]+)",
        "([a-f0-9]{7,40})",
        r"#(\d+)",
        r"(\w+)/(\w+)!(\d+)",
        r"([\-\w]+)\.(?:py|rs)",
        r"([^\s/@]+)@(v?[0-9.]+)",
        "([A-Z]+-[0-9A-Z]+)",
        r"(\w{3})-(\d{4})(-[a-z]+)?",
        r"(?:x|[a-z]+)-(\d+)",
        r"([a-z]+-[a-z-]+)",
    ]
    assert [links.check_pattern(p) for p in good] == [1, 1, 1, 1, 1, 3, 1, 2, 1, 3, 1, 1]
    follow = "must be followed by one plain character it cannot match"
    for p, why in [
        # Shapes a crafted 200-character word could make slow: adjacent or unseparated repeats, many optional parts,
        # repeated groups, and more than one group of alternatives.
        (r"[a-z]+[a-z]+[a-z]+[a-z]+[a-z]+-(\d+)", follow),
        ("[a-z]{1,200}" * 5 + r"-(\d+)", follow),
        (r"(\w*\w*)", follow),
        ("([a-z]+[a-z0-9]+)", follow),
        ("([a-z]+[0-9]{3}[a-z]+-)", follow),  # an exact count does not separate
        (r"([.\w]+\.x)", follow),  # the class matches the ".", so it does not separate
        (r"(.+)-(\d+)", follow),
        ("(?:[a-z]+|x)[a-z]+(y)", follow),  # a repeat ending a branch waits after the group
        ("(a+|b)c+(d)", follow),
        (r"[a-z]?[a-z]?[a-z]?[a-z]?[a-z]{4}-(\d+)", "at most 3 optional parts"),  # 2^n in V8 with a class
        ("(a?a?a?a?aaaa)", "at most 3 optional parts"),  # and in Python's engine with literals
        ("(?:a|a)(?:b|b)(x)", "only one group may contain |"),
        ("(a+)+", "never repeated"),
        ("(?:ab)+(c)", "never repeated"),
        ("(a|b)+", "never repeated"),
        ("((a+)b){2}", "never repeated"),
        (r"(a)\1", "escape"),
        (r"(\p{L})", "escape"),
        ("(?=a)(b)", "only ( and (?:"),
        ("(?P<x>a)", "only ( and (?:"),
        ("(?i)(a)", "only ( and (?:"),
        ("^(a)$", "no ^ or $"),
        ("abc", "1 to 3 capture groups"),
        ("(a)(b)(c)(d)", "1 to 3 capture groups"),
        ("(a", "unclosed ("),
        ("a)(b", "unbalanced )"),
        ("([[:alpha:]])", "[ inside a class"),
        ("([]a)", "may not be empty"),
        ("(a{2,1})", "quantifier"),
        ("(a**)", "something to repeat"),
        ("(a}", "must be escaped"),
        ("(a b)", "printable ASCII"),
        ("(" + "a" * 200 + ")", "1 to 200"),
        ("([z-a])", "pattern:"),
    ]:
        with pytest.raises(links.Bad, match=re.escape(why)):
            links.check_pattern(p)
    links.check_url("https://git.example.com/g/p/-/merge_requests/{1}?x={1}#{1}", 1)
    for url, why in [
        ("javascript:alert({1})", "http(s)://host"),
        ("https://{1}.example.com/", "http(s)://host"),
        ("https://git.example.com{1}", "http(s)://host"),
        ("http://git.example.com/a b", "http(s)://host"),
        ("https://git.example.com/{4}", "only braces"),
        ("https://git.example.com/{x}", "only braces"),
        ("https://git.example.com/{2}", "past the pattern"),
        ("https://git.exämple.com/{1}", "ASCII"),
    ]:
        with pytest.raises(links.Bad, match=re.escape(why)):
            links.check_url(url, 1)
    assert links.check(LINK_RULES) == LINK_RULES
    for rules, why in [
        ({"name": "x"}, "JSON list"),
        ([LINK_RULES[0]] * 21, "at most 20"),
        ([{**LINK_RULES[0], "extra": 1}], "rule 1: each rule is"),
        ([LINK_RULES[0], {**LINK_RULES[1], "name": "Bad Name"}], "rule 2: name"),
        ([{**LINK_RULES[0], "pattern": "(a+)+"}], "rule 1: a group may only be optional"),
    ]:
        with pytest.raises(links.Bad, match=re.escape(why)):
            links.check(rules)

    # Every accepted pattern matches exactly the same tokens, with the same groups, in both engines.
    tokens = ["!1432", "!12a", "APP-4SV", "SENTRY-12", "SENTRYX-1", "deadbee1", "#77", "a/b!3", "x.py", "a.b.rs",
              "pkg@v1.2", "é", "#١٢", "!", "", "_/_!0", "A-", "!0123456789"]  # fmt: skip
    js = links_js(patterns=good, tokens=tokens)["match"]
    py = [[(m.groups() if (m := re.fullmatch(f"(?:{p})", t, re.ASCII)) else None) for t in tokens] for p in good]
    assert js == [[list(g) if g is not None else None for g in row] for row in py], (js, py)
    assert any(g for row in py for g in row), "the samples exercise matches, not only misses"

    # A loose backstop against runaway matching only, never the proof (the shape rules above are): every accepted
    # pattern against 2000 crafted 200-character words, each a run of one character with no way to finish the match.
    # A refused shape takes seconds to minutes per word; these take milliseconds in all.
    words = [c * 199 + "~" for c in "aA0_-./@!#xZ9v"] + [(a + b) * 100 for a, b in ("a-", "A-", "a1", "!1", "@v", "x.")]
    slow = links_js(patterns=good, slow=(words * 100)[:2000])["slow_ms"]
    assert slow < MARKUP_BACKSTOP_MS, slow


def test_link_rendering():
    """Links from text only: an href stays on its template's origin whatever the token holds, nothing but http(s)
    is ever linked, hashes and paths become copy spans, and long tokens or huge bodies stay bounded."""
    hostile_rule = {"name": "raw", "pattern": "!([^\\s]+)", "url": "https://git.example.com/mr/{1}"}
    out = links_js(
        rules=[LINK_RULES[1], hostile_rule, {"name": "js", "pattern": "x(.)", "url": "javascript:alert({1})"}],
        cases=[
            "see !1432, and deadbeef12 at ~/src/x.py.",
            "!//evil.com !@evil.com:80 !..%2F../x?y=1#z !.. !.",
            "xy javascript:alert(1) (APP-4SV) 1234567 decade /",
            "!" + "1" * 200,
            "!1 " * 2500,
        ],
        table="| id |\n|---|\n| APP-7 |",
    )
    assert out["compiled"] == ["issue", "raw", "js"], "a javascript: template compiles but never yields a link"
    [first, hostile, plain, long, many] = out["render"]
    assert first == [
        ["#text", "see "],
        ["a", "autolink", "!1432", "https://git.example.com/mr/1432", "noopener noreferrer", "_blank", []],
        ["#text", ", and "],
        ["span", "copy", "deadbeef12", "", "", "", []],
        ["#text", " at "],
        ["span", "copy", "~/src/x.py", "", "", "", []],
        ["#text", "."],
    ], first
    hrefs = [n[3] for n in hostile if n[0] == "a"]
    assert hostile[-1] == ["#text", " !.. !."], "a . or .. capture links nothing"

    assert len(hrefs) == 3 and all(h.startswith("https://git.example.com/mr/") for h in hrefs), hostile
    assert "%2F%2Fevil.com" in hrefs[0] and "%40evil.com%3A80" in hrefs[1] and "%3Fy%3D1%23z" in hrefs[2], hrefs
    assert [n[0] for n in plain] == ["#text", "a", "#text"], "only APP-4SV links; no javascript:, number or word"
    assert plain[1][3] == "https://issues.example.com/issues/?q=APP-4SV" and plain[1][2] == "APP-4SV", plain
    assert long == [["#text", "!" + "1" * 200]], "a token over 200 characters is never matched"
    assert sum(n[0] == "a" for n in many) == 2000, "at most 2000 tokens are matched per text run"
    cell = out["table"][0][6][0][6][1][6][0][6][0]  # div > table > tbody > tr > td
    assert cell[0] == "td" and cell[6][0][:4] == [
        "a",
        "autolink",
        "APP-7",
        "https://issues.example.com/issues/?q=APP-7",
    ]


def test_native_only_imports():
    """The console and the MCP server run on the native core: importing them loads no paho and none of the modules the
    cutover deletes (the Python bus, CLI, relay, hooks, ledger and history), so those go without touching either. What
    stays besides _native: config, errors, host and the claude adapter, protocol and a slimmed validation."""
    banned = (
        "paho",
        "agent_bridge.__main__",
        "agent_bridge.broker",
        "agent_bridge.bus",
        "agent_bridge.cli",
        "agent_bridge.identity",
        "agent_bridge.presence",
        "agent_bridge.relay",
        "agent_bridge.rooms",
        "agent_bridge.ledger",
        "agent_bridge.history",
        "agent_bridge.claude.hooks",
    )
    code = (
        "import sys, agent_bridge.console.server, agent_bridge.console.cli, agent_bridge.mcp_server\n"
        f"print(sorted(m for m in sys.modules if any(m == b or m.startswith(b + '.') for b in {banned!r})))"
    )
    p = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert p.stdout.strip() == "[]", p.stdout


def test_console_never_crashed():
    with open(os.path.join(TMP, "monitor.err")) as f:
        err = f.read()
    assert "Traceback" not in err, err
