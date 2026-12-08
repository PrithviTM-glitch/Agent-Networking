"""agent_bridge.render: the console page's message markup for terminals. segments() must split every body exactly as
markup.js's blocks() does (run under node on the same cases), and no control character from a body may ever reach
the terminal."""

import json
import os
import shutil
import subprocess
import time

import pytest

from agent_bridge import config, render

row = lambda n: "|" + " x |" * n  # noqa: E731
sep = lambda n: "|" + "---|" * n  # noqa: E731
CASES = {
    "table": "before\n| name | state |\n|---|:-:|\n| <script>alert(1)</script> | a\\|b |\n| one |\nafter",
    "aligns": "| l | c | r | n |\n|:--|:-:|--:|---|\n| 1 | 2 | 3 | 4 |",
    "nosep": "| a | b |\n| c | d |",
    "badsep": "| a | b |\n|---|\n| c | d |",
    "fence": "intro\n```\n| x | y |\n<b>bold</b>\n```\nend",
    "indented_fence": "  ```py\nx = 1\n   ```   \ny",
    "unclosed": "```\nnot code\n| a | b |",
    "unclosed_then_closed": "```a\nx\n```b\n```\ny",
    "empty": "",
    "trailing_newline": "a\n",
    "table_at_end": "| a |\n|-|",
    "escaped_edge": "| a \\| |\n|---|\n| b\\| |",
    "cols50": "\n".join([row(50), sep(50), row(50)]),
    "cols51": "\n".join([row(51), sep(51), row(51)]),
    "rows500": "\n".join([row(1), sep(1), *[row(1)] * 500]),
    "rows501": "\n".join([row(1), sep(1), *[row(1)] * 501]),
    "fences": "```a\n" * 3000,
    "tiny": "```\n```\n" * 300,
    "padded": "\nx\n".join(["\n".join(["|" + "a|" * 50, "|" + "-|" * 50, *["|"] * 50])] * 6),
}

BLOCKS_JS = """
const Markup = require(process.argv[1]);
let input = "";
process.stdin.on("data", d => (input += d)).on("end", () => {
  const cases = JSON.parse(input), out = {};
  for (const [name, body] of Object.entries(cases)) out[name] = Markup.blocks(body);
  process.stdout.write(JSON.stringify(out));
});
"""


@pytest.mark.skipif(not shutil.which("node"), reason="needs node to run the page's markup.js")
def test_segments_match_markup_js():
    js = os.path.join(os.path.dirname(config.__file__), "console", "static", "markup.js")
    p = subprocess.run(
        ["node", "-e", BLOCKS_JS, js], input=json.dumps(CASES), capture_output=True, text=True, timeout=60
    )
    assert p.returncode == 0, p.stderr
    want = json.loads(p.stdout)
    for name, body in CASES.items():
        assert render.segments(body) == want[name], name


def test_segments_are_bounded():
    t = time.monotonic()
    for name in ("cols51", "rows501", "fences"):
        assert [s["kind"] for s in render.segments(CASES[name])] == ["text"], name
    assert [s["kind"] for s in render.segments(CASES["tiny"])] == ["code"] * 200 + ["text"]
    # ceiling: 5 s, a runaway guard only (quadratic rescans would take minutes); the kinds above are the real checks
    assert time.monotonic() - t < 5


def test_no_control_character_reaches_the_terminal():
    evil = "hi\x1b]0;owned\x07 \x1b[2J\x9b31m\x00 @bob\x1b[1m ```"
    msg = {"body": f"{evil}\n```\n{evil}\n```\n| a |\n|---|\n| {evil} |", "topic": "room/r", "mentions": ["bob"]}
    plain = render.text(msg, style="plain")
    assert not any(ord(c) < 32 and c not in "\n\t" or 0x7F <= ord(c) < 0xA0 for c in plain), plain
    assert "\\x1b]0;owned\\x07" in plain and "\\x9b" in plain and "\\x00" in plain
    ansi = render.text(msg, style="ansi")
    # every ESC in ANSI output is one render added: SGR colour, reset, or nothing else (no OSC from the body)
    escapes = [ansi[i : i + 2] for i, c in enumerate(ansi) if c == "\x1b"]
    assert set(escapes) <= {"\x1b["}, escapes
    assert "\x1b]0" not in ansi and "\x07" not in ansi


def test_mentions_only_when_resolved():
    m = {"body": "@bob and @eve and @all, mail a@b", "topic": "room/r", "mentions": ["bob-1"]}
    kinds = [(s["kind"], s["text"]) for s in render.spans(m, names={"bob-1": "bob"})]
    assert ("mention", "@bob") in kinds and ("mention", "@all") in kinds
    assert ("mention", "@eve") not in kinds and ("mention", "@b") not in kinds, kinds
    assert [s["me"] for s in render.spans(m, me="bob-1", names={"bob-1": "bob"}) if s["kind"] == "mention"] == [
        True,
        False,
    ]
    dm = {"body": "@bob hi", "topic": "inbox/x-1", "mentions": ["bob"]}
    assert all(s["kind"] == "text" for s in render.spans(dm)), "a DM shows no mentions, as on the page"


def test_links_keep_the_rules_origin():
    rules = render.compile_rules(
        [
            {"name": "mr", "pattern": r"!(\d+)", "url": "https://gitlab.example/p/-/merge_requests/{1}"},
            {"name": "path", "pattern": r"see:(.+)", "url": "https://docs.example/{1}"},
            {"name": "broken", "pattern": r"(", "url": "https://x.example/{1}"},
            {"name": "ftp", "pattern": r"f(\d)", "url": "ftp://x.example/{1}"},
        ]
    )
    assert [r["name"] for r in rules] == ["mr", "path"], "a rule that doesn't compile or isn't http(s) is dropped"
    got = render.spans({"body": "(!42), see:.. see:a/b f1"}, rules)
    links = [(s["text"], s["href"]) for s in got if s["kind"] == "link"]
    assert links == [
        ("!42", "https://gitlab.example/p/-/merge_requests/42"),
        ("see:a/b", "https://docs.example/a%2Fb"),
    ], links
    assert "".join(s["text"] for s in got) == "(!42), see:.. see:a/b f1", "nothing is lost around links"
    ansi = render.text({"body": "!42"}, rules=rules)
    assert "\x1b]8;;https://gitlab.example/p/-/merge_requests/42\x1b\\" in ansi


def test_plain_layout():
    msg = {"body": "Status:\n| MR | state |\n|---|--:|\n| !1 | merged |\n| !200 | open |\n```\nx = 1\n```"}
    assert render.text(msg, style="plain") == "Status:\nMR     state\n!1    merged\n!200    open\n    x = 1"
