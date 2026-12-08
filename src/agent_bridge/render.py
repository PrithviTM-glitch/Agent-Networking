"""Message markup for terminals: the console page's rendering (console/static/markup.js, links.js and app.js's
mentions) as data and as plain or ANSI text, for terminal clients such as CommandCenterTUI.

segments() splits a body exactly as markup.js's blocks() does (tests/test_render.py runs both on the same cases):
``` fenced blocks, Markdown pipe tables (header, |---| separator) and plain text, with the same caps. spans() splits a
text run into mentions (only those the bus resolved, as the page shows them), links (the console's auto-link rules,
console-links.json) and plain text. text() renders a whole message for a terminal.

Message bodies are untrusted: every control character is shown as a visible escape (\\x1b, \\x07 ...) before anything
is written, so a body can never move the cursor, retitle the window or forge a hyperlink. This is the terminal's
equivalent of the page building everything with textContent.
"""

import re
import unicodedata
from urllib.parse import quote, urlsplit

FENCE = re.compile(r"^\s*```")
SEP_CELL = re.compile(r"^:?-+:?$")
MAX_COLS = 50
MAX_ROWS = 500
MAX_BLOCKS = 200
TOKEN_MAX = 200
MAX_TOKENS = 2000
LEAD = re.compile(r"^[(\[{\"'<]+")
TRAIL = re.compile(r"[)\]}\"'>.,;:!?]+$")
MENTION = re.compile(r"(^|\s)@([A-Za-z0-9_-]+)")
# JavaScript's \s (ECMAScript WhiteSpace and LineTerminator), so tokens split where links.js splits them
WS = re.compile(r"([\t\n\v\f\r    -     　﻿]+)")

ANSI = {"code": "\x1b[36m", "mention": "\x1b[1;33m", "me": "\x1b[1;7;33m", "link": "\x1b[4;34m", "head": "\x1b[1m"}
RESET = "\x1b[0m"


def visible(text):
    """text with every control character but newline and tab shown as an escape, so it cannot drive the terminal."""
    out = []
    for ch in text:
        if ch in "\n\t" or unicodedata.category(ch) != "Cc":
            out.append(ch)
        else:
            out.append(f"\\x{ord(ch):02x}" if ord(ch) < 0x100 else f"\\u{ord(ch):04x}")
    return "".join(out)


def cells(line):
    """A table row's cells: outer pipes dropped, split on unescaped |, a \\| kept as a literal |."""
    s = line.strip()
    if s.startswith("|"):
        s = s[1:]
    if s.endswith("|") and not s.endswith("\\|"):
        s = s[:-1]
    out, cur, i = [], "", 0
    while i < len(s):
        if s[i] == "\\" and s[i + 1 : i + 2] == "|":
            cur += "|"
            i += 1
        elif s[i] == "|":
            out.append(cur.strip())
            cur = ""
        else:
            cur += s[i]
        i += 1
    out.append(cur.strip())
    return out


def _alignment(sep, n):
    a = cells(sep)
    if len(a) != n or not all(SEP_CELL.match(c) for c in a):
        return None

    def side(c):
        if c.startswith(":") and c.endswith(":"):
            return "center"
        return "right" if c.endswith(":") else "left" if c.startswith(":") else ""

    return [side(c) for c in a]


def segments(body):
    """The body as segments: {"kind": "text", "text"}, {"kind": "code", "text"} or
    {"kind": "table", "head", "align", "rows"}, exactly as markup.js's blocks()."""
    lines, out, plain = str(body).split("\n"), [], []

    def flush():
        if plain:
            out.append({"kind": "text", "text": "\n".join(plain)})
            plain.clear()

    closers, made, i = True, 0, 0
    while i < len(lines):
        if made == MAX_BLOCKS:
            plain.extend(lines[i:])
            break
        line = lines[i]
        if closers and FENCE.match(line):
            end = next((j for j in range(i + 1, len(lines)) if lines[j].strip() == "```"), -1)
            if end < 0:
                closers = False
            if end > i:
                flush()
                out.append({"kind": "code", "text": "\n".join(lines[i + 1 : end])})
                made += 1
                i = end + 1
                continue
        elif line.strip().startswith("|") and i + 1 < len(lines):
            head = cells(line)
            align = len(head) <= MAX_COLS and _alignment(lines[i + 1], len(head))
            if align:
                j = i + 2
                while j < len(lines) and lines[j].strip().startswith("|"):
                    j += 1
                if j - i - 2 <= MAX_ROWS:
                    flush()
                    out.append(
                        {"kind": "table", "head": head, "align": align, "rows": [cells(x) for x in lines[i + 2 : j]]}
                    )
                    made += 1
                    i = j
                    continue
                plain.extend(lines[i:j])
                i = j
                continue
        plain.append(line)
        i += 1
    flush()
    return out


def _origin(url):
    try:
        u = urlsplit(re.sub(r"\{[1-3]\}", "", url))
    except ValueError:
        return None
    return f"{u.scheme}://{u.netloc}" if u.scheme in ("http", "https") and u.netloc else None


def compile_rules(rules):
    """The console's auto-link rules (links.current, {"name", "pattern", "url"} each), compiled once and anchored; a
    rule whose pattern or url doesn't compile is dropped, as links.js drops it."""
    out = []
    for r in rules or []:
        at = _origin(r.get("url", ""))
        try:
            pat = re.compile(f"(?:{r['pattern']})")
        except (re.error, KeyError, TypeError):
            continue
        if at:
            out.append({"name": r.get("name", ""), "re": pat, "url": r["url"], "origin": at})
    return out


def href(rule, token):
    """The link a compiled rule makes of token, or None: captures percent-encoded (as encodeURIComponent), never "."
    or "..", and the result must stay http(s) on the rule's own origin."""
    m = rule["re"].fullmatch(token)
    if not m:
        return None
    groups = [m.group(n) if n <= (rule["re"].groups or 0) else None for n in (1, 2, 3)]
    if any(g in (".", "..") for g in groups):
        return None
    url = re.sub(r"\{([1-3])\}", lambda x: quote(groups[int(x[1]) - 1] or "", safe="-_.!~*'()"), rule["url"])
    return url if _origin(url) == rule["origin"] else None


def _links(text, rules):
    out, plain, seen = [], "", 0

    def flush():
        nonlocal plain
        if plain:
            out.append({"kind": "text", "text": plain})
        plain = ""

    for part in WS.split(text):
        if not part:
            continue
        if WS.fullmatch(part) or len(part) > TOKEN_MAX:
            plain += part
            continue
        seen += 1
        if seen > MAX_TOKENS:
            plain += part
            continue
        lead = (LEAD.match(part) or [""])[0]
        rest = part[len(lead) :]
        trail_m = TRAIL.search(rest)
        trail = trail_m[0] if trail_m else ""
        core = rest[: len(rest) - len(trail)]
        link = next((h for r in rules if core and (h := href(r, core))), None)
        if not link:
            plain += part
            continue
        plain += lead
        flush()
        out.append({"kind": "link", "text": core, "href": link})
        plain += trail
    flush()
    return out


def spans(msg, rules=(), me=None, names=None):
    """A text run's spans: {"kind": "text" | "mention" | "link", "text", ...}. msg is the message dict (its body may be
    replaced by a run); a mention is marked only when the bus resolved it (msg["mentions"], an address or, via names
    {addr: name}, an agent's name, or @all in a room), with "me": True when it names me. rules: compile_rules()
    output."""
    text = msg.get("text", msg.get("body", ""))
    topic = msg.get("topic", "")
    resolved = msg.get("mentions") or []
    names = names or {}

    def mentioned(word):
        if word == "all":
            return topic.startswith("room/")
        return word in resolved or any(names.get(a) == word for a in resolved)

    if not topic.startswith("room/") or "@" not in text:
        return _links(text, rules)
    out, last = [], 0
    for x in MENTION.finditer(text):
        at, word = x.start() + len(x[1]), x[2]
        if not mentioned(word):
            continue
        out += _links(text[last:at], rules)
        mine = me is not None and (word == me or (me in resolved and names.get(me) == word))
        out.append({"kind": "mention", "text": "@" + word, "me": mine})
        last = at + len(word) + 1
    return out + _links(text[last:], rules)


def _pad(s, width, align):
    gap = width - len(s)
    if align == "right":
        return " " * gap + s
    if align == "center":
        return " " * (gap // 2) + s + " " * (gap - gap // 2)
    return s + " " * gap


def text(msg, style="ansi", rules=(), me=None, names=None):
    """A message (dict with "body", and "topic"/"mentions" for mentions) as a string for a terminal. style "plain" has
    no escapes at all; "ansi" colours code and mentions, and makes links OSC 8 hyperlinks. Control characters in the
    body are always shown as escapes. Tables are aligned columns; a fenced block is indented four spaces."""
    ansi = style == "ansi"
    compiled = rules if rules and isinstance(rules[0], dict) and "re" in rules[0] else compile_rules(rules)

    def paint(s, kind):
        return f"{ANSI[kind]}{s}{RESET}" if ansi else s

    def run(s):
        out = []
        for sp in spans({**msg, "text": visible(s)}, compiled, me, names):
            if sp["kind"] == "mention":
                out.append(paint(sp["text"], "me" if sp["me"] else "mention"))
            elif sp["kind"] == "link" and ansi:
                out.append(f"\x1b]8;;{sp['href']}\x1b\\{paint(sp['text'], 'link')}\x1b]8;;\x1b\\")
            else:
                out.append(sp["text"])
        return "".join(out)

    parts = []
    for seg in segments(msg.get("body", "")):
        if seg["kind"] == "text":
            parts.append(run(seg["text"]))
        elif seg["kind"] == "code":
            parts.append("\n".join(paint("    " + visible(line), "code") for line in seg["text"].split("\n")))
        else:
            rows = [[visible(c) for c in seg["head"]]] + [[visible(c) for c in r] for r in seg["rows"]]
            n = len(seg["head"])
            widths = [max(len(r[k]) for r in rows if k < len(r)) for k in range(n)]
            lines = []
            for idx, r in enumerate(rows):
                line = "  ".join(_pad(c, widths[k], seg["align"][k]) for k, c in enumerate(r[:n])).rstrip()
                lines.append(paint(line, "head") if idx == 0 else line)
            parts.append("\n".join(lines))
    return "\n".join(parts)
