#!/usr/bin/env python3
"""Reads one scalar field from the proxies' config.yaml (proxy_config.file) for a group's precondition.
    python3 proxycfg.py get FILE SECTION.KEY[.KEY...]   print the value and exit 0; exit 1 when the field is not set
                                                        (the proxy then uses its default); exit 2 when FILE cannot be read;
                                                        exit 3 when the field, or a mapping holding it, is written in a form
                                                        this reader does not read, so its value is unknown
It reads block-style YAML mappings ("key: value" lines nested by indentation, comments after " #", values in single or
double quotes or bare) and flow mappings written on one line ("key: {a: 1, b: {c: 2}}"). Anything else on the way to
the field (a flow mapping or sequence that spans lines or does not parse, a line that starts a flow collection, a block
scalar, an anchor or alias, a field whose value is itself a mapping or a list, a field with nothing after its colon and
more-indented lines below it, which hold its value) exits 3 rather than reporting the field as not set, so a caller never
takes the proxy's default for a value it could not read. A field with nothing after its colon and no such lines is not
set. Standard library only, Python 3.9 compatible.
"""
import sys

UNREADABLE = object()


class FlowError(Exception):
    pass


def _strip_comment(v):
    """v up to an unquoted ' #' (or a '#' at its start)."""
    q = None
    for i, c in enumerate(v):
        if q:
            if c == q:
                q = None
        elif c in ("'", '"'):
            q = c
        elif c == "#" and (i == 0 or v[i - 1] in " \t"):
            return v[:i]
    return v


def _value(raw):
    v = _strip_comment(raw).strip()
    if v[:1] in ("'", '"'):
        q = v[0]
        end = v.find(q, 1)
        return v[1:end] if end > 0 else v[1:]
    return v


def _flow(s):
    """Parse one flow collection that fills s; dict for a mapping, list for a sequence, str for a scalar."""
    pos = [0]

    def ws():
        while pos[0] < len(s) and s[pos[0]] in " \t":
            pos[0] += 1

    def scalar(stops):
        ws()
        if pos[0] < len(s) and s[pos[0]] in ("'", '"'):
            q = s[pos[0]]
            end = s.find(q, pos[0] + 1)
            if end < 0:
                raise FlowError("unterminated quote")
            out = s[pos[0] + 1:end]
            pos[0] = end + 1
            return out
        start = pos[0]
        while pos[0] < len(s):
            c = s[pos[0]]
            if c in ",}]":
                break
            if c == ":" and ":" in stops and (pos[0] + 1 == len(s) or s[pos[0] + 1] in " \t,}]"):
                break
            if c in "{[&*!|>":
                if pos[0] == start:
                    raise FlowError("unsupported indicator %r" % c)
            pos[0] += 1
        return s[start:pos[0]].strip()

    def node():
        ws()
        if pos[0] >= len(s):
            raise FlowError("value missing")
        c = s[pos[0]]
        if c == "{":
            pos[0] += 1
            out = {}
            ws()
            if pos[0] < len(s) and s[pos[0]] == "}":
                pos[0] += 1
                return out
            while True:
                k = scalar(":")
                ws()
                if pos[0] >= len(s) or s[pos[0]] != ":":
                    raise FlowError("key without ':'")
                pos[0] += 1
                out[k] = node()
                ws()
                if pos[0] < len(s) and s[pos[0]] == ",":
                    pos[0] += 1
                    ws()
                    if pos[0] < len(s) and s[pos[0]] == "}":
                        pos[0] += 1
                        return out
                    continue
                if pos[0] < len(s) and s[pos[0]] == "}":
                    pos[0] += 1
                    return out
                raise FlowError("mapping not closed")
        if c == "[":
            pos[0] += 1
            out = []
            ws()
            if pos[0] < len(s) and s[pos[0]] == "]":
                pos[0] += 1
                return out
            while True:
                out.append(node())
                ws()
                if pos[0] < len(s) and s[pos[0]] == ",":
                    pos[0] += 1
                    continue
                if pos[0] < len(s) and s[pos[0]] == "]":
                    pos[0] += 1
                    return out
                raise FlowError("sequence not closed")
        return scalar("")

    v = node()
    ws()
    if pos[0] != len(s):
        raise FlowError("trailing text")
    return v


def _lookup(tree, rest):
    """The scalar at path rest inside a parsed flow collection, None when absent, UNREADABLE when not a scalar."""
    for k in rest:
        if not isinstance(tree, dict):
            return UNREADABLE
        if k not in tree:
            return None
        tree = tree[k]
    if isinstance(tree, (dict, list)):
        return UNREADABLE
    return tree if tree != "" else None


def get(path, dotted):
    want = dotted.split(".")
    stack = []  # (indent, key)
    empty_at = None  # the indent of the wanted field when nothing followed its colon
    with open(path, encoding="utf-8") as f:
        for line in f:
            body = line.rstrip("\n").rstrip("\r")
            stripped = body.lstrip(" ")
            if not stripped or stripped.startswith("#"):
                continue
            indent = len(body) - len(stripped)
            if empty_at is not None:
                # The field's value, if any, is on the lines below it: a deeper line, or a list item at its indent.
                if indent > empty_at or (indent == empty_at and (stripped.startswith("- ") or stripped == "-")):
                    return UNREADABLE
                return None
            keys = [k for ind, k in stack if ind < indent]
            on_path = keys == want[:len(keys)]
            if stripped[0] in "{[&*!|>" or stripped.startswith("- ") or stripped == "-":
                # A collection or node this reader does not follow, inside a mapping on the way to the field. A list
                # that belongs to a sibling key but is written at the parent's indentation (YAML's compact style,
                # "extra:" then "- a" at the same indent) lands here too and also exits 3, although the field may be
                # readable; no list-valued field of the proxy's configuration sits under a section a group reads.
                if on_path and len(keys) < len(want) and len(keys) > 0:
                    return UNREADABLE
                continue
            if ":" not in stripped:
                continue
            key, _, rest = stripped.partition(":")
            key = key.strip().strip("'\"")
            while stack and stack[-1][0] >= indent:
                stack.pop()
            stack.append((indent, key))
            cur = [k for _, k in stack]
            if key == "<<" and cur[:-1] == want[:len(cur) - 1]:
                return UNREADABLE  # a merge key: the field may come from the merged mapping
            if cur != want[:len(cur)]:
                continue
            raw = _strip_comment(rest).strip()
            if raw[:1] in ("{", "["):
                try:
                    tree = _flow(raw)
                except FlowError:
                    return UNREADABLE
                return _lookup(tree, want[len(cur):]) if len(cur) < len(want) or not isinstance(tree, (dict, list)) \
                    else UNREADABLE
            if raw[:1] in ("&", "*", "|", ">", "!"):
                return UNREADABLE
            if cur == want:
                if raw == "":
                    empty_at = indent
                    continue
                val = _value(rest)
                return val if val else None
    return None


def main(argv):
    if len(argv) != 4 or argv[1] != "get":
        sys.stderr.write("usage: proxycfg.py get FILE SECTION.KEY\n")
        return 2
    try:
        v = get(argv[2], argv[3])
    except (OSError, UnicodeDecodeError):
        return 2
    if v is UNREADABLE:
        return 3
    if v is None:
        return 1
    print(v)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
