#!/usr/bin/env python3
"""Reads the verification suite's configuration file (INI) and prints shell assignments for run.sh.

    python3 config.py emit FILE   validate FILE; on success print one DV_*=<shlex-quoted value> line per
                                  field and exit 0; on failure print the reasons on stderr and exit 2
    python3 config.py peek FILE   print DV_PEEK_BUCKET, DV_PEEK_PREFIX and DV_PEEK_NAME as read, without
                                  validating, for the banner's first line (always exits 0)

run.sh evaluates only this script's output; the file itself is never sourced, so a value cannot run a
command. Every value is validated and an unknown section or key is refused. A failure names the
refusal check it belongs to: check 1 is the test-environment declaration (a missing or unreadable file
counts as no declaration), check 2 is every other field. Standard library only, Python 3.9 compatible
(the test client's python3).

Comments: a line starting with '#' or ';', and an inline '#' or ';' preceded by whitespace.
"""
import configparser
import os
import re
import shlex
import sys

DECLARATION = "yes-this-is-a-test-environment"
KINDS = ("cache_rules", "cache_volume", "restart", "proxy_state")
# Keys that were renamed before the suite was published: the refusal of the old name says what replaced it.
RENAMED_KEYS = {("origins", "minio_" + k): "s3_compatible_" + k for k in ("endpoint", "credentials_env", "bucket", "tls_endpoints", "region")}
EXPECT_FACTS = ("ledger_ceiling", "mrap_endpoint_override")
# S3 behaviours an S3-compatible server standing in for S3 may not have (s3.origin_lacks): if_range, evaluating If-Range
# on a ranged GET; etag_lists, evaluating a comma-separated If-Match or If-None-Match list; part_head, answering a HEAD
# with partNumber with the part's Content-Length and the object's part count (x-amz-mp-parts-count). A group whose
# verdict is the origin's answer to one of them reads NOT-RUN naming it when the configuration says the server lacks it.
ORIGIN_CAPS = ("if_range", "etag_lists", "part_head")

BUCKET_RX = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
# The run scope is "<prefix>-<epoch>/" (the shape the groups and the dry run's masks read), so the prefix
# is one path segment: a '/' in it would put a '/' in RUN_ID, which T64's flat-root keys and the
# groups' find -name patterns cannot take.
PREFIX_RX = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$")
REGION_RX = re.compile(r"^[a-z0-9][a-z0-9-]{0,30}[a-z0-9]$")
URL_RX = re.compile(r"^https?://(\[[0-9A-Fa-f:.]+\]|[A-Za-z0-9.-]+)(:[0-9]{1,5})?/?$")
HOST_RX = re.compile(r"^([A-Za-z0-9][A-Za-z0-9.-]{0,252}|[0-9A-Fa-f:.]*:[0-9A-Fa-f:.]*)$")
HOSTPORT_RX = re.compile(r"^(\[[0-9A-Fa-f:.]+\]|[A-Za-z0-9][A-Za-z0-9.-]*):([0-9]{1,5})$")
ENVNAME_RX = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
VERSION_RX = re.compile(r"^[0-9]+\.[0-9]+\.[0-9]+$")
DURATION_RX = re.compile(r"^([0-9]+)(s|m)$")
# A Multi-Region Access Point alias as S3 Control reports it: the generated name and the reserved .mrap label.
MRAP_ALIAS_RX = re.compile(r"^[a-z0-9]{1,63}\.mrap$")
ACCOUNT_RX = re.compile(r"^[0-9]{12}$")

# section -> key -> (required, kind of value, default)
SCHEMA = {
    "environment": {"test_environment": (True, "declaration", None), "name": (True, "name", None)},
    "s3": {"bucket": (True, "bucket", None), "prefix": (True, "prefix", None), "region": (True, "region", None),
           "direct_endpoint_url": (False, "url", None), "require_bucket_tag": (False, "bool", "true"),
           "versioned": (False, "bool", "false"), "seed_object": (False, "key", None),
           "copy_seed_object": (False, "key", None), "origin_lacks": (False, "lacks", "none")},
    "proxy": {"endpoint_url": (True, "url", None), "route": (False, "route", "dns"),
              "http_proxy_url": (False, "url", None), "hosts": (True, "hosts", None),
              "health_port": (False, "port", "8080"), "metrics_port": (False, "port", "9090"),
              "dashboard_port": (False, "port", "8081")},
    "tls": {"enabled": (False, "bool", "false"), "port": (False, "port", "3129"), "ca_file": (False, "path", None)},
    "cache_volume": {"path": (False, "path", None)},
    "logs": {"access_log_dir": (False, "path", None), "app_log_dir": (False, "path", None)},
    "proxy_config": {"file": (False, "path", None), "expect": (False, "facts", None)},
    "origins": {"s3_compatible_endpoint": (False, "url", None), "s3_compatible_credentials_env": (False, "envpair", None),
                "s3_compatible_bucket": (False, "bucket", None), "silent_endpoint": (False, "hostport", None),
                "s3_compatible_tls_endpoints": (False, "hostport2", None), "s3_compatible_region": (False, "region", None),
                "s3_compatible_ca_bundle": (False, "path", None),
                "s3_compatible_skip_tls_verify": (False, "bool", "false")},
    "buckets": {"sse_c": (False, "bucketregion", None), "cold": (False, "bucketregion2", None)},
    "clients": {"mount_s3_version": (False, "version", None)},
    "opt_in": {"destructive": (False, "kinds", "none"), "large_objects": (False, "bool", "false")},
    "restart": {"command": (False, "command", None), "healthy_within": (False, "duration", "120s")},
    "run": {"layer_dir": (False, "path", None)},
    # The Multi-Region Access Point group: an MRAP over one bucket, made beforehand by the operator (the suite never
    # creates one). bucket is the bucket behind it as bucket@region; it carries the test-environment tag like every
    # other bucket here, because the group writes into it. account_id lets the group read the MRAP's status first, and the
    # group's direct probe names the MRAP by its ARN, which needs it: without account_id the group reads NOT-RUN.
    "mrap": {"alias": (False, "mrapalias", None), "bucket": (False, "bucketregion", None),
             "account_id": (False, "account", None)},
}


def _list(v):
    return [x.strip() for x in v.split(",") if x.strip()]


def _bucketregion(v):
    if v.count("@") != 1:
        return None
    b, r = v.split("@")
    return (b, r) if BUCKET_RX.match(b) and REGION_RX.match(r) else None


def check_value(kind, v):
    """(normalised value, error or None)."""
    if kind == "declaration":
        return v, None if v == DECLARATION else "must be exactly '%s'" % DECLARATION
    if kind == "name":
        ok = 0 < len(v) <= 100 and all(c.isprintable() for c in v)
        return v, None if ok else "must be 1-100 printable characters"
    if kind == "bucket":
        ok = BUCKET_RX.match(v) and ".." not in v and not re.match(r"^\d+\.\d+\.\d+\.\d+$", v)
        return v, None if ok else "is not a valid bucket name (3-63 of a-z 0-9 . -, starting and ending alphanumeric)"
    if kind == "prefix":
        ok = PREFIX_RX.match(v) and ".." not in v
        return v, None if ok else "must be one path segment of 1-63 of A-Z a-z 0-9 . _ - (no '/', no '..'), starting alphanumeric"
    if kind == "region":
        return v, None if REGION_RX.match(v) else "is not a region name such as eu-west-1"
    if kind == "key":
        ok = (0 < len(v) <= 1024 and not v.startswith("/") and all(c.isprintable() and not c.isspace() for c in v)
              and ".." not in v.split("/"))
        return v, None if ok else "must be an object key in s3.bucket: 1-1024 printable characters, no space, no leading '/', no '..' segment"
    if kind == "url":
        return v.rstrip("/"), None if URL_RX.match(v) else "must be http://HOST[:PORT] or https://HOST[:PORT]"
    if kind == "bool":
        lv = v.lower()
        if lv in ("true", "yes", "on", "1"):
            return "true", None
        if lv in ("false", "no", "off", "0"):
            return "false", None
        return v, "must be true or false"
    if kind == "route":
        return v, None if v in ("dns", "http_proxy") else "must be dns or http_proxy"
    if kind == "port":
        ok = v.isdigit() and 1 <= int(v) <= 65535
        return v, None if ok else "must be a port number 1-65535"
    if kind == "hosts":
        hs = _list(v)
        if not hs:
            return v, "must list at least one proxy address"
        bad = [h for h in hs if not HOST_RX.match(h)]
        if bad:
            return v, "has an invalid address: %s" % ", ".join(bad)
        if len(set(hs)) != len(hs):
            return v, "lists an address twice"
        return " ".join(hs), None
    if kind == "path":
        ok = 0 < len(v) <= 4096 and "\n" not in v and "\0" not in v
        return v, None if ok else "must be a path"
    if kind == "facts":
        fs = _list(v)
        bad = [f for f in fs if f not in EXPECT_FACTS]
        if bad:
            return v, "names an unknown fact: %s (known: %s)" % (", ".join(bad), ", ".join(EXPECT_FACTS))
        return " ".join(fs), None
    if kind == "lacks":
        cs = _list(v)
        if cs == ["none"]:
            return "", None
        bad = [c for c in cs if c not in ORIGIN_CAPS]
        if bad or not cs:
            return v, "names an unknown capability: %s (known: none, %s)" % (", ".join(bad) or "(empty)", ", ".join(ORIGIN_CAPS))
        return " ".join(c for c in ORIGIN_CAPS if c in cs), None
    if kind == "envpair":
        ns = _list(v)
        ok = len(ns) == 2 and all(ENVNAME_RX.match(n) for n in ns)
        return " ".join(ns), None if ok else "must be two environment variable names, for example S3_ACCESS_KEY,S3_SECRET_KEY"
    if kind == "hostport":
        m = HOSTPORT_RX.match(v)
        ok = m and 1 <= int(m.group(2)) <= 65535
        return v, None if ok else "must be HOST:PORT"
    if kind == "hostport2":
        items = _list(v)
        ok = len(items) == 2 and items[0] != items[1] and all(
            HOSTPORT_RX.match(i) and 1 <= int(HOSTPORT_RX.match(i).group(2)) <= 65535 for i in items)
        return " ".join(items), None if ok else "must be two different HOST:PORT entries"
    if kind == "bucketregion":
        return v, None if _bucketregion(v) else "must be bucket@region"
    if kind == "bucketregion2":
        items = _list(v)
        ok = len(items) == 2 and all(_bucketregion(i) for i in items) and items[0] != items[1]
        return " ".join(items), None if ok else "must be two different bucket@region entries"
    if kind == "mrapalias":
        return v, None if MRAP_ALIAS_RX.match(v) else "must be a Multi-Region Access Point alias such as mfzwi23gnjvgw.mrap"
    if kind == "account":
        return v, None if ACCOUNT_RX.match(v) else "must be a 12-digit AWS account ID"
    if kind == "version":
        return v, None if VERSION_RX.match(v) else "must be a version such as 1.23.0"
    if kind == "kinds":
        ks = _list(v)
        if ks == ["none"]:
            return "", None
        bad = [k for k in ks if k not in KINDS]
        if bad or not ks:
            return v, "names an unknown kind: %s (known: none, %s)" % (", ".join(bad) or "(empty)", ", ".join(KINDS))
        return " ".join(k for k in KINDS if k in ks), None
    if kind == "command":
        ok = 0 < len(v) <= 1024 and "\n" not in v and "\0" not in v
        return v, None if ok else "must be one line"
    if kind == "duration":
        m = DURATION_RX.match(v)
        if not m or int(m.group(1)) == 0:
            return v, "must be a duration such as 120s or 2m"
        return str(int(m.group(1)) * (60 if m.group(2) == "m" else 1)), None
    raise AssertionError(kind)


def read(path):
    cp = configparser.ConfigParser(interpolation=None, strict=True, empty_lines_in_values=False,
                                   inline_comment_prefixes=("#", ";"), default_section="\0none")
    with open(path, encoding="utf-8") as f:
        cp.read_file(f, source=path)
    return cp


def emit(path):
    try:
        cp = read(path)
    except (OSError, UnicodeDecodeError) as e:
        return None, ["check 1: the configuration file %s cannot be read (%s), so it declares no test environment"
                      % (path, getattr(e, "strerror", None) or type(e).__name__)]
    except configparser.Error as e:
        return None, ["check 1: the configuration file %s does not parse as INI (%s), so it declares no test "
                      "environment" % (path, str(e).splitlines()[0])]
    decl = cp.get("environment", "test_environment", fallback=None) if cp.has_section("environment") else None
    if decl is None:
        return None, ["check 1: %s has no environment.test_environment; it must be exactly '%s'" % (path, DECLARATION)]
    if decl != DECLARATION:
        return None, ["check 1: %s: environment.test_environment is '%s'; it must be exactly '%s'"
                      % (path, decl, DECLARATION)]
    errs, out = [], {}
    for sec in cp.sections():
        if sec not in SCHEMA:
            errs.append("check 2: %s: unknown section [%s]" % (path, sec))
            continue
        for key in cp[sec]:
            if key not in SCHEMA[sec]:
                if (sec, key) in RENAMED_KEYS:
                    errs.append("check 2: %s: unknown key %s.%s; it is now %s.%s"
                                % (path, sec, key, sec, RENAMED_KEYS[(sec, key)]))
                else:
                    errs.append("check 2: %s: unknown key %s.%s" % (path, sec, key))
    for sec, keys in SCHEMA.items():
        for key, (req, kind, default) in keys.items():
            raw = cp.get(sec, key, fallback=None) if cp.has_section(sec) else None
            if raw is not None and raw.strip() == "":
                raw = None
            if raw is None:
                if req:
                    errs.append("check 2: %s: %s.%s is required and not set" % (path, sec, key))
                    continue
                if default is None:
                    out[(sec, key)] = ""
                    continue
                raw = default
            val, err = check_value(kind, raw.strip())
            if err:
                errs.append("check 2: %s: %s.%s %s (got '%s')" % (path, sec, key, err, raw.strip()))
            out[(sec, key)] = val
    if errs:
        return None, errs
    # Fields that depend on others.
    if out[("proxy", "route")] == "http_proxy" and not out[("proxy", "http_proxy_url")]:
        errs.append("check 2: %s: proxy.http_proxy_url is required when proxy.route is http_proxy" % path)
    if out[("origins", "s3_compatible_endpoint")] and not out[("origins", "s3_compatible_credentials_env")]:
        errs.append("check 2: %s: origins.s3_compatible_credentials_env is required when origins.s3_compatible_endpoint is set" % path)
    if out[("origins", "s3_compatible_tls_endpoints")] and not out[("origins", "s3_compatible_credentials_env")]:
        errs.append("check 2: %s: origins.s3_compatible_credentials_env is required when origins.s3_compatible_tls_endpoints is set" % path)
    for k in ("seed_object", "copy_seed_object"):  # a seed under a run scope would be removed by that run's purge
        if re.match(r"^%s-[0-9]+/" % re.escape(out[("s3", "prefix")]), out[("s3", k)]):
            errs.append("check 2: %s: s3.%s %s lies under a run scope (%s-<epoch>/); name an object outside s3.prefix's runs"
                        % (path, k, out[("s3", k)], out[("s3", "prefix")]))
    if bool(out[("mrap", "alias")]) != bool(out[("mrap", "bucket")]):
        errs.append("check 2: %s: mrap.alias and mrap.bucket are set together or not at all" % path)
    if out[("mrap", "account_id")] and not out[("mrap", "alias")]:
        errs.append("check 2: %s: mrap.account_id needs mrap.alias and mrap.bucket" % path)
    if "restart" in out[("opt_in", "destructive")].split() and not out[("restart", "command")]:
        errs.append("check 2: %s: restart.command is required when opt_in.destructive lists restart" % path)
    if errs:
        return None, errs
    # A relative path is read from the configuration file's directory, not from wherever the suite was started.
    base = os.path.dirname(os.path.abspath(path))
    for sec, keys in SCHEMA.items():
        for key, (_, kind, _) in keys.items():
            v = out[(sec, key)]
            if kind == "path" and v and not os.path.isabs(v):
                out[(sec, key)] = os.path.normpath(os.path.join(base, v))
    region = out[("s3", "region")]
    if not out[("s3", "direct_endpoint_url")]:
        out[("s3", "direct_endpoint_url")] = "https://s3.%s.amazonaws.com" % region
    # The buckets the tag check reads (refusal check 3), as bucket@region. origins.s3_compatible_bucket is not in it:
    # T23, T24 and T74 check that it exists on the S3-compatible server they use (lib/env.sh dv_origin_bucket_absent).
    tag = ["%s@%s" % (out[("s3", "bucket")], region)]
    if out[("buckets", "sse_c")]:
        tag.append(out[("buckets", "sse_c")])
    tag += [x for x in out[("buckets", "cold")].split() if x]
    if out[("mrap", "bucket")] and out[("mrap", "bucket")] not in tag:
        tag.append(out[("mrap", "bucket")])
    lines = ["DV_CONFIG_PATH=%s" % shlex.quote(os.path.abspath(path))]
    for (sec, key), val in out.items():
        lines.append("DV_%s_%s=%s" % (sec.upper(), key.upper(), shlex.quote(val)))
    lines.append("DV_TAG_BUCKETS=%s" % shlex.quote(" ".join(tag)))
    return lines, []


def peek(path):
    vals = {"bucket": "", "prefix": "", "name": ""}
    try:
        cp = read(path)
        vals["bucket"] = cp.get("s3", "bucket", fallback="")
        vals["prefix"] = cp.get("s3", "prefix", fallback="")
        vals["name"] = cp.get("environment", "name", fallback="")
    except Exception:  # the banner's first line prints whatever could be read
        pass
    return ["DV_PEEK_%s=%s" % (k.upper(), shlex.quote(v.strip()[:200])) for k, v in vals.items()]


def main(argv):
    if len(argv) != 3 or argv[1] not in ("emit", "peek"):
        sys.stderr.write("usage: config.py emit|peek FILE\n")
        return 2
    if argv[1] == "peek":
        print("\n".join(peek(argv[2])))
        return 0
    lines, errs = emit(argv[2])
    if errs:
        sys.stderr.write("\n".join(errs) + "\n")
        return 2
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
