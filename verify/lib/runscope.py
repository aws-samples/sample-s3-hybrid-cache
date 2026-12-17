#!/usr/bin/env python3
"""JSON readers for lib/runscope.sh (the run scope, the tag check, cleanup and the leftovers line).

    runscope.py tags            stdin: get-bucket-tagging output. Prints the tag set as k=v,...;
                                exit 0 when it holds hybrid-cache-verify=allowed, 1 when it does not
    runscope.py health CODE     stdin: a /health body answered with HTTP CODE. Exit 0 when it is the proxy's own answer
                                (200 Healthy or Degraded, 503 Unhealthy, a components list), else 1; prints why
    runscope.py purge SCOPE     stdin: list-object-versions output. Prints a delete-objects document for
                                every version and delete marker whose key starts with SCOPE, or nothing
    runscope.py count SCOPE V   stdin: list-object-versions output. Prints "OBJECTS VERSIONS SAMPLE":
                                keys under SCOPE with a current version, every version and delete marker
                                under SCOPE when V is true (else 0), and up to five keys

Standard library only, Python 3.9 compatible.
"""
import json
import sys

TAG_KEY, TAG_VALUE = "hybrid-cache-verify", "allowed"
HEALTH_STATUS = {"Healthy": "200", "Degraded": "200", "Unhealthy": "503"}


def load():
    txt = sys.stdin.read()
    return json.loads(txt) if txt.strip() else {}


def main(argv):
    if len(argv) >= 2 and argv[1] == "tags":
        try:
            ts = load().get("TagSet") or []
        except ValueError:
            print("(unparseable)")
            return 1
        print(",".join("%s=%s" % (t.get("Key"), t.get("Value")) for t in ts) or "(none)")
        return 0 if any(t.get("Key") == TAG_KEY and t.get("Value") == TAG_VALUE for t in ts) else 1
    if len(argv) == 3 and argv[1] == "health":
        # The proxy's /health (src/health.rs, handle_health_request): 200 for Healthy or Degraded, 503 for Unhealthy,
        # a JSON object with a status and a components list. The status is the spelling serde gives HealthStatus (Healthy, Degraded, Unhealthy), compared as written.
        code = argv[2]
        try:
            doc = load()
        except ValueError:
            print("HTTP %s, body is not JSON" % code)
            return 1
        if not isinstance(doc, dict):
            print("HTTP %s, body is not a JSON object" % code)
            return 1
        status = doc.get("status")
        if not isinstance(status, str) or status not in HEALTH_STATUS:
            print("HTTP %s, status %r is not Healthy, Degraded or Unhealthy" % (code, status))
            return 1
        if not isinstance(doc.get("components"), list):
            print("HTTP %s, no components list" % code)
            return 1
        if code != HEALTH_STATUS[status]:
            print("HTTP %s with status %s" % (code, status))
            return 1
        print("HTTP %s, status %s" % (code, status))
        return 0
    if len(argv) == 3 and argv[1] == "purge":
        scope = argv[2]
        doc = load()
        objs = [{"Key": v["Key"], "VersionId": v.get("VersionId") or "null"}
                for v in (doc.get("Versions") or []) + (doc.get("DeleteMarkers") or [])
                if v.get("Key", "").startswith(scope)]
        if objs:
            print(json.dumps({"Objects": objs[:1000], "Quiet": True}))
        return 0
    if len(argv) == 4 and argv[1] == "count":
        scope, versioned = argv[2], argv[3] == "true"
        doc = load()
        vs = [v for v in doc.get("Versions") or [] if v.get("Key", "").startswith(scope)]
        dm = [v for v in doc.get("DeleteMarkers") or [] if v.get("Key", "").startswith(scope)]
        current = sorted({v["Key"] for v in vs if v.get("IsLatest", True)})
        keys = sorted({v["Key"] for v in vs + dm})
        sample = ",".join(keys[:5]) + (",+%d more" % (len(keys) - 5) if len(keys) > 5 else "")
        print("%d %d %s" % (len(current), len(vs) + len(dm) if versioned else 0, sample or "-"))
        return 0
    sys.stderr.write("usage: runscope.py tags | health CODE | purge SCOPE | count SCOPE true|false\n")
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
