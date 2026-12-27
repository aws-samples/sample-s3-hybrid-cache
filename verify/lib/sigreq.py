"""sigreq.py: SigV4-signed S3 requests sent raw, through one named proxy or direct, for the groups that
need a request the AWS CLI cannot shape (a query parameter of the client's own, a doubled slash) and
the response's headers as received.

  sigreq.py req METHOD VIA ENDPOINT REGION PATH [QUERY] [EXTRA...]
      One request. Prints one line: STATUS XCACHE SHA256 BYTES TARGET, where XCACHE is the
      response's X-Cache value or -, SHA256 the body's digest and TARGET the request-target sent.
      On a client-side error: ERR - - 0 TARGET MESSAGE. QUERY "-" sends none. Each EXTRA is
      "Name: value", a request header added before signing, or sign-path=P, which signs the
      request as if its path were P and sends PATH (for a store that reads PATH's bytes another way).
  sigreq.py compare METHOD ENDPOINT REGION PATH QNAME QVALUE
      Three requests direct to ENDPOINT, in order: plain (P1), with QNAME=QVALUE (X), plain (P2).
      Prints OK, DIFF or PRECOND, then the detail. See compare() for the predicate.
  sigreq.py delete-objects VIA ENDPOINT REGION PATH KEY
      POST PATH?delete naming KEY (DeleteObjects, Quiet false). Prints STATUS LISTED TARGET, LISTED
      yes when the response lists KEY under <Deleted>; ERR no TARGET MESSAGE on a client-side error.

VIA is "direct" or HOST:PORT of a proxy. Through a proxy the request goes in absolute form to that
address, as a client configured with an HTTP proxy sends it; direct it goes in origin form to
ENDPOINT's host. ENDPOINT is a URL whose scheme and authority name the S3 host; PATH is the
path-style path, sent and signed exactly as given (so //bucket stays //bucket). The query is added
to the URL before signing, so it is signed, as a client's before-sign hook adds it. Credentials come
from the botocore default chain, the environment first. Environment proxy variables are not read.
"""
import hashlib
import http.client
import sys
import urllib.parse

import boto3
from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest

TIMEOUT = 60


def send(method, via, endpoint, region, path, query="", body=None, extra=None, sign_path=None):
    """Returns (status, headers with lowercased names, body bytes, target). Raises on a client error."""
    u = urllib.parse.urlsplit(endpoint)
    host = u.netloc
    url = "%s://%s%s%s" % (u.scheme, host, sign_path or path, ("?" + query) if query else "")
    headers = {"Host": host}
    headers.update(extra or {})
    req = AWSRequest(method=method, url=url, data=body or b"", headers=headers)
    creds = boto3.Session().get_credentials()
    if creds is None:
        raise RuntimeError("no credentials in the default chain")
    S3SigV4Auth(creds.get_frozen_credentials(), "s3", region).add_auth(req)
    prepared = req.prepare()
    if sign_path:
        signed_url = "%s://%s%s" % (u.scheme, host, sign_path)
        if not prepared.url.startswith(signed_url):
            raise RuntimeError("the prepared URL %s does not start with the signing path" % prepared.url)
        prepared.url = "%s://%s%s%s" % (u.scheme, host, path, prepared.url[len(signed_url):])
    if via == "direct":
        cls = http.client.HTTPSConnection if u.scheme == "https" else http.client.HTTPConnection
        conn = cls(u.hostname, u.port, timeout=TIMEOUT)
        target = prepared.url.split(host, 1)[1]
    else:
        phost, _, pport = via.rpartition(":")
        conn = http.client.HTTPConnection(phost.strip("[]"), int(pport), timeout=TIMEOUT)
        target = prepared.url
    try:
        conn.request(method, target, body=prepared.body or None, headers=dict(prepared.headers.items()))
        resp = conn.getresponse()
        data = resp.read()
        got = {}
        for name, value in resp.getheaders():
            n = name.lower()
            got[n] = value if n not in got else "%s, %s" % (got[n], value)
        return resp.status, got, data, target
    finally:
        conn.close()


def one_line(text, limit=300):
    return " ".join(str(text).split())[:limit]


def cmd_req(method, via, endpoint, region, path, query="", extras=()):
    query = "" if query == "-" else query
    reqh, sign_path = {}, None
    for x in extras:
        if x.startswith("sign-path="):
            sign_path = x[len("sign-path="):]
        else:
            name, _, value = x.partition(":")
            reqh[name.strip()] = value.strip()
    try:
        status, headers, data, target = send(method, via, endpoint, region, path, query, None, reqh, sign_path)
    except Exception as e:  # a client-side error: no HTTP status
        print("ERR - - 0 %s %s: %s" % (path + ("?" + query if query else ""), type(e).__name__, one_line(e)))
        return
    print("%d %s %s %d %s" % (status, headers.get("x-cache", "-").replace(" ", "") or "-",
                              hashlib.sha256(data).hexdigest(), len(data), target))


def compare(method, endpoint, region, path, qname, qvalue):
    """P1, X, P2 direct to the origin. Headers are compared by lowercased name. Date, and any header
    whose value differs between P1 and P2, are per-response: listed, not compared. DIFF when X's
    status differs from P1's, X's body SHA-256 differs from P1's (GET), a header equal in P1 and P2 is
    missing from X or has another value there, or X carries a header neither plain response has.
    PRECOND when P1 is not 200, P1 and P2 differ in status or body (the object changed), a request
    failed client-side, or X's request-target does not carry the parameter."""
    query = "%s=%s" % (urllib.parse.quote(qname, safe="-_.~"), urllib.parse.quote(qvalue, safe="-_.~"))
    res = []
    for label, q in (("P1", ""), ("X", query), ("P2", "")):
        try:
            res.append((label,) + send(method, "direct", endpoint, region, path, q))
        except Exception as e:
            print("PRECOND %s %s failed client-side: %s: %s" % (method, label, type(e).__name__, one_line(e)))
            return
    (_, s1, h1, b1, _), (_, sx, hx, bx, tx), (_, s2, h2, b2, _) = res
    d1, dx, d2 = (hashlib.sha256(b).hexdigest() for b in (b1, bx, b2))
    rid = " ".join("%s=%s" % (lbl, h.get("x-amz-request-id", "-")) for lbl, h in (("P1", h1), ("X", hx), ("P2", h2)))
    if (query not in tx) or ("?" not in tx):
        print("PRECOND %s X was sent without %s in its request-target (%s)" % (method, query, tx))
        return
    if s1 != 200 or s2 != s1 or d2 != d1:
        print("PRECOND %s statuses P1 %d X %d P2 %d, body sha256 P1 %s P2 %s: the plain responses are not one "
              "200 of one object, so there is nothing to compare X with (%s)" % (method, s1, sx, s2, d1[:16], d2[:16], rid))
        return
    per = {"date"} | {n for n in set(h1) | set(h2) if h1.get(n) != h2.get(n)}
    stable = sorted(n for n in h1 if n not in per)
    bad = []
    if sx != s1:
        bad.append("status X %d, P1 %d" % (sx, s1))
    if method == "GET" and dx != d1:
        bad.append("body sha256 X %s, P1 %s" % (dx, d1))
    for n in stable:
        if n not in hx:
            bad.append("%s missing from X (P1 %r)" % (n, h1[n]))
        elif hx[n] != h1[n]:
            bad.append("%s: X %r, P1 and P2 %r" % (n, hx[n], h1[n]))
    for n in sorted(set(hx) - set(h1) - set(h2)):
        bad.append("%s only in X (%r)" % (n, hx[n]))
    detail = "%s P1/X/P2 status %d/%d/%d, %d bytes; %d header(s) compared (%s); per-response, not compared: %s; X sent as %s; %s" % (
        method, s1, sx, s2, len(b1), len(stable), ",".join(stable), ",".join(sorted(per)), tx, rid)
    if bad:
        print("DIFF %s; DIFFERENCES: %s" % (detail, "; ".join(bad)))
    else:
        print("OK %s" % detail)


def cmd_delete_objects(via, endpoint, region, path, key):
    import base64
    from xml.sax.saxutils import escape
    xml = ("<Delete><Quiet>false</Quiet><Object><Key>%s</Key></Object></Delete>" % escape(key)).encode()
    md5 = base64.b64encode(hashlib.md5(xml).digest()).decode()
    try:
        status, _, data, target = send("POST", via, endpoint, region, path, "delete", xml,
                                       {"Content-MD5": md5, "Content-Type": "application/xml"})
    except Exception as e:
        print("ERR no %s?delete %s: %s" % (path, type(e).__name__, one_line(e)))
        return
    text = data.decode("utf-8", "replace")
    listed = "yes" if "<Deleted>" in text and ("<Key>%s</Key>" % escape(key)) in text else "no"
    print("%d %s %s %s" % (status, listed, target, one_line(text, 200) or "-"))


def main(argv):
    if len(argv) >= 6 and argv[0] == "req":
        cmd_req(argv[1], argv[2], argv[3], argv[4], argv[5], argv[6] if len(argv) > 6 else "", argv[7:])
    elif len(argv) == 7 and argv[0] == "compare":
        compare(*argv[1:])
    elif len(argv) == 6 and argv[0] == "delete-objects":
        cmd_delete_objects(*argv[1:])
    else:
        print("ERR - - 0 - usage: sigreq.py req|compare|delete-objects ...")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
