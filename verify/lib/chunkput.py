#!/usr/bin/env python3
# chunkput.py: botocore's default PutObject over an https:// endpoint, direct or forwarded through the TLS proxy listener (T92).
# chunkput.py MODE REGION BUCKET KEY SRC [PROXY CA]: one boto3 PutObject over https://s3.REGION.amazonaws.com, MODE direct or
# proxy (forwarded through PROXY, an https:// URL, verified with CA). Prints one JSON line: status, the request's shape.
import json, sys
mode, region, bucket, key, src = sys.argv[1:6]
out = {"status": "ERR", "error": "", "botocore": ""}
try:
    import boto3, botocore
    from botocore.config import Config
    out["botocore"] = botocore.__version__
    kw = {"region_name": region, "retries": {"max_attempts": 1}, "s3": {"addressing_style": "path"}}
    verify = None
    if mode == "proxy":
        kw["proxies"] = {"https": sys.argv[6]}
        kw["proxies_config"] = {"proxy_use_forwarding_for_https": True, "proxy_ca_bundle": sys.argv[7]}
        verify = sys.argv[7]
    s3 = boto3.client("s3", endpoint_url="https://s3.%s.amazonaws.com" % region, config=Config(**kw), verify=verify)
    seen = {}
    def hook(request, **_):
        seen["url"] = request.url
        seen["headers"] = {k.lower(): (v.decode() if isinstance(v, bytes) else str(v)) for k, v in request.headers.items()}
    s3.meta.events.register("before-send.s3.PutObject", hook)
    with open(src, "rb") as f:
        r = s3.put_object(Bucket=bucket, Key=key, Body=f)
    out["status"] = r["ResponseMetadata"]["HTTPStatusCode"]
    h = seen.get("headers", {})
    out["url_https"] = seen.get("url", "").startswith("https://")
    out["te"] = h.get("transfer-encoding", "")
    out["ce"] = h.get("content-encoding", "")
    out["sha"] = h.get("x-amz-content-sha256", "")
    out["dcl"] = h.get("x-amz-decoded-content-length", "")
    out["cl"] = h.get("content-length", "")
except Exception as e:
    msg = str(e).replace("\n", " ")[:300]
    out["error"] = "%s: %s" % (type(e).__name__, msg)
    code = getattr(e, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode") if hasattr(e, "response") else None
    if code:
        out["status"] = code
print(json.dumps(out))
