#!/usr/bin/env python3
"""Creates the local test environment's buckets, tags them and writes the seed object (run by up.sh).

    python3 local/make-bucket.py

Both buckets get the tag hybrid-cache-verify=allowed, which the suite requires before it writes to a bucket:
  verify         on the S3 stand-in (127.0.0.1:9100), the suite's s3.bucket; it also gets the seed object
                 s3.seed_object names, 100 MiB of random bytes outside every run scope
  verify-origin  on the RustFS origin (127.0.0.1:9000), origins.s3_compatible_bucket

Every request goes direct to RustFS on this machine's loopback, never through the proxy, signed with
LOCAL_S3_ACCESS_KEY and LOCAL_S3_SECRET_KEY from the environment. It needs the AWS CLI. Running it again changes
nothing that is already in place. Standard library only.
"""
import os
import subprocess
import sys
import tempfile

TAG = "hybrid-cache-verify"
BUCKETS = (("http://127.0.0.1:9100", "verify"), ("http://127.0.0.1:9000", "verify-origin"))
SEED_ENDPOINT, SEED_BUCKET, SEED_KEY, SEED_BYTES = "http://127.0.0.1:9100", "verify", "seed/seed-100mib.bin", 100 << 20


def aws(endpoint, *args, check=True):
    env = dict(os.environ)
    for k in ("AWS_PROFILE", "AWS_SESSION_TOKEN", "HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"):
        env.pop(k, None)
    env.update(AWS_ACCESS_KEY_ID=env["LOCAL_S3_ACCESS_KEY"], AWS_SECRET_ACCESS_KEY=env["LOCAL_S3_SECRET_KEY"],
               AWS_REGION="us-east-1", AWS_EC2_METADATA_DISABLED="true", NO_PROXY="*")
    r = subprocess.run(["aws", "--endpoint-url", endpoint, "--no-cli-pager", *args], env=env,
                       capture_output=True, text=True)
    if check and r.returncode != 0:
        sys.exit("make-bucket.py: aws %s failed: %s" % (" ".join(args[:2]), (r.stderr or r.stdout).strip()[-300:]))
    return r


def main():
    missing = [v for v in ("LOCAL_S3_ACCESS_KEY", "LOCAL_S3_SECRET_KEY") if not os.environ.get(v)]
    if missing:
        sys.exit("make-bucket.py: set %s (the values compose.yaml started RustFS with)" % " and ".join(missing))
    for endpoint, bucket in BUCKETS:
        if aws(endpoint, "s3api", "head-bucket", "--bucket", bucket, check=False).returncode != 0:
            aws(endpoint, "s3api", "create-bucket", "--bucket", bucket)
        aws(endpoint, "s3api", "put-bucket-tagging", "--bucket", bucket,
            "--tagging", "TagSet=[{Key=%s,Value=allowed}]" % TAG)
        got = aws(endpoint, "s3api", "get-bucket-tagging", "--bucket", bucket, "--query", "TagSet[?Key=='%s'].Value" % TAG,
                  "--output", "text").stdout.strip()
        if got != "allowed":
            sys.exit("make-bucket.py: %s at %s reads back tag %s=%r, not allowed" % (bucket, endpoint, TAG, got))
        print("bucket %s at %s: tagged %s=allowed" % (bucket, endpoint, TAG))
    head = aws(SEED_ENDPOINT, "s3api", "head-object", "--bucket", SEED_BUCKET, "--key", SEED_KEY,
               "--query", "ContentLength", "--output", "text", check=False)
    if head.returncode == 0 and head.stdout.strip() == str(SEED_BYTES):
        print("seed object %s/%s: present" % (SEED_BUCKET, SEED_KEY))
        return
    with tempfile.TemporaryDirectory() as d:
        src = os.path.join(d, "seed.bin")
        with open(src, "wb") as f:
            for _ in range(SEED_BYTES >> 20):
                f.write(os.urandom(1 << 20))
        aws(SEED_ENDPOINT, "s3api", "put-object", "--bucket", SEED_BUCKET, "--key", SEED_KEY, "--body", src)
    print("seed object %s/%s: written (%d bytes)" % (SEED_BUCKET, SEED_KEY, SEED_BYTES))


if __name__ == "__main__":
    main()
