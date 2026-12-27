#!/usr/bin/env python3
"""shardpath.py BASE NAMESPACE OBJECT_KEY SUFFIX: print the path disk_cache::get_sharded_path gives the
cache key NAMESPACE/OBJECT_KEY with SUFFIX under BASE (the cache volume's metadata/ or ranges/):
BASE/NAMESPACE/XX/YYY/FILENAME, XX and YYY the first 2 and next 3 hex digits of BLAKE3(OBJECT_KEY), FILENAME
the key as sanitize_object_key_for_filename writes it (percent-encoded, or its BLAKE3 hex when the
encoding is over 200 bytes) followed by SUFFIX. A lookup of this exact path asks the file server for the
name, where a directory walk can be answered from the client's cached listing.

BLAKE3 is computed here for one chunk (up to 1024 bytes), which covers every S3 object key; a longer
input exits 2. Python's standard library has no BLAKE3, and the test client may not have the package."""
import sys

IV = (0x6A09E667, 0xBB67AE85, 0x3C6EF372, 0xA54FF53A, 0x510E527F, 0x9B05688C, 0x1F83D9AB, 0x5BE0CD19)
PERM = (2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8)
CHUNK_START, CHUNK_END, ROOT = 1, 2, 8
M32 = 0xFFFFFFFF


def _rotr(x, n):
    return ((x >> n) | (x << (32 - n))) & M32


def _g(s, a, b, c, d, x, y):
    s[a] = (s[a] + s[b] + x) & M32
    s[d] = _rotr(s[d] ^ s[a], 16)
    s[c] = (s[c] + s[d]) & M32
    s[b] = _rotr(s[b] ^ s[c], 12)
    s[a] = (s[a] + s[b] + y) & M32
    s[d] = _rotr(s[d] ^ s[a], 8)
    s[c] = (s[c] + s[d]) & M32
    s[b] = _rotr(s[b] ^ s[c], 7)


def _compress(cv, block, block_len, flags):
    m = [int.from_bytes(block[i:i + 4], "little") for i in range(0, 64, 4)]
    s = list(cv) + list(IV[:4]) + [0, 0, block_len, flags]
    for r in range(7):
        _g(s, 0, 4, 8, 12, m[0], m[1])
        _g(s, 1, 5, 9, 13, m[2], m[3])
        _g(s, 2, 6, 10, 14, m[4], m[5])
        _g(s, 3, 7, 11, 15, m[6], m[7])
        _g(s, 0, 5, 10, 15, m[8], m[9])
        _g(s, 1, 6, 11, 12, m[10], m[11])
        _g(s, 2, 7, 8, 13, m[12], m[13])
        _g(s, 3, 4, 9, 14, m[14], m[15])
        if r < 6:
            m = [m[p] for p in PERM]
    return [s[i] ^ s[i + 8] for i in range(8)]


def blake3_hex(data):
    """BLAKE3 of data (at most one 1024-byte chunk), as 64 lowercase hex digits."""
    if len(data) > 1024:
        raise ValueError("input over one BLAKE3 chunk")
    blocks = [data[i:i + 64] for i in range(0, len(data), 64)] or [b""]
    cv = IV
    for i, block in enumerate(blocks):
        flags = (CHUNK_START if i == 0 else 0) | ((CHUNK_END | ROOT) if i == len(blocks) - 1 else 0)
        cv = _compress(cv, block.ljust(64, b"\0"), len(block), flags)
    return b"".join(w.to_bytes(4, "little") for w in cv).hex()


# sanitize_object_key_for_filename's set: CONTROLS plus these, and every non-ASCII byte (percent_encoding
# always encodes those), as %XX in upper case.
_ENCODED = set(range(0x20)) | {0x7F} | set(b' /\\:*?"<>|%')


def sanitized(key, suffix):
    raw = key.encode("utf-8")
    enc = "".join("%%%02X" % b if (b >= 0x80 or b in _ENCODED) else chr(b) for b in raw)
    if len(enc) > 200:
        return blake3_hex(raw) + suffix
    return enc + suffix


def main(argv):
    if len(argv) != 5:
        sys.stderr.write("usage: shardpath.py BASE NAMESPACE OBJECT_KEY SUFFIX\n")
        return 2
    base, namespace, key, suffix = argv[1:]
    try:
        h = blake3_hex(key.encode("utf-8"))
    except ValueError as e:
        sys.stderr.write("shardpath.py: %s\n" % e)
        return 2
    print("%s/%s/%s/%s/%s" % (base.rstrip("/"), namespace, h[:2], h[2:5], sanitized(key, suffix)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
