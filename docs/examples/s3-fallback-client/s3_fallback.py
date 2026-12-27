# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0
"""Send S3 requests through Hybrid Cache for Amazon S3, and send them to S3
directly when the proxy cannot be reached.

    from s3_fallback import FallbackS3Client

    s3 = FallbackS3Client(proxy_url="https://<proxy-host>:3129",
                          region_name="<region>")
    obj = s3.get_object(Bucket="<bucket>", Key="<key>")
    data = obj["Body"].read()
    print(s3.stats())

Every S3 API method of a boto3 S3 client is available on FallbackS3Client.
Paginators, waiters, presigned URLs and the managed transfer methods
(upload_file, download_file and their variants) are not covered; see README.md.
"""

from __future__ import annotations

import logging
import re
import threading
import time
from collections.abc import Callable, Iterator
from typing import Any

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, HTTPClientError, IncompleteReadError
from botocore.exceptions import ConnectionError as BotoConnectionError

__all__ = ["FallbackS3Client"]

logger = logging.getLogger(__name__)

# Failures to reach the proxy or to complete an exchange with it: connection
# refused, connect timeout, TLS failure, proxy error, read timeout, connection
# closed. botocore raises a subclass of one of these two for each.
CONNECT_ERRORS = (BotoConnectionError,)
TRANSPORT_ERRORS = (BotoConnectionError, HTTPClientError)
# Failures while reading a response body that has already started.
STREAM_ERRORS = (BotoConnectionError, HTTPClientError, IncompleteReadError)

_READ_OPERATION = re.compile(r"^(Get|Head|List)[A-Z]")
_REGION = re.compile(r"^[a-z0-9-]{1,32}$")
_CONTENT_RANGE = re.compile(r"^bytes (\d+)-(\d+)/(\d+|\*)$")
_CHUNK = 1024 * 1024
_MAX_RESUMES = 3

# GetObject parameters that select what the resumed request must not change,
# or that the resumed request sets itself.
_RESUME_DROP = {
    "Range",
    "PartNumber",
    "IfMatch",
    "IfNoneMatch",
    "IfModifiedSince",
    "IfUnmodifiedSince",
    "ChecksumMode",
}


def _headers(response: Any) -> dict[str, str]:
    """Lower-cased response headers from a parsed response or a ClientError."""
    if isinstance(response, ClientError):
        response = response.response
    meta = (response or {}).get("ResponseMetadata", {})
    return {k.lower(): v for k, v in meta.get("HTTPHeaders", {}).items()}


def _is_proxy_error_status(status: int, headers: dict[str, str]) -> bool:
    """True for a 5xx the proxy generated itself.

    The proxy passes S3's own error responses through, and those carry S3's
    x-amz-request-id header. A 5xx without it came from the proxy (for example
    502 when the proxy cannot reach S3, or 503 when it sheds load), so S3 itself
    may be healthy and the request is worth sending direct.
    """
    return status >= 500 and "x-amz-request-id" not in headers


class _Breaker:
    """After a proxy failure, send everything direct for open_seconds, then let
    one request try the proxy again."""

    def __init__(
        self, open_seconds: float, clock: Callable[[], float] = time.monotonic
    ):
        self._open_seconds = open_seconds
        self._clock = clock
        self._lock = threading.Lock()
        self._open_until = 0.0
        self._probing = False

    def allow_proxy(self) -> bool:
        with self._lock:
            if self._open_until == 0.0:
                return True
            if self._clock() < self._open_until or self._probing:
                return False
            self._probing = True  # this caller is the one probe
            return True

    def record(self, proxy_healthy: bool) -> None:
        with self._lock:
            self._probing = False
            self._open_until = (
                0.0 if proxy_healthy else self._clock() + self._open_seconds
            )


class _ResumingBody:
    """A GetObject body that continues from S3 directly if the proxy's stream
    breaks part-way. The continuation is a ranged GET conditioned on the
    original ETag, so bytes from two versions of an object are never joined:
    if the object changed, the read fails with S3's 412 PreconditionFailed."""

    def __init__(
        self, body: Any, resume: Callable[[int], Any], on_resume: Callable[[], None]
    ):
        self._body = body
        self._resume = resume
        self._on_resume = on_resume
        self._pos = 0
        self._resumes = 0

    def read(self, amt: int | None = None) -> bytes:
        if amt is None:
            parts = []
            while True:
                chunk = self.read(_CHUNK)
                if not chunk:
                    return b"".join(parts)
                parts.append(chunk)
        while True:
            try:
                data = self._body.read(amt)
            except STREAM_ERRORS as err:
                if self._resumes >= _MAX_RESUMES:
                    raise
                self._resumes += 1
                logger.warning(
                    "proxy stream broke at byte %d (%s); continuing from S3 directly",
                    self._pos,
                    type(err).__name__,
                )
                self._close_quietly()
                self._body = self._resume(self._pos)
                self._on_resume()
                continue
            self._pos += len(data)
            return data

    def iter_chunks(self, chunk_size: int = 1024) -> Iterator[bytes]:
        while True:
            chunk = self.read(chunk_size)
            if not chunk:
                return
            yield chunk

    def iter_lines(
        self, chunk_size: int = 1024, keepends: bool = False
    ) -> Iterator[bytes]:
        pending = b""
        for chunk in self.iter_chunks(chunk_size):
            lines = (pending + chunk).splitlines(True)
            for line in lines[:-1]:
                yield line.splitlines(keepends)[0]
            pending = lines[-1]
        if pending:
            yield pending.splitlines(keepends)[0]

    def __iter__(self) -> Iterator[bytes]:
        return self.iter_chunks()

    def close(self) -> None:
        self._close_quietly()

    def _close_quietly(self) -> None:
        try:
            self._body.close()
        except Exception:  # noqa: BLE001, S110 - closing a broken stream may fail; nothing to do
            pass

    def __enter__(self) -> _ResumingBody:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


class FallbackS3Client:
    """A boto3 S3 client that prefers Hybrid Cache for Amazon S3 and falls back
    to S3 directly.

    proxy_url            The TLS proxy listener, "https://<proxy-host>:3129". Do not put
                         credentials in it.
    allow_plaintext_proxy
                         Accept an "http://<proxy-host>:3128" proxy_url (default False).
                         Requests then reach the proxy unencrypted, so use it only
                         for a proxy on the same host (loopback) or for local
                         testing.
    region_name          The bucket's Region.
    session              A boto3.Session to take credentials from. Default: a new one.
    connect_timeout      Seconds to wait for a connection to the proxy (default 2).
                         botocore's own default is 60, which a hung proxy would
                         add to a request before the fallback runs.
    read_timeout         Seconds to wait for data from the proxy (default 60).
    fallback_writes      Also send writes direct when the proxy fails (default
                         False). A write sent direct is not seen by the proxy, so
                         other clients reading through it can get the previous
                         version until its get_ttl expires; see README.md.
    open_seconds         How long to send everything direct after a proxy failure
                         before trying the proxy again (default 30).
    config               A botocore Config applied to both clients. Its proxy,
                         timeout and user-agent settings are overridden.
    on_event             Called with a dict for every request and fallback, for
                         exporting to your own metrics system.
    proxied_endpoint_url Default "http://s3.{region}.amazonaws.com". The http://
                         scheme only tells botocore to hand the request to the
                         proxy for caching rather than tunnel through it. Nothing
                         is sent in cleartext: the request travels inside the TLS
                         connection to the proxy, and the proxy connects to S3
                         over verified TLS.
    direct_endpoint_url  Default: S3's own https:// endpoint for the Region.
    """

    def __init__(
        self,
        proxy_url: str,
        region_name: str,
        *,
        session: boto3.Session | None = None,
        connect_timeout: float = 2.0,
        read_timeout: float = 60.0,
        fallback_writes: bool = False,
        open_seconds: float = 30.0,
        config: Config | None = None,
        on_event: Callable[[dict[str, Any]], None] | None = None,
        proxied_endpoint_url: str | None = None,
        direct_endpoint_url: str | None = None,
        allow_plaintext_proxy: bool = False,
    ):
        if not re.match(r"^https?://[^/@\s]+$", proxy_url or ""):
            raise ValueError(
                "proxy_url must be https://host:port, with no path and no credentials"
            )
        if proxy_url.startswith("http://") and not allow_plaintext_proxy:
            raise ValueError(
                "proxy_url is http://, so requests would reach the proxy unencrypted. "
                "Use the TLS proxy listener (https://host:3129), or pass "
                "allow_plaintext_proxy=True for a proxy on the same host"
            )
        if not _REGION.match(region_name or ""):
            raise ValueError(f"invalid region_name: {region_name!r}")
        if not proxied_endpoint_url:
            proxied_endpoint_url = f"http://s3.{region_name}.amazonaws.com"
        if not proxied_endpoint_url.startswith("http://"):
            raise ValueError(
                "proxied_endpoint_url must be http://; with https:// the client "
                "tunnels through the proxy and nothing is cached"
            )

        session = session or boto3.Session()
        base = config or Config()
        proxied_config = base.merge(
            Config(
                proxies={"http": proxy_url},
                connect_timeout=connect_timeout,
                read_timeout=read_timeout,
                user_agent_extra="s3-proxy-fallback/1 path/proxy",
            )
        )
        # proxies={} stops the direct client picking up HTTP_PROXY / HTTPS_PROXY
        # from the environment, which would route it through the proxy too.
        direct_config = base.merge(
            Config(
                proxies={},
                user_agent_extra="s3-proxy-fallback/1 path/direct",
            )
        )
        self._proxied = session.client(
            "s3",
            region_name=region_name,
            endpoint_url=proxied_endpoint_url,
            config=proxied_config,
        )
        self._direct = session.client(
            "s3",
            region_name=region_name,
            endpoint_url=direct_endpoint_url,
            config=direct_config,
        )
        # botocore would otherwise retry an unreachable proxy several times
        # before giving up. Returning False from the first needs-retry handler
        # stops that for proxy failures only; S3's own throttling and errors
        # passed through the proxy keep botocore's normal retries.
        self._proxied.meta.events.register_first(
            "needs-retry.s3", self._no_retry_on_proxy_failure
        )

        self._fallback_writes = fallback_writes
        self._breaker = _Breaker(open_seconds)
        self._on_event = on_event
        self._lock = threading.Lock()
        self._stats: dict[str, Any] = {
            "proxy_requests": 0,
            "cache_hits": 0,
            "cache_hit_bytes": 0,
            "proxy_bytes": 0,
            "direct_requests": 0,
            "direct_bytes": 0,
            "fallbacks": {},
        }

    # --- public surface -------------------------------------------------

    def stats(self) -> dict[str, Any]:
        """A snapshot of the counters. Bytes are response Content-Length values."""
        with self._lock:
            snap = dict(self._stats)
            snap["fallbacks"] = dict(self._stats["fallbacks"])
            return snap

    @property
    def proxied_client(self) -> Any:
        return self._proxied

    @property
    def direct_client(self) -> Any:
        return self._direct

    def __getattr__(self, name: str) -> Any:
        # Only reached for names not defined on this class.
        if name.startswith("_"):
            raise AttributeError(name)
        api_name = self._proxied.meta.method_to_api_mapping.get(name)
        if api_name is None:
            raise AttributeError(
                f"{name!r} is not an S3 API operation; use .proxied_client or "
                f".direct_client for paginators, waiters and managed transfers"
            )

        def call(**kwargs: Any) -> Any:
            return self._call(name, api_name, kwargs)

        call.__name__ = name
        return call

    # --- internals ------------------------------------------------------

    def _call(self, method: str, api_name: str, kwargs: dict[str, Any]) -> Any:
        is_read = bool(_READ_OPERATION.match(api_name))
        may_fall_back = is_read or self._fallback_writes

        if not self._breaker.allow_proxy():
            if may_fall_back:
                return self._direct_call(
                    method, api_name, kwargs, reason="circuit-open"
                )
            # Writes do not fall back: let this one try the proxy and fail or
            # succeed on its own.

        body_pos = self._body_position(kwargs)
        try:
            response = getattr(self._proxied, method)(**kwargs)
        except TRANSPORT_ERRORS as err:
            self._breaker.record(False)
            reason = "connect" if isinstance(err, CONNECT_ERRORS) else "transport"
            return self._after_proxy_failure(
                method, api_name, kwargs, reason, err, body_pos, may_fall_back
            )
        except ClientError as err:
            status = err.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
            if _is_proxy_error_status(status, _headers(err)):
                self._breaker.record(False)
                return self._after_proxy_failure(
                    method, api_name, kwargs, "proxy-5xx", err, body_pos, may_fall_back
                )
            self._breaker.record(True)  # the proxy answered; S3's answer stands
            raise
        except Exception:
            # Not a proxy failure (for example a parameter validation error),
            # but always settle the breaker so a probe is never left pending.
            self._breaker.record(True)
            raise

        self._breaker.record(True)
        hit = _headers(response).get("x-cache", "").upper() == "HIT"
        size = (response.get("ContentLength", 0) or 0) if api_name == "GetObject" else 0
        with self._lock:
            self._stats["proxy_requests"] += 1
            self._stats["proxy_bytes"] += size
            if hit:
                self._stats["cache_hits"] += 1
                self._stats["cache_hit_bytes"] += size
        self._emit(
            {"path": "proxy", "operation": api_name, "cache_hit": hit, "bytes": size}
        )

        if api_name == "GetObject" and "Body" in response:
            resume = self._resume_plan(kwargs, response)
            if resume is not None:
                response["Body"] = _ResumingBody(
                    response["Body"],
                    resume,
                    lambda: self._count_fallback("mid-body", api_name),
                )
        return response

    def _after_proxy_failure(
        self,
        method: str,
        api_name: str,
        kwargs: dict[str, Any],
        reason: str,
        err: Exception,
        body_pos: int | None,
        may_fall_back: bool,
    ) -> Any:
        if not may_fall_back:
            raise err
        if body_pos is not None:
            kwargs["Body"].seek(body_pos)
        elif self._has_unrewindable_body(kwargs):
            raise err
        logger.warning(
            "proxy failed for %s (%s: %s); sending it to S3 directly",
            api_name,
            reason,
            type(err).__name__,
        )
        return self._direct_call(method, api_name, kwargs, reason=reason)

    def _direct_call(
        self, method: str, api_name: str, kwargs: dict[str, Any], reason: str
    ) -> Any:
        self._count_fallback(reason, api_name)
        response = getattr(self._direct, method)(**kwargs)
        size = (response.get("ContentLength", 0) or 0) if api_name == "GetObject" else 0
        with self._lock:
            self._stats["direct_requests"] += 1
            self._stats["direct_bytes"] += size
        self._emit(
            {"path": "direct", "operation": api_name, "reason": reason, "bytes": size}
        )
        return response

    def _count_fallback(self, reason: str, api_name: str) -> None:
        with self._lock:
            fallbacks = self._stats["fallbacks"]
            fallbacks[reason] = fallbacks.get(reason, 0) + 1
        if reason == "mid-body":
            self._emit({"path": "direct", "operation": api_name, "reason": reason})

    def _emit(self, event: dict[str, Any]) -> None:
        if self._on_event is None:
            return
        try:
            self._on_event(event)
        except Exception:
            logger.exception("on_event callback raised")

    def _resume_plan(
        self, kwargs: dict[str, Any], response: dict[str, Any]
    ) -> Callable[[int], Any] | None:
        etag = response.get("ETag")
        length = response.get("ContentLength") or 0
        if not etag or length <= 0:
            return None
        start = 0
        content_range = response.get("ContentRange")
        if content_range:
            match = _CONTENT_RANGE.match(content_range)
            if not match:
                return None
            start, end = int(match.group(1)), int(match.group(2))
        else:
            end = length - 1
        if not etag.startswith('"'):
            etag = f'"{etag}"'
        params = {k: v for k, v in kwargs.items() if k not in _RESUME_DROP}

        def resume(offset: int) -> Any:
            if start + offset > end:
                raise IncompleteReadError(actual_bytes=offset, expected_bytes=length)
            result = self._direct.get_object(
                Range=f"bytes={start + offset}-{end}", IfMatch=etag, **params
            )
            with self._lock:
                self._stats["direct_requests"] += 1
                self._stats["direct_bytes"] += result.get("ContentLength", 0) or 0
            return result["Body"]

        return resume

    @staticmethod
    def _body_position(kwargs: dict[str, Any]) -> int | None:
        body = kwargs.get("Body")
        if body is None or isinstance(body, (bytes, bytearray, str)):
            return None
        try:
            if body.seekable():
                return body.tell()
        except (AttributeError, OSError, ValueError):
            pass
        return None

    @staticmethod
    def _has_unrewindable_body(kwargs: dict[str, Any]) -> bool:
        body = kwargs.get("Body")
        return body is not None and not isinstance(body, (bytes, bytearray, str))

    @staticmethod
    def _no_retry_on_proxy_failure(
        caught_exception: Any = None, response: Any = None, **_: Any
    ) -> bool | None:
        if isinstance(caught_exception, TRANSPORT_ERRORS):
            return False
        if response is not None:
            http_response = response[0]
            headers = {k.lower(): v for k, v in http_response.headers.items()}
            if _is_proxy_error_status(http_response.status_code, headers):
                return False
        return None
