//! A real `HttpProxy` in front of a mock origin on loopback, for tests that need cached
//! ranges on disk.
//!
//! Cached state is made the way production makes it: a ranged or part-numbered GET that misses
//! is forwarded to the origin, and the range fill the request path starts publishes the `.bin`,
//! journals it and credits it. Nothing here writes a range file, a `.meta` or a journal line
//! itself.
//!
//! The origin keys objects by the raw request path (`/bucket/key`, percent-encoding as the
//! client sent it), answers `Range` and `partNumber` (a two-part object), and counts the GET and
//! HEAD requests that reach it per path.
// Each test file includes this module and uses part of it.
#![expect(
    dead_code,
    reason = "each test file that includes the rig uses a different part of it"
)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{combinators::BoxBody, BodyExt, Full, StreamBody};
use hyper::body::Frame;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use tempfile::TempDir;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, Semaphore};

use s3_proxy::cache::{CacheEvictionAlgorithm, CacheManager};
use s3_proxy::cache_types::RangeLookupPurpose;
use s3_proxy::config::{Config, UpstreamOverrideConfig, UpstreamScheme};
use s3_proxy::disk_cache::DiskCacheManager;
use s3_proxy::http_proxy::HttpProxy;
use s3_proxy::inflight_tracker::InFlightTracker;
use s3_proxy::range_handler::RangeHandler;
use s3_proxy::s3_client::S3Client;
use s3_proxy::S3ClientApi;

pub const AUTH: &str = "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20260101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=0000"; // gitleaks:allow

/// Bound on one request or one wait for a fill to land.
pub const STEP: Duration = Duration::from_secs(20);

/// S3's `500 InternalError` document: a request S3 may or may not have processed.
pub const INTERNAL_ERROR: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InternalError</Code><Message>We encountered an internal error. Please try again.</Message><RequestId>4442587FB7D0A2F9</RequestId></Error>";

/// S3's `503 SlowDown` document: a request S3 refused for its rate.
pub const SLOW_DOWN: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message><RequestId>4442587FB7D0A2FA</RequestId></Error>";

/// A `5xx` body with no error code in it.
pub const NO_CODE: &str = "upstream failure";

/// Position-dependent bytes: `* 3` is injective modulo 256, so no two offsets in one period
/// carry the same byte and a window read from the wrong offset cannot equal the window asked
/// for.
pub fn object_bytes(len: usize) -> Bytes {
    Bytes::from(
        (0..len)
            .map(|i| ((i % 251) as u8).wrapping_mul(3))
            .collect::<Vec<u8>>(),
    )
}

/// The ETag the origin answers for `raw_path`.
pub fn etag_of(raw_path: &str) -> String {
    format!("\"etag-{}\"", raw_path.replace('/', "-"))
}

/// A GET or HEAD's `If-None-Match` and `Referer`, as the origin received them.
pub type ConditionalReferer = (Option<String>, Option<String>);
#[derive(Default)]
struct MockState {
    objects: HashMap<String, Bytes>,
    hits: HashMap<String, usize>,
    /// The ETag every response carries, when set; otherwise [`etag_of`] the request path.
    etag: Option<String>,
    /// Answer `x-amz-te: append-md5` with a trailer that is not the MD5 of the bytes before it.
    corrupt_trailer: bool,
    /// The status and body every request other than GET and HEAD is answered with; `None`
    /// answers them `501`.
    write_reply: Option<(u16, String)>,
    /// The `ETag` header `write_reply`'s response carries, when set, as S3's answer to a PUT does.
    write_etag: Option<String>,
    /// Every request other than GET and HEAD that reached the origin: method and path.
    writes: Vec<(String, String)>,
    /// The `Referer` of each request in `writes`, in order.
    write_referers: Vec<Option<String>>,
    /// Add `x-amz-request-id` and `x-amz-id-2` to every GET and HEAD answer, as S3 does.
    request_ids: bool,
    /// Answer a GET or HEAD whose `If-None-Match` names the current ETag `304`.
    honour_if_none_match: bool,
    /// Evaluate a GET's or HEAD's `If-Match` as S3 does, before `If-None-Match`: `*` holds for
    /// any object, a list holds when one strong member is the current ETag, and a weak member
    /// never holds. One that fails is answered `412 PreconditionFailed`, with no `ETag`.
    honour_if_match: bool,
    /// The status and body every GET and HEAD is answered with, when set.
    get_reply: Option<(u16, String)>,
    /// Hold the next GET or HEAD answer to this path, once computed, until the gate resumes.
    hold: Option<(String, Arc<HoldGate>)>,
    /// The `If-None-Match` of each GET and HEAD that reached the origin, per path, in order
    /// (`None` for a request without one).
    if_none_match: HashMap<String, Vec<Option<String>>>,
    /// The `(If-None-Match, Referer)` of each GET and HEAD that reached the origin, per path,
    /// in order.
    conditional_referers: HashMap<String, Vec<ConditionalReferer>>,
    /// Answer CreateMultipartUpload with upload ID [`UPLOAD_ID`] and UploadPart `200` with ETag
    /// `"part-etag-N"`, ahead of `write_reply`.
    stage_uploads: bool,
    /// Cut the body of a `200` to a GET with no `Range` and no `partNumber` after this many
    /// bytes, then fail it, as an upstream break mid-body does.
    cut_whole_get: Option<usize>,
    /// The same for a `206` (a ranged or `partNumber` GET).
    cut_partial_get: Option<usize>,
    /// The `Last-Modified` every GET and HEAD answer carries; `None` sends
    /// [`DEFAULT_LAST_MODIFIED`].
    last_modified: Option<String>,
    /// Answer a `partNumber` GET with no `Content-Range`.
    part_without_content_range: bool,
    /// The `Last-Modified` header `write_reply`'s response carries, when set.
    write_last_modified: Option<String>,
}

/// The `Last-Modified` the origin sends unless a test sets another.
pub const DEFAULT_LAST_MODIFIED: &str = "Wed, 01 Jan 2025 00:00:00 GMT";

/// The upload ID the origin gives every CreateMultipartUpload while it stages uploads.
pub const UPLOAD_ID: &str = "upload-1";

/// A held answer ([`MockOrigin::hold_next`]): `reached` fires once the answer is computed, and
/// the answer is sent once `resume` is notified.
#[derive(Default)]
pub struct HoldGate {
    pub reached: tokio::sync::Notify,
    pub resume: tokio::sync::Notify,
}

/// Whether an `If-Match` value holds for an object whose ETag is `etag`, as S3 evaluates it.
fn if_match_holds(value: &str, etag: &str) -> bool {
    let value = value.trim();
    value == "*"
        || value
            .split(',')
            .map(str::trim)
            .any(|tag| !tag.starts_with("W/") && tag == etag)
}

/// The origin. Clone shares state.
#[derive(Clone, Default)]
pub struct MockOrigin {
    state: Arc<Mutex<MockState>>,
}

/// `bytes=A-B`, `bytes=A-` and `bytes=-N` against a known length.
fn parse_range(spec: &str, total: usize) -> Option<(usize, usize)> {
    let spec = spec.trim().strip_prefix("bytes=")?;
    let (first, last) = spec.split_once('-')?;
    let (start, end) = match (first.trim().is_empty(), last.trim().is_empty()) {
        (false, false) => (
            first.trim().parse::<usize>().ok()?,
            last.trim().parse::<usize>().ok()?.min(total - 1),
        ),
        (false, true) => (first.trim().parse::<usize>().ok()?, total - 1),
        (true, false) => (
            total.saturating_sub(last.trim().parse::<usize>().ok()?),
            total - 1,
        ),
        (true, true) => return None,
    };
    (start < total && start <= end).then_some((start, end))
}

impl MockOrigin {
    /// Store `data` under `raw_path` (for example `/bucket/key`).
    pub fn put_bytes(&self, raw_path: &str, data: Bytes) {
        self.state
            .lock()
            .unwrap()
            .objects
            .insert(raw_path.to_string(), data);
    }

    /// Store [`object_bytes`] of `len` under `raw_path` and return them.
    pub fn put(&self, raw_path: &str, len: usize) -> Bytes {
        let data = object_bytes(len);
        self.put_bytes(raw_path, data.clone());
        data
    }

    /// Answer every request with `etag`, for a test that describes the same object version to
    /// another origin.
    pub fn set_etag(&self, etag: &str) {
        self.state.lock().unwrap().etag = Some(etag.to_string());
    }

    /// Send a wrong MD5 as the `append-md5` trailer from now on.
    pub fn set_corrupt_trailer(&self, on: bool) {
        self.state.lock().unwrap().corrupt_trailer = on;
    }

    /// GET and HEAD requests that reached the origin for `raw_path`.
    pub fn hits(&self, raw_path: &str) -> usize {
        *self.state.lock().unwrap().hits.get(raw_path).unwrap_or(&0)
    }

    /// Answer every request other than GET and HEAD with `status` and `body` from now on
    /// (`None` restores `501`). The object is not changed: a test that wants the write applied
    /// changes it itself.
    pub fn set_write_reply(&self, reply: Option<(u16, &str)>) {
        self.state.lock().unwrap().write_reply = reply.map(|(s, b)| (s, b.to_string()));
    }

    /// Add an `ETag` header to the reply [`Self::set_write_reply`] sets, as S3 does to a PUT's
    /// `200`: without one the proxy does not cache the PUT (`None` removes it).
    pub fn set_write_etag(&self, etag: Option<&str>) {
        self.state.lock().unwrap().write_etag = etag.map(str::to_string);
    }
    /// Requests other than GET and HEAD that reached the origin, as `(method, path)`.
    pub fn writes(&self) -> Vec<(String, String)> {
        self.state.lock().unwrap().writes.clone()
    }
    /// The `Referer` of each request [`Self::writes`] lists, in the same order.
    pub fn write_referers(&self) -> Vec<Option<String>> {
        self.state.lock().unwrap().write_referers.clone()
    }
    /// Add `x-amz-request-id` and `x-amz-id-2` to every GET and HEAD answer from now on.
    pub fn set_request_ids(&self, on: bool) {
        self.state.lock().unwrap().request_ids = on;
    }

    /// Answer a GET or HEAD whose `If-None-Match` names the current ETag `304`, from now on.
    /// Evaluate `If-Match` as S3 does from now on ([`MockState::honour_if_match`]).
    pub fn set_honour_if_match(&self, on: bool) {
        self.state.lock().unwrap().honour_if_match = on;
    }
    /// Answer every GET and HEAD with `status` and `body` from now on, or as usual for `None`.
    pub fn set_get_reply(&self, reply: Option<(u16, &str)>) {
        self.state.lock().unwrap().get_reply = reply.map(|(s, b)| (s, b.to_string()));
    }
    /// Hold the next GET or HEAD answer to `raw_path`, computed from the object as it is when
    /// the request arrives, until the returned gate resumes.
    pub fn hold_next(&self, raw_path: &str) -> Arc<HoldGate> {
        let gate = Arc::new(HoldGate::default());
        self.state.lock().unwrap().hold = Some((raw_path.to_string(), Arc::clone(&gate)));
        gate
    }
    pub fn set_honour_if_none_match(&self, on: bool) {
        self.state.lock().unwrap().honour_if_none_match = on;
    }

    /// The `If-None-Match` of each GET and HEAD that reached the origin for `raw_path`.
    pub fn if_none_match(&self, raw_path: &str) -> Vec<Option<String>> {
        self.state
            .lock()
            .unwrap()
            .if_none_match
            .get(raw_path)
            .cloned()
            .unwrap_or_default()
    }

    /// The `(If-None-Match, Referer)` of each GET and HEAD that reached the origin for
    /// `raw_path`.
    pub fn conditional_referers(&self, raw_path: &str) -> Vec<ConditionalReferer> {
        self.state
            .lock()
            .unwrap()
            .conditional_referers
            .get(raw_path)
            .cloned()
            .unwrap_or_default()
    }
    /// Remove `raw_path`, so a GET or HEAD of it is answered `404 NoSuchKey`.
    pub fn remove(&self, raw_path: &str) {
        self.state.lock().unwrap().objects.remove(raw_path);
    }

    /// Answer CreateMultipartUpload and UploadPart from now on, so a client can stage an upload
    /// (see `MockState::stage_uploads`).
    pub fn set_stage_uploads(&self, on: bool) {
        self.state.lock().unwrap().stage_uploads = on;
    }
    /// Cut every whole-object `200` GET body after `cut` bytes from now on (see
    /// `MockState::cut_whole_get`); `None` sends bodies whole.
    pub fn set_cut_whole_get(&self, cut: Option<usize>) {
        self.state.lock().unwrap().cut_whole_get = cut;
    }
    /// Cut every `206` GET body after `cut` bytes from now on; `None` sends bodies whole.
    pub fn set_cut_partial_get(&self, cut: Option<usize>) {
        self.state.lock().unwrap().cut_partial_get = cut;
    }
    /// Answer every GET and HEAD with this `Last-Modified` from now on.
    pub fn set_last_modified(&self, last_modified: &str) {
        self.state.lock().unwrap().last_modified = Some(last_modified.to_string());
    }
    /// Answer `partNumber` GETs with no `Content-Range` from now on.
    pub fn set_part_without_content_range(&self, on: bool) {
        self.state.lock().unwrap().part_without_content_range = on;
    }
    /// Add a `Last-Modified` header to the reply [`Self::set_write_reply`] sets.
    pub fn set_write_last_modified(&self, last_modified: Option<&str>) {
        self.state.lock().unwrap().write_last_modified = last_modified.map(str::to_string);
    }
    /// [`Self::handle`], with the body cut when `MockState::cut_whole_get` or
    /// `MockState::cut_partial_get` applies.
    async fn handle_cut(
        self,
        req: Request<Incoming>,
    ) -> Result<Response<BoxBody<Bytes, std::io::Error>>, hyper::Error> {
        let (cut_whole, cut_partial) = {
            let st = self.state.lock().unwrap();
            (st.cut_whole_get, st.cut_partial_get)
        };
        let is_get = req.method() == Method::GET;
        let whole_get = is_get
            && req.headers().get("range").is_none()
            && !req.uri().query().unwrap_or("").contains("partNumber=");
        let (parts, body) = self.handle(req).await?.into_parts();
        let cut = match parts.status {
            StatusCode::OK if whole_get => cut_whole,
            StatusCode::PARTIAL_CONTENT if is_get => cut_partial,
            _ => None,
        };
        let body = match cut {
            Some(cut) => {
                let bytes = match body.collect().await {
                    Ok(collected) => collected.to_bytes(),
                    Err(never) => match never {},
                };
                let head = bytes.slice(..cut.min(bytes.len()));
                if parts.status == StatusCode::PARTIAL_CONTENT {
                    // The break comes after the head and the first bytes are on the wire, so
                    // the proxy has S3's headers before the body fails.
                    let frames = futures::stream::unfold(0u8, move |step| {
                        let head = head.clone();
                        async move {
                            match step {
                                0 => Some((Ok(Frame::data(head)), 1)),
                                1 => {
                                    tokio::time::sleep(Duration::from_millis(200)).await;
                                    Some((Err(std::io::Error::other("the mock cut the body")), 2))
                                }
                                _ => None,
                            }
                        }
                    });
                    StreamBody::new(frames).boxed()
                } else {
                    let frames: Vec<Result<Frame<Bytes>, std::io::Error>> = vec![
                        Ok(Frame::data(head)),
                        Err(std::io::Error::other("the mock cut the body")),
                    ];
                    StreamBody::new(futures::stream::iter(frames)).boxed()
                }
            }
            _ => body.map_err(|never| match never {}).boxed(),
        };
        Ok(Response::from_parts(parts, body))
    }

    async fn handle(self, req: Request<Incoming>) -> Result<Response<Full<Bytes>>, hyper::Error> {
        let method = req.method().clone();
        let path = req.uri().path().to_string();
        let query = req.uri().query().unwrap_or("").to_string();
        let part_number = req.uri().query().and_then(|q| {
            q.split('&')
                .find_map(|p| p.strip_prefix("partNumber=")?.parse::<usize>().ok())
        });
        let range_header = req
            .headers()
            .get("range")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string());
        let header_is = |name: &str, value: &str| {
            req.headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| v.eq_ignore_ascii_case(value))
        };
        let append_md5 = header_is("x-amz-te", "append-md5");
        let referer = req
            .headers()
            .get("referer")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string());
        let checksum_mode = header_is("x-amz-checksum-mode", "ENABLED");
        let if_none_match = req
            .headers()
            .get("if-none-match")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string());
        let if_match = req
            .headers()
            .get("if-match")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string());
        let _body = req.into_body().collect().await?.to_bytes();
        if method != Method::GET && method != Method::HEAD {
            let (reply, stage_uploads, write_etag) = {
                let mut st = self.state.lock().unwrap();
                st.writes.push((method.to_string(), path.clone()));
                st.write_referers.push(referer.clone());
                (
                    st.write_reply.clone(),
                    st.stage_uploads,
                    st.write_etag.clone(),
                )
            };
            let has = |name: &str| query.split('&').any(|p| p.split('=').next() == Some(name));
            if stage_uploads && method == Method::POST && has("uploads") {
                let xml = format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>{}</Key><UploadId>{UPLOAD_ID}</UploadId></InitiateMultipartUploadResult>",
                    path.trim_start_matches("/bucket/")
                );
                return Ok(Response::builder()
                    .status(StatusCode::OK)
                    .header("content-type", "application/xml")
                    .header("content-length", xml.len().to_string())
                    .body(Full::new(Bytes::from(xml)))
                    .unwrap());
            }
            if stage_uploads && method == Method::PUT && has("uploadId") {
                if let Some(n) = part_number {
                    return Ok(Response::builder()
                        .status(StatusCode::OK)
                        .header("etag", format!("\"part-etag-{n}\""))
                        .header("content-length", "0")
                        .body(Full::new(Bytes::new()))
                        .unwrap());
                }
            }
            return Ok(match reply {
                Some((status, body)) => {
                    let mut reply = Response::builder()
                        .status(status)
                        .header("content-type", "application/xml")
                        .header("content-length", body.len().to_string());
                    if let Some(etag) = write_etag {
                        reply = reply.header("etag", etag);
                    }
                    if let Some(lm) = self.state.lock().unwrap().write_last_modified.clone() {
                        reply = reply.header("last-modified", lm);
                    }
                    reply.body(Full::new(Bytes::from(body))).unwrap()
                }
                None => Response::builder()
                    .status(StatusCode::NOT_IMPLEMENTED)
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            });
        }
        let (data, etag, corrupt_trailer, honour_if_none_match, honour_if_match, get_reply, hold) = {
            let mut st = self.state.lock().unwrap();
            let hold = match &st.hold {
                Some((held, _)) if *held == path => st.hold.take().map(|(_, gate)| gate),
                _ => None,
            };
            *st.hits.entry(path.clone()).or_insert(0) += 1;
            st.if_none_match
                .entry(path.clone())
                .or_default()
                .push(if_none_match.clone());
            st.conditional_referers
                .entry(path.clone())
                .or_default()
                .push((if_none_match.clone(), referer.clone()));
            (
                st.objects.get(&path).cloned(),
                st.etag.clone().unwrap_or_else(|| etag_of(&path)),
                st.corrupt_trailer,
                st.honour_if_none_match,
                st.honour_if_match,
                st.get_reply.clone(),
                hold,
            )
        };
        if let Some(gate) = hold {
            gate.reached.notify_one();
            gate.resume.notified().await;
        }
        if let Some((status, body)) = get_reply {
            return Ok(Response::builder()
                .status(status)
                .header("content-type", "application/xml")
                .header("content-length", body.len().to_string())
                .body(Full::new(Bytes::from(body)))
                .unwrap());
        }
        let Some(data) = data else {
            let xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>NoSuchKey</Code><Message>gone</Message></Error>";
            return Ok(Response::builder()
                .status(StatusCode::NOT_FOUND)
                .header("content-type", "application/xml")
                .header("content-length", xml.len().to_string())
                .body(Full::new(Bytes::from_static(xml.as_bytes())))
                .unwrap());
        };
        if honour_if_match
            && if_match
                .as_deref()
                .is_some_and(|v| !if_match_holds(v, &etag))
        {
            let xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>PreconditionFailed</Code><Message>At least one of the pre-conditions you specified did not hold</Message><Condition>If-Match</Condition></Error>";
            return Ok(Response::builder()
                .status(StatusCode::PRECONDITION_FAILED)
                .header("content-type", "application/xml")
                .header("content-length", xml.len().to_string())
                .body(Full::new(Bytes::from_static(xml.as_bytes())))
                .unwrap());
        }
        if honour_if_none_match && if_none_match.as_deref() == Some(etag.as_str()) {
            return Ok(Response::builder()
                .status(StatusCode::NOT_MODIFIED)
                .header("etag", etag)
                .header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT")
                .body(Full::new(Bytes::new()))
                .unwrap());
        }
        let total = data.len();
        let half = total / 2;
        let range = match part_number {
            Some(1) => Some(format!("bytes=0-{}", half - 1)),
            Some(2) => Some(format!("bytes={}-{}", half, total - 1)),
            _ => range_header,
        };
        let (status, body, content_range) = match range.as_deref() {
            Some(spec) => match parse_range(spec, total) {
                Some((start, end)) => (
                    StatusCode::PARTIAL_CONTENT,
                    data.slice(start..=end),
                    Some(format!("bytes {}-{}/{}", start, end, total)),
                ),
                None => {
                    return Ok(Response::builder()
                        .status(StatusCode::RANGE_NOT_SATISFIABLE)
                        .header("content-range", format!("bytes */{}", total))
                        .header("content-length", "0")
                        .body(Full::new(Bytes::new()))
                        .unwrap())
                }
            },
            None => (StatusCode::OK, data.clone(), None),
        };
        // S3's answer to `x-amz-te: append-md5` on a GET, as measured in eu-central-1 on
        // 2026-11-14: the body followed by the MD5 of that body, `Content-Length`
        // covering both, and `x-amz-transfer-encoding: append-md5`. A ranged or `partNumber`
        // request is answered `200`, with no `Content-Range` and the slice in
        // `x-amz-content-range`. HEAD ignores the header.
        let (status, body, content_range, amz_content_range) =
            if append_md5 && method == Method::GET {
                use md5::Digest;
                let mut digest = md5::Md5::digest(&body).to_vec();
                if corrupt_trailer {
                    digest[15] ^= 0xff;
                }
                let mut wire = body.to_vec();
                wire.extend_from_slice(&digest);
                (StatusCode::OK, Bytes::from(wire), None, content_range)
            } else {
                (status, body, content_range, None)
            };
        let (last_modified, part_without_content_range) = {
            let st = self.state.lock().unwrap();
            (
                st.last_modified
                    .clone()
                    .unwrap_or_else(|| DEFAULT_LAST_MODIFIED.to_string()),
                st.part_without_content_range,
            )
        };
        let mut builder = Response::builder()
            .status(status)
            .header("content-length", body.len().to_string())
            .header("etag", etag)
            .header("last-modified", last_modified)
            .header("content-type", "application/octet-stream")
            .header("accept-ranges", "bytes");
        if let Some(cr) = content_range {
            if !(part_number.is_some() && part_without_content_range) {
                builder = builder.header("content-range", cr);
            }
        }
        if let Some(cr) = amz_content_range {
            builder = builder.header("x-amz-content-range", cr);
        }
        if append_md5 && method == Method::GET {
            builder = builder.header("x-amz-transfer-encoding", "append-md5");
        }
        if part_number.is_some() {
            builder = builder.header("x-amz-mp-parts-count", "2");
        }
        // Checksum mode, measured the same day: a whole-object GET carries the object's composite checksum,
        // which for this two-part object ends `-2`; a part GET carries that part's checksum,
        // with no suffix; a ranged GET carries none.
        if checksum_mode && method == Method::GET {
            let value = match part_number {
                Some(n) => Some(format!("part{n}-crc32==")),
                None if range.is_none() => Some("whole-crc32==-2".to_string()),
                None => None,
            };
            if let Some(value) = value {
                builder = builder
                    .header("x-amz-checksum-crc32", value)
                    .header("x-amz-checksum-type", "COMPOSITE");
            }
        }
        if self.state.lock().unwrap().request_ids {
            builder = builder
                .header("x-amz-request-id", "FILLER-REQUEST-ID")
                .header("x-amz-id-2", "FILLER-ID-2");
        }
        let body = if method == Method::HEAD {
            Bytes::new()
        } else {
            body
        };
        Ok(builder.body(Full::new(body)).unwrap())
    }

    /// Serve on an ephemeral loopback port until the returned sender is dropped.
    pub async fn spawn(self) -> (SocketAddr, oneshot::Sender<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock");
        let addr = listener.local_addr().unwrap();
        let (tx, mut rx) = oneshot::channel::<()>();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    accept = listener.accept() => {
                        let Ok((stream, _)) = accept else { break };
                        let mock = self.clone();
                        tokio::spawn(async move {
                            let service = service_fn(move |req| mock.clone().handle_cut(req));
                            let _ = http1::Builder::new()
                                .serve_connection(TokioIo::new(stream), service)
                                .await;
                        });
                    }
                    _ = &mut rx => break,
                }
            }
        });
        (addr, tx)
    }
}

/// What the rig builds.
#[derive(Clone)]
pub struct RigOptions {
    /// Run the journal consolidation cycle every 100 ms and fold each seeded fill into its
    /// `.meta`. Off, a fill stays a pending journal `Add`.
    pub consolidate: bool,
    /// Compress cached ranges.
    pub compression: bool,
    /// How long a cached range stays fresh.
    pub get_ttl: Duration,
    /// `cache.write_cache_enabled`.
    pub write_cache: bool,
    /// The Referer the proxy adds to the requests it sends (`server.add_referer_header`), or
    /// `None` for none.
    pub referer: Option<String>,
    /// `cache.download_coordination.enabled`.
    pub download_coordination: bool,
    /// `cache.evaluate_conditions_from_cache`.
    pub evaluate_conditions_from_cache: bool,
    /// How long a cached HEAD entry stays fresh.
    pub head_ttl: Duration,
}
impl Default for RigOptions {
    fn default() -> Self {
        Self {
            consolidate: true,
            compression: true,
            get_ttl: Duration::from_secs(3600),
            referer: None,
            write_cache: true,
            download_coordination: false,
            evaluate_conditions_from_cache: true,
            head_ttl: Duration::from_secs(3600),
        }
    }
}

/// A proxy on loopback in front of a [`MockOrigin`], with the cache the proxy fills.
pub struct Rig {
    pub dir: TempDir,
    pub mock: MockOrigin,
    pub mock_host: String,
    pub proxy: SocketAddr,
    pub disk: Arc<tokio::sync::RwLock<DiskCacheManager>>,
    pub cache_manager: Arc<CacheManager>,
    pub range_handler: Arc<RangeHandler>,
    /// The proxy's metrics manager (cache-bypass counters and the like).
    pub metrics: Arc<tokio::sync::RwLock<s3_proxy::metrics::MetricsManager>>,
    consolidate: bool,
    _mock_shutdown: oneshot::Sender<()>,
    _proxy_shutdown: oneshot::Sender<()>,
}

impl Rig {
    pub async fn new(options: RigOptions) -> Rig {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let mock = MockOrigin::default();
        let (mock_addr, mock_shutdown) = mock.clone().spawn().await;
        let mock_host = format!("127.0.0.1:{}", mock_addr.port());
        let dir = TempDir::new().unwrap();
        let mut config = Config::default();
        config.cache.cache_dir = dir.path().to_path_buf();
        config.cache.write_cache_enabled = options.write_cache;
        config.cache.read_cache_enabled = true;
        config.cache.download_coordination.enabled = options.download_coordination;
        config.cache.evaluate_conditions_from_cache = options.evaluate_conditions_from_cache;
        config.cache.get_ttl = options.get_ttl;
        config.cache.head_ttl = options.head_ttl;
        config.cache.bucket_settings_staleness_threshold = Duration::ZERO;
        config.connection_pool.upstream_overrides.insert(
            mock_host.clone(),
            UpstreamOverrideConfig {
                scheme: UpstreamScheme::Http,
                validate_tls: true,
            },
        );
        let config = Arc::new(config);
        let cache_manager = Arc::new(CacheManager::new_with_shared_storage(
            config.cache.cache_dir.clone(),
            config.cache.max_cache_size,
            CacheEvictionAlgorithm::TinyLFU,
            config.compression.threshold,
            options.compression,
            config.cache.get_ttl,
            config.cache.head_ttl,
            config.cache.put_ttl,
            config.cache.actively_remove_cached_data,
            config.cache.shared_storage.clone(),
            config.cache.write_cache_percent,
            config.cache.write_cache_enabled,
            config.cache.incomplete_upload_ttl,
            config.cache.metadata_cache.clone(),
            config.cache.eviction_trigger_percent,
            config.cache.eviction_target_percent,
            config.cache.read_cache_enabled,
            config.cache.bucket_settings_staleness_threshold,
            config.cache.compression_batch_size,
            config.cache.evaluate_conditions_from_cache,
            config.cache.ram_cache_flush_interval,
            config.connection_pool.upstream_first_byte_timeout,
        ));
        let inflight_ledger = Arc::new(s3_proxy::inflight_ledger::InflightLedger::new(
            config.server.max_inflight_buffer_bytes,
        ));
        let s3_client: Arc<dyn S3ClientApi + Send + Sync> = Arc::new(
            S3Client::new(&config.connection_pool, None)
                .expect("s3 client")
                .with_inflight_ledger(Arc::clone(&inflight_ledger)),
        );
        let disk = Arc::new(tokio::sync::RwLock::new(
            cache_manager.create_configured_disk_cache_manager(),
        ));
        cache_manager.initialize().await.expect("cache init");
        // A signed write waits at most `PUT_ROUTER_READ_BOUND` (250 ms) for the first PUT
        // capacity snapshot and its bucket's origin-marker claim, and past either it is forwarded
        // uncached, skipping the write-cache arm. The snapshot is taken here; each write's claim
        // is settled in `send_to_host`.
        if options.write_cache {
            cache_manager.start_put_usage_refresher().await;
            let warm_up_deadline = std::time::Instant::now() + Duration::from_secs(30);
            while cache_manager.put_capacity_usage().await.is_none() {
                assert!(
                    std::time::Instant::now() < warm_up_deadline,
                    "fixture: no PUT capacity snapshot within 30 s"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        disk.write().await.initialize().await.expect("disk init");
        let range_handler = Arc::new(RangeHandler::new(
            Arc::clone(&cache_manager),
            Arc::clone(&disk),
        ));
        if options.consolidate {
            if let Some(consolidator) = cache_manager.get_journal_consolidator().await {
                tokio::spawn(async move {
                    let mut interval = tokio::time::interval(Duration::from_millis(100));
                    loop {
                        interval.tick().await;
                        let _ = consolidator.run_consolidation_cycle().await;
                    }
                });
            }
        }
        let inflight_tracker = Arc::new(InFlightTracker::new());
        let request_semaphore = Arc::new(Semaphore::new(config.server.max_concurrent_requests));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        let proxy = listener.local_addr().unwrap();
        let (proxy_shutdown, mut rx) = oneshot::channel::<()>();
        let serve_cache_manager = Arc::clone(&cache_manager);
        let serve_range_handler = Arc::clone(&range_handler);
        let metrics = Arc::new(tokio::sync::RwLock::new(
            s3_proxy::metrics::MetricsManager::new(),
        ));
        let serve_metrics = Arc::clone(&metrics);
        let serve_referer = options.referer.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    accept = listener.accept() => {
                        let Ok((stream, peer)) = accept else { break };
                        let config = Arc::clone(&config);
                        let cache_manager = Arc::clone(&serve_cache_manager);
                        let range_handler = Arc::clone(&serve_range_handler);
                        let s3_client = Arc::clone(&s3_client);
                        let inflight_tracker = Arc::clone(&inflight_tracker);
                        let request_semaphore = Arc::clone(&request_semaphore);
                        let metrics = Arc::clone(&serve_metrics);
                        let referer = serve_referer.clone();
                        tokio::spawn(async move {
                            let service = service_fn(move |req: Request<Incoming>| {
                                let config = Arc::clone(&config);
                                let cache_manager = Arc::clone(&cache_manager);
                                let range_handler = Arc::clone(&range_handler);
                                let s3_client = Arc::clone(&s3_client);
                                let inflight_tracker = Arc::clone(&inflight_tracker);
                                let request_semaphore = Arc::clone(&request_semaphore);
                                let inflight_ledger = s3_client.get_inflight_ledger();
                                let metrics = Arc::clone(&metrics);
                                let referer = referer.clone();
                                async move {
                                    HttpProxy::handle_request(
                                        req, peer, config, cache_manager, s3_client, range_handler,
                                        request_semaphore, Some(metrics), None, inflight_tracker,
                                        referer, None, None, inflight_ledger,
                                    )
                                    .await
                                }
                            });
                            let _ = http1::Builder::new()
                                .serve_connection(TokioIo::new(stream), service)
                                .await;
                        });
                    }
                    _ = &mut rx => break,
                }
            }
        });
        Rig {
            dir,
            mock,
            mock_host,
            proxy,
            disk,
            cache_manager,
            range_handler,
            metrics,
            consolidate: options.consolidate,
            _mock_shutdown: mock_shutdown,
            _proxy_shutdown: proxy_shutdown,
        }
    }

    /// One request through the proxy, bounded by [`STEP`].
    pub async fn send(
        &self,
        method: &str,
        path_and_query: &str,
        headers: &[(&str, String)],
    ) -> (StatusCode, Bytes) {
        self.send_body(method, path_and_query, headers, Bytes::new())
            .await
    }

    /// [`Self::send`] with a request body.
    pub async fn send_body(
        &self,
        method: &str,
        path_and_query: &str,
        headers: &[(&str, String)],
        body: Bytes,
    ) -> (StatusCode, Bytes) {
        let (status, _, body) = self
            .send_to_host(&self.mock_host, method, path_and_query, headers, body)
            .await;
        (status, body)
    }
    /// One request through the proxy with `host` as its `Host`, bounded by [`STEP`]; the
    /// status, the response headers and the body.
    pub async fn send_to_host(
        &self,
        host: &str,
        method: &str,
        path_and_query: &str,
        headers: &[(&str, String)],
        body: Bytes,
    ) -> (StatusCode, hyper::HeaderMap, Bytes) {
        // Settle a path-style write's bucket claim and rules first (see `Rig::new`). Not asserted
        // to match: a test may seed another origin's marker on purpose. This claims the bucket
        // for every path-style write to the mock host, whether or not `write_cache` is on,
        // including the unshardable-key and uncacheable-spelling writes the router forwards
        // before its own claim. So a rig test cannot assert that such a write leaves no origin
        // marker.
        if matches!(method, "PUT" | "POST" | "DELETE") && host == self.mock_host {
            let key = path_and_query
                .split('?')
                .next()
                .unwrap_or("")
                .trim_start_matches('/');
            if !key.is_empty() {
                self.cache_manager
                    .origin_verdict_within(key, host, Duration::from_secs(30))
                    .await;
                self.cache_manager.resolve_settings(key).await;
            }
        }
        let fut = async {
            let stream = TcpStream::connect(self.proxy).await.expect("connect");
            let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
                .await
                .expect("handshake");
            tokio::spawn(async move {
                let _ = conn.await;
            });
            let mut builder = Request::builder()
                .method(method)
                .uri(path_and_query)
                .header("host", host)
                .header("content-length", body.len().to_string());
            for (k, v) in headers {
                builder = builder.header(*k, v.as_str());
            }
            let resp = sender
                .send_request(builder.body(Full::new(body)).unwrap())
                .await
                .expect("proxy request");
            let status = resp.status();
            let response_headers = resp.headers().clone();
            let body = resp.into_body().collect().await.expect("body").to_bytes();
            (status, response_headers, body)
        };
        tokio::time::timeout(STEP, fut)
            .await
            .unwrap_or_else(|_| panic!("{} {} timed out", method, path_and_query))
    }
    /// [`Self::send`] that keeps going when the response body fails part-way (an upstream
    /// break the proxy relays): the status, and the body or `None`.
    pub async fn send_lossy(
        &self,
        method: &str,
        path_and_query: &str,
        headers: &[(&str, String)],
    ) -> (StatusCode, Option<Bytes>) {
        let fut = async {
            let stream = TcpStream::connect(self.proxy).await.expect("connect");
            let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
                .await
                .expect("handshake");
            tokio::spawn(async move {
                let _ = conn.await;
            });
            let mut builder = Request::builder()
                .method(method)
                .uri(path_and_query)
                .header("host", self.mock_host.as_str())
                .header("content-length", "0");
            for (k, v) in headers {
                builder = builder.header(*k, v.as_str());
            }
            let resp = sender
                .send_request(builder.body(Full::new(Bytes::new())).unwrap())
                .await
                .expect("proxy request");
            let status = resp.status();
            let body = resp.into_body().collect().await.ok().map(|c| c.to_bytes());
            (status, body)
        };
        tokio::time::timeout(STEP, fut)
            .await
            .unwrap_or_else(|_| panic!("{} {} timed out", method, path_and_query))
    }
    /// A signed GET with the given extra headers.
    pub async fn get(&self, raw_path: &str, extra: &[(&str, String)]) -> (StatusCode, Bytes) {
        let mut headers = vec![("authorization", AUTH.to_string())];
        headers.extend(extra.iter().map(|(k, v)| (*k, v.clone())));
        self.send("GET", raw_path, &headers).await
    }

    /// The cache key the proxy files `raw_path` under.
    pub fn cache_key(raw_path: &str) -> String {
        CacheManager::generate_cache_key(raw_path, None)
    }

    /// Put `len` bytes at `raw_path` on the origin and cache the whole object through a signed
    /// GET, waiting for its `.meta`. Returns the bytes.
    pub async fn seed_object(&self, raw_path: &str, len: usize) -> Bytes {
        let data = self.mock.put(raw_path, len);
        let (status, body) = self.get(raw_path, &[]).await;
        assert_eq!(status, StatusCode::OK, "seeding {raw_path}");
        assert_eq!(body, data, "seeding {raw_path}");
        self.wait_meta(raw_path).await;
        data
    }

    /// The key's `.meta` as it is on disk, or `None`.
    pub async fn entry(&self, raw_path: &str) -> Option<s3_proxy::cache_types::NewCacheMetadata> {
        self.cache_manager
            .get_metadata_from_disk(&Self::cache_key(raw_path))
            .await
            .ok()
            .flatten()
    }

    /// The contents of the key's write-order marker (`.wtok`), or `None`.
    pub async fn marker(&self, raw_path: &str) -> Option<String> {
        let meta = self
            .disk
            .read()
            .await
            .get_new_metadata_file_path(&Self::cache_key(raw_path));
        std::fs::read_to_string(meta.with_extension("wtok")).ok()
    }

    /// Make `raw_path` hold `start..=end` in the cache: a ranged GET that misses, forwarded to
    /// the origin, then wait until the range fill the request started is listed, and with
    /// consolidation on, folded into the key's `.meta`. Returns the bytes the client received.
    pub async fn seed_range(&self, raw_path: &str, start: u64, end: u64) -> Bytes {
        let (status, body) = self
            .get(raw_path, &[("range", format!("bytes={}-{}", start, end))])
            .await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT, "seeding {raw_path}");
        assert_eq!(body.len() as u64, end - start + 1, "seeding {raw_path}");
        self.wait_listed(raw_path, start, end).await;
        body
    }

    /// Wait until the key's `.meta` file exists and lists any range, for a rig whose ranges are
    /// already stale when they land (so a lookup that skips stale ranges cannot see them). The
    /// file, not the fill-visibility record that stands in for it until the fold: a lookup
    /// before the fold takes the journal fallback, which carries no expiry.
    pub async fn wait_meta(&self, raw_path: &str) {
        let cache_key = Self::cache_key(raw_path);
        let until = tokio::time::Instant::now() + STEP;
        loop {
            let on_disk = self
                .disk
                .read()
                .await
                .get_new_metadata_file_path(&cache_key)
                .exists();
            let listed = on_disk
                && self
                    .cache_manager
                    .get_metadata_from_disk(&cache_key)
                    .await
                    .ok()
                    .flatten()
                    .is_some_and(|m| !m.ranges.is_empty());
            if listed {
                return;
            }
            assert!(
                tokio::time::Instant::now() < until,
                "no .meta for {raw_path} within {STEP:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Wait until the key's `.meta` satisfies `done`, or fail naming `what`.
    pub async fn wait_entry(
        &self,
        raw_path: &str,
        what: &str,
        done: impl Fn(Option<&s3_proxy::cache_types::NewCacheMetadata>) -> bool,
    ) {
        let until = tokio::time::Instant::now() + STEP;
        loop {
            if done(self.entry(raw_path).await.as_ref()) {
                return;
            }
            assert!(tokio::time::Instant::now() < until, "{raw_path}: {what}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Wait until a lookup finds exactly `start..=end` of `raw_path` in the cache (a pending
    /// journal `Add` counts), and with consolidation on until the `.meta` lists it.
    pub async fn wait_listed(&self, raw_path: &str, start: u64, end: u64) {
        let cache_key = Self::cache_key(raw_path);
        let until = tokio::time::Instant::now() + STEP;
        loop {
            let found = self
                .disk
                .read()
                .await
                .find_cached_ranges(&cache_key, start, end, None, RangeLookupPurpose::FreshServe)
                .await
                .map(|o| o.ranges.iter().any(|r| r.start == start && r.end == end))
                .unwrap_or(false);
            let folded = !self.consolidate
                || (self
                    .disk
                    .read()
                    .await
                    .get_new_metadata_file_path(&cache_key)
                    .exists()
                    && self
                        .cache_manager
                        .get_metadata_from_disk(&cache_key)
                        .await
                        .ok()
                        .flatten()
                        .is_some_and(|m| {
                            m.ranges.iter().any(|r| r.start == start && r.end == end)
                        }));
            if found && folded {
                return;
            }
            assert!(
                tokio::time::Instant::now() < until,
                "the fill of {raw_path} {start}-{end} was not listed within {STEP:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}
