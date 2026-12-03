//! AWS Chunked Encoding Decoder
//!
//! Decodes aws-chunked encoded bodies used by AWS CLI and SDKs for SigV4 streaming
//! uploads. The format is:
//! `chunk-size;chunk-signature=sig\r\n data\r\n ... 0;chunk-signature=sig\r\n\r\n`
//!
//! This module provides:
//! - [`is_aws_chunked`] — detect aws-chunked encoding from request headers
//!   (`content-encoding: aws-chunked` or `x-amz-content-sha256: STREAMING-…`).
//!   Does NOT byte-sniff the body — header-based detection only.
//! - [`get_decoded_content_length`] — read `x-amz-decoded-content-length` if
//!   present. Always validate the decoder's output length against this value
//!   when it is present and skip caching on mismatch.
//! - `encode_aws_chunked` — encode plain bytes as chunked. `#[cfg(test)]` only.
//! - `encode_aws_chunked_with_trailers` — encode plain bytes as chunked
//!   with trailer key-value pairs. `#[cfg(test)]` only.
//!
//! # When to use this module
//!
//! Any PUT/UploadPart code path that needs to cache the *decoded* body while
//! forwarding the *original* (chunked, still-signature-valid) body to S3. Both
//! the non-multipart PUT path (`handle_with_caching`) and the multipart
//! UploadPart path (`handle_upload_part`) use this module for that exact split.
//!
//! # Do not reinvent chunk parsing
//!
//! Earlier versions of the multipart path had their own byte-sniffing stripper
//! that looked at the first hex-digit byte and counted CRLFs. It was replaced
//! with this module because byte-sniffing can misidentify non-chunked bodies
//! that happen to start with a hex digit. Use the header-based detection here.

use std::collections::HashMap;
use std::fmt;

/// Maximum allowed size for the trailer section (bytes).
const MAX_TRAILER_SECTION_BYTES: usize = 8192;

/// Error type for aws-chunked decoding operations
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum AwsChunkedError {
    /// Invalid chunk header format (missing semicolon, signature, etc.)
    InvalidChunkHeader(String),
    /// Invalid chunk size (non-hexadecimal value)
    InvalidChunkSize(String),
    /// Unexpected end of input while parsing
    UnexpectedEof,
    /// Decoded length doesn't match expected length
    LengthMismatch { expected: u64, actual: u64 },
    /// Trailer section exceeds the maximum allowed size
    TrailerTooLarge { size: usize, max: usize },
}

impl fmt::Display for AwsChunkedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AwsChunkedError::InvalidChunkHeader(msg) => {
                write!(f, "Invalid chunk header: {}", msg)
            }
            AwsChunkedError::InvalidChunkSize(msg) => {
                write!(f, "Invalid chunk size: {}", msg)
            }
            AwsChunkedError::UnexpectedEof => {
                write!(f, "Unexpected end of input while parsing aws-chunked body")
            }
            AwsChunkedError::LengthMismatch { expected, actual } => {
                write!(
                    f,
                    "Decoded length mismatch: expected {} bytes, got {} bytes",
                    expected, actual
                )
            }
            AwsChunkedError::TrailerTooLarge { size, max } => {
                write!(
                    f,
                    "Trailer section too large: {} bytes exceeds {} byte limit",
                    size, max
                )
            }
        }
    }
}

impl std::error::Error for AwsChunkedError {}

/// Streaming SigV4 payload indicator header value (classic HMAC SigV4)
const STREAMING_AWS4_HMAC_SHA256_PAYLOAD: &str = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";

/// Streaming SigV4A payload indicator header value (ECDSA SigV4A, used by
/// clients talking to Multi-Region Access Points). The chunk framing format
/// is identical to classic SigV4 streaming payloads; only this label differs.
const STREAMING_AWS4_ECDSA_P256_SHA256_PAYLOAD: &str = "STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD";

/// chunked-request-framing (GitHub issue #19) R6: the trailer-carrying
/// counterparts of the two sentinels above, plus the unsigned-payload trailer
/// sentinel. Audited against `aws-c-auth`'s `signing_config.h` (the AWS Common
/// Runtime signing library used by CRT-based AWS SDKs and the AWS CLI), which
/// is the authoritative source for this value set:
/// `g_aws_signed_body_value_streaming_unsigned_payload_trailer`,
/// `g_aws_signed_body_value_streaming_aws4_hmac_sha256_payload_trailer`, and
/// `g_aws_signed_body_value_streaming_aws4_ecdsa_p256_sha256_payload_trailer`.
/// There is no bare `STREAMING-UNSIGNED-PAYLOAD` (no `-TRAILER` suffix) value
/// in that source, nor in the AWS S3 user guide's "Checking object integrity"
/// page, which documents only the two `-TRAILER` sentinels below alongside the
/// two non-trailer ones already recognized above — so it is not included
/// here. `STREAMING-AWS4-HMAC-SHA256-EVENTS` (event-stream signing) is a
/// different wire format entirely and is deliberately NOT aws-chunked.
///
/// Unsigned streaming payload with a trailer (no per-chunk SigV4 signatures;
/// the checksum trailer itself is unsigned). This is the sentinel pyarrow and
/// the current AWS CLI CRT client send (confirmed empirically against real
/// clients, chunked-request-framing spec Phase 0.2).
const STREAMING_UNSIGNED_PAYLOAD_TRAILER: &str = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

/// Streaming SigV4 (classic HMAC) payload with a trailer: per-chunk signatures
/// plus a signed trailer chunk (a trailer signature follows the checksum in
/// the trailer chunk itself).
const STREAMING_AWS4_HMAC_SHA256_PAYLOAD_TRAILER: &str =
    "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER";

/// Streaming SigV4A (ECDSA) payload with a trailer — the SigV4A equivalent of
/// [`STREAMING_AWS4_HMAC_SHA256_PAYLOAD_TRAILER`]. Chunk and trailer framing
/// are identical; only this label differs.
const STREAMING_AWS4_ECDSA_P256_SHA256_PAYLOAD_TRAILER: &str =
    "STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD-TRAILER";

/// Check if a request uses aws-chunked encoding.
///
/// Returns true if either:
/// - The `content-encoding` header contains `aws-chunked`
/// - The `x-amz-content-sha256` header equals `STREAMING-AWS4-HMAC-SHA256-PAYLOAD`,
///   `STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD` (SigV4A equivalent),
///   `STREAMING-UNSIGNED-PAYLOAD-TRAILER`,
///   `STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER`, or
///   `STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD-TRAILER` (chunked-request-framing
///   R6: the trailer-carrying sentinels, which a client may send WITHOUT
///   `Content-Encoding: aws-chunked` since the sentinel alone already implies
///   aws-chunked framing — see the doc comment on the trailer constants above
///   for why detecting only via `content-encoding` would misclassify that
///   shape and silently corrupt the cache tee's staged bytes)
///
/// # Arguments
/// * `headers` - HashMap of request headers (case-insensitive keys recommended)
///
/// # Returns
/// `true` if aws-chunked encoding is detected, `false` otherwise
pub(crate) fn is_aws_chunked(headers: &HashMap<String, String>) -> bool {
    // Check content-encoding header for aws-chunked
    if let Some(content_encoding) = headers.get("content-encoding") {
        if content_encoding.to_lowercase().contains("aws-chunked") {
            return true;
        }
    }

    // Check x-amz-content-sha256 header for a streaming payload indicator.
    // Any of these five sentinels implies aws-chunked framing on its own,
    // independent of whether `content-encoding: aws-chunked` is also present.
    if let Some(sha256) = headers.get("x-amz-content-sha256") {
        if sha256 == STREAMING_AWS4_HMAC_SHA256_PAYLOAD
            || sha256 == STREAMING_AWS4_ECDSA_P256_SHA256_PAYLOAD
            || sha256 == STREAMING_UNSIGNED_PAYLOAD_TRAILER
            || sha256 == STREAMING_AWS4_HMAC_SHA256_PAYLOAD_TRAILER
            || sha256 == STREAMING_AWS4_ECDSA_P256_SHA256_PAYLOAD_TRAILER
        {
            return true;
        }
    }

    false
}

/// Get the decoded content length from request headers.
///
/// Extracts the `x-amz-decoded-content-length` header value which indicates
/// the actual content length before aws-chunked encoding was applied.
///
/// # Arguments
/// * `headers` - HashMap of request headers
///
/// # Returns
/// `Some(u64)` if the header is present and valid, `None` otherwise
pub(crate) fn get_decoded_content_length(headers: &HashMap<String, String>) -> Option<u64> {
    headers
        .get("x-amz-decoded-content-length")
        .and_then(|v| v.parse::<u64>().ok())
}

/// Parse trailers after the zero-size chunk.
///
/// Reads `key: value\r\n` lines until a terminal `\r\n` (empty line).
/// The trailer section is capped at [`MAX_TRAILER_SECTION_BYTES`] total bytes.
fn parse_trailers(body: &[u8], pos: &mut usize) -> Result<Vec<(String, String)>, AwsChunkedError> {
    let mut trailers = Vec::new();
    let trailer_start = *pos;

    loop {
        // Check if we've hit the terminal \r\n (empty line = end of trailers)
        if *pos + 2 <= body.len() && body[*pos] == b'\r' && body[*pos + 1] == b'\n' {
            *pos += 2;
            return Ok(trailers);
        }

        // If there's nothing left, the terminal \r\n is missing
        if *pos >= body.len() {
            return Err(AwsChunkedError::UnexpectedEof);
        }

        // Find the end of this trailer line
        let line_end = find_crlf(body, *pos).ok_or(AwsChunkedError::UnexpectedEof)?;

        // Check trailer section size cap
        let trailer_bytes_consumed = line_end + 2 - trailer_start;
        if trailer_bytes_consumed > MAX_TRAILER_SECTION_BYTES {
            return Err(AwsChunkedError::TrailerTooLarge {
                size: trailer_bytes_consumed,
                max: MAX_TRAILER_SECTION_BYTES,
            });
        }

        // Parse the trailer line as "key: value" or "key:value"
        let line_bytes = &body[*pos..line_end];
        let line_str = std::str::from_utf8(line_bytes)
            .map_err(|e| AwsChunkedError::InvalidChunkHeader(e.to_string()))?;

        if let Some(colon_pos) = line_str.find(':') {
            let key = line_str[..colon_pos].trim().to_string();
            let value = line_str[colon_pos + 1..].trim().to_string();
            trailers.push((key, value));
        } else {
            return Err(AwsChunkedError::InvalidChunkHeader(format!(
                "Trailer line missing colon separator: '{}'",
                line_str
            )));
        }

        *pos = line_end + 2;
    }
}

/// Find the position of \r\n starting from `start` position
fn find_crlf(data: &[u8], start: usize) -> Option<usize> {
    if start >= data.len() {
        return None;
    }
    (start..data.len().saturating_sub(1)).find(|&i| data[i] == b'\r' && data[i + 1] == b'\n')
}

/// Parse chunk size from header string.
/// Header format: "chunk-size;chunk-signature=signature" or just "chunk-size"
fn parse_chunk_size(header: &str) -> Result<usize, AwsChunkedError> {
    // Extract the hex size (everything before the semicolon, if present)
    let size_str = header.split(';').next().unwrap_or(header).trim();

    if size_str.is_empty() {
        return Err(AwsChunkedError::InvalidChunkSize(
            "Empty chunk size".to_string(),
        ));
    }

    usize::from_str_radix(size_str, 16).map_err(|e| {
        AwsChunkedError::InvalidChunkSize(format!("Invalid hex value '{}': {}", size_str, e))
    })
}

/// Encode data as aws-chunked format (for testing round-trips).
///
/// Splits data into chunks of the specified size and formats each chunk
/// with a placeholder signature.
///
/// # Arguments
/// * `data` - Raw data bytes to encode
/// * `chunk_size` - Maximum size of each chunk (must be > 0)
///
/// # Returns
/// `Vec<u8>` containing the aws-chunked encoded data
///
/// # Panics
/// Panics if `chunk_size` is 0
///
/// Test seam: only this module's own tests encode bodies, so it is not compiled into the library.
#[cfg(test)]
pub(crate) fn encode_aws_chunked(data: &[u8], chunk_size: usize) -> Vec<u8> {
    encode_aws_chunked_with_trailers(data, chunk_size, &[])
}

/// Encode data as aws-chunked format with optional trailers (for testing).
///
/// Splits data into chunks of the specified size and formats each chunk
/// with a placeholder signature. Appends trailers after the zero-size chunk.
///
/// # Arguments
/// * `data` - Raw data bytes to encode
/// * `chunk_size` - Maximum size of each chunk (must be > 0)
/// * `trailers` - Trailer key-value pairs to append after the zero-size chunk
///
/// # Returns
/// `Vec<u8>` containing the aws-chunked encoded data with trailers
///
/// # Panics
/// Panics if `chunk_size` is 0
#[cfg(test)]
pub(crate) fn encode_aws_chunked_with_trailers(
    data: &[u8],
    chunk_size: usize,
    trailers: &[(&str, &str)],
) -> Vec<u8> {
    assert!(chunk_size > 0, "chunk_size must be greater than 0");

    let mut result = Vec::new();
    let placeholder_sig = "0".repeat(64); // Placeholder 64-char hex signature

    let mut offset = 0;
    while offset < data.len() {
        let remaining = data.len() - offset;
        let current_chunk_size = remaining.min(chunk_size);
        let chunk_data = &data[offset..offset + current_chunk_size];

        // Write chunk header: "size;chunk-signature=sig\r\n"
        let header = format!(
            "{:x};chunk-signature={}\r\n",
            current_chunk_size, placeholder_sig
        );
        result.extend_from_slice(header.as_bytes());

        // Write chunk data
        result.extend_from_slice(chunk_data);

        // Write trailing \r\n
        result.extend_from_slice(b"\r\n");

        offset += current_chunk_size;
    }

    // Write final zero-length chunk: "0;chunk-signature=sig\r\n"
    let final_header = format!("0;chunk-signature={}\r\n", placeholder_sig);
    result.extend_from_slice(final_header.as_bytes());

    // Write trailers
    for (key, value) in trailers {
        let trailer_line = format!("{}:{}\r\n", key, value);
        result.extend_from_slice(trailer_line.as_bytes());
    }

    // Write terminal \r\n
    result.extend_from_slice(b"\r\n");

    result
}

/// Trailers and decoded length produced by [`IncrementalAwsChunkedDecoder::finish`].
///
/// Returns the trailers as a `Vec<(String, String)>`. The
/// incremental decoder has already emitted the decoded object bytes via
/// [`IncrementalAwsChunkedDecoder::push`], so `finish` returns only the trailers
/// and the running decoded length for validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AwsChunkedTrailers {
    /// Trailers parsed after the zero-size chunk. Each entry is a (key, value)
    /// pair. Common trailers include `x-amz-checksum-*` and
    /// `x-amz-trailer-signature`.
    pub trailers: Vec<(String, String)>,
    /// Total number of decoded object bytes emitted across all `push` calls.
    pub decoded_len: u64,
}

/// Parse state for [`IncrementalAwsChunkedDecoder`].
///
/// Runs the loop: read a chunk header line, emit
/// `chunk-size` data bytes, consume the trailing CRLF, repeat until the
/// zero-size chunk, then read the trailer section up to its terminal CRLF.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum DecoderState {
    /// Accumulating a chunk-header line into `line_buf` until its CRLF.
    #[default]
    Header,
    /// Emitting `remaining` object data bytes for the current chunk.
    Data { remaining: usize },
    /// Consuming the CRLF that follows a chunk's data (`\r` then `\n`).
    DataCrlf { seen_cr: bool },
    /// Accumulating the trailer section into `line_buf` until its terminal CRLF.
    Trailers,
    /// Terminal CRLF consumed; a fully-framed body. Any further bytes are
    /// trailing garbage and yield `LengthMismatch`.
    Done,
}

/// Streaming aws-chunked decoder that consumes bounded increments.
///
/// This is an incremental decoder for `aws-chunked` bodies. It follows the
/// same state machine (chunk header → data → CRLF → … → zero chunk → trailers)
/// and reuses the same [`AwsChunkedError`] taxonomy and the 8 KiB trailer cap,
/// but it never holds the whole body: object data bytes are emitted from
/// [`push`](Self::push) as they arrive, and the only carry-over retained between
/// calls is a partial chunk-header or trailer line (bounded by
/// [`MAX_TRAILER_SECTION_BYTES`]).
///
/// It is used **only** on the cache tee branch of the streaming write path,
/// decoding the *inner* aws-chunked layer to recover the plain object bytes for
/// caching. The upstream leg forwards the client's signed bytes verbatim and
/// never runs through this decoder — but "verbatim bytes" is not the same claim
/// as "verbatim wire framing". WHEN the client's request also advertises the
/// *outer* HTTP `Transfer-Encoding: chunked` (as opposed to `Content-Length`
/// wrapping the same inner aws-chunked body), hyper strips that outer layer on
/// the way in, and `forward_signed_request_streaming`
/// (`src/signed_request_proxy.rs`) re-establishes it on the way out rather than
/// relaying raw frames — see that function's doc comment and
/// the chunked request framing feature (GitHub issue #19) for why a raw
/// relay of an unwrapped chunked body is not equivalent to what the client
/// originally sent on the wire, even though every byte of the signed content
/// is unchanged. This decoder's inner-layer scope is unaffected either way: it
/// never touches the outer HTTP framing at all.
///
/// # Usage
///
/// ```ignore
/// let mut decoder = IncrementalAwsChunkedDecoder::new();
/// let mut object = Vec::new();
/// for slice in body_slices {
///     object.extend_from_slice(&decoder.push(slice)?);
/// }
/// let trailers = decoder.finish()?; // validates framing; carries decoded_len
/// ```
#[derive(Debug, Default)]
pub(crate) struct IncrementalAwsChunkedDecoder {
    /// Current parse state.
    state: DecoderState,
    /// Carry-over for a partial chunk-header line (Header) or the accumulating
    /// trailer section (Trailers). Bounded by [`MAX_TRAILER_SECTION_BYTES`].
    line_buf: Vec<u8>,
    /// Running count of decoded object bytes emitted so far.
    decoded_len: u64,
    /// Trailers parsed once the zero-size chunk's trailer section completes.
    trailers: Vec<(String, String)>,
    /// Total raw (encoded) bytes consumed across all `push` calls. Used only to
    /// report `LengthMismatch` bounds when trailing bytes follow a framed body.
    total_raw: u64,
}

impl IncrementalAwsChunkedDecoder {
    /// Create a new decoder positioned at the first chunk header.
    pub fn new() -> Self {
        Self::default()
    }

    /// Feed the next slice of raw aws-chunked bytes.
    ///
    /// Returns any fully-decoded object bytes produced by this slice (which may
    /// be empty if the slice only advanced framing). Partial chunk-header or
    /// trailer lines are retained internally as bounded carry-over. Returns an
    /// [`AwsChunkedError`] if the framing is malformed.
    pub fn push(&mut self, input: &[u8]) -> Result<Vec<u8>, AwsChunkedError> {
        let mut out = Vec::new();
        let mut cursor = 0usize;

        while cursor < input.len() {
            match self.state {
                DecoderState::Header => {
                    if !self.feed_line(input, &mut cursor)? {
                        break; // need more input to complete the header line
                    }
                    let header_str = std::str::from_utf8(&self.line_buf)
                        .map_err(|e| AwsChunkedError::InvalidChunkHeader(e.to_string()))?;
                    let chunk_size = parse_chunk_size(header_str)?;
                    self.line_buf.clear();
                    if chunk_size == 0 {
                        self.state = DecoderState::Trailers;
                    } else {
                        self.state = DecoderState::Data {
                            remaining: chunk_size,
                        };
                    }
                }
                DecoderState::Data { remaining } => {
                    let avail = input.len() - cursor;
                    let take = remaining.min(avail);
                    out.extend_from_slice(&input[cursor..cursor + take]);
                    cursor += take;
                    self.total_raw += take as u64;
                    self.decoded_len += take as u64;
                    let left = remaining - take;
                    self.state = if left == 0 {
                        DecoderState::DataCrlf { seen_cr: false }
                    } else {
                        DecoderState::Data { remaining: left }
                    };
                }
                DecoderState::DataCrlf { seen_cr } => {
                    let b = input[cursor];
                    cursor += 1;
                    self.total_raw += 1;
                    let expected = if seen_cr { b'\n' } else { b'\r' };
                    if b != expected {
                        return Err(AwsChunkedError::InvalidChunkHeader(
                            "Missing CRLF after chunk data".to_string(),
                        ));
                    }
                    self.state = if seen_cr {
                        DecoderState::Header
                    } else {
                        DecoderState::DataCrlf { seen_cr: true }
                    };
                }
                DecoderState::Trailers => {
                    if !self.feed_trailers(input, &mut cursor)? {
                        break; // need more input to complete the trailer section
                    }
                    let mut pos = 0usize;
                    self.trailers = parse_trailers(&self.line_buf, &mut pos)?;
                    self.line_buf.clear();
                    self.state = DecoderState::Done;
                }
                DecoderState::Done => {
                    // A complete body was already framed; extra bytes are
                    // trailing garbage, exactly as the whole-buffer decoder's
                    // `pos != body.len()` check rejects them.
                    let remaining = (input.len() - cursor) as u64;
                    return Err(AwsChunkedError::LengthMismatch {
                        expected: self.total_raw,
                        actual: self.total_raw + remaining,
                    });
                }
            }
        }

        Ok(out)
    }

    /// Finalize the decode at end of body.
    ///
    /// Validates that the body was fully framed (a zero-size chunk and its
    /// terminal trailer CRLF were seen) and returns the parsed trailers along
    /// with the total decoded length. Returns [`AwsChunkedError::UnexpectedEof`]
    /// if the stream ended mid-frame.
    pub fn finish(self) -> Result<AwsChunkedTrailers, AwsChunkedError> {
        match self.state {
            DecoderState::Done => Ok(AwsChunkedTrailers {
                trailers: self.trailers,
                decoded_len: self.decoded_len,
            }),
            _ => Err(AwsChunkedError::UnexpectedEof),
        }
    }

    /// Total number of decoded object bytes emitted so far. Test seam: production code
    /// reads the final figure from `AwsChunkedTrailers::decoded_len` after `finish`.
    #[cfg(test)]
    pub(crate) fn decoded_len(&self) -> u64 {
        self.decoded_len
    }

    /// Accumulate bytes from `input[*cursor..]` into `line_buf` until a CRLF is
    /// found. On success `line_buf` holds the line content WITHOUT the trailing
    /// CRLF and `*cursor` is advanced past it; returns `Ok(true)`. Returns
    /// `Ok(false)` if the slice was exhausted before a CRLF (carry-over
    /// retained). The line length is bounded by [`MAX_TRAILER_SECTION_BYTES`].
    fn feed_line(&mut self, input: &[u8], cursor: &mut usize) -> Result<bool, AwsChunkedError> {
        while *cursor < input.len() {
            let b = input[*cursor];
            *cursor += 1;
            self.total_raw += 1;
            self.line_buf.push(b);
            let n = self.line_buf.len();
            if n >= 2 && self.line_buf[n - 2] == b'\r' && self.line_buf[n - 1] == b'\n' {
                self.line_buf.truncate(n - 2);
                return Ok(true);
            }
            if self.line_buf.len() > MAX_TRAILER_SECTION_BYTES {
                return Err(AwsChunkedError::InvalidChunkHeader(
                    "Chunk header line exceeds maximum size".to_string(),
                ));
            }
        }
        Ok(false)
    }

    /// Accumulate the trailer section into `line_buf` until its terminal CRLF.
    ///
    /// The section ends at the first empty line: either the section begins with
    /// `\r\n` (no trailers) or a trailer line is followed by the terminal CRLF
    /// (`…\r\n\r\n`). On completion `line_buf` holds the entire trailer section
    /// (including the terminal CRLF) ready for [`parse_trailers`], `*cursor` is
    /// advanced past it, and the function returns `Ok(true)`. Returns
    /// `Ok(false)` if more input is needed. Bounded by
    /// [`MAX_TRAILER_SECTION_BYTES`].
    fn feed_trailers(&mut self, input: &[u8], cursor: &mut usize) -> Result<bool, AwsChunkedError> {
        while *cursor < input.len() {
            let b = input[*cursor];
            *cursor += 1;
            self.total_raw += 1;
            self.line_buf.push(b);
            let n = self.line_buf.len();
            let lb = self.line_buf.as_slice();
            if lb == b"\r\n" || (n >= 4 && &lb[n - 4..] == b"\r\n\r\n") {
                return Ok(true);
            }
            if self.line_buf.len() > MAX_TRAILER_SECTION_BYTES {
                return Err(AwsChunkedError::TrailerTooLarge {
                    size: self.line_buf.len(),
                    max: MAX_TRAILER_SECTION_BYTES,
                });
            }
        }
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_aws_chunked_with_content_encoding() {
        let mut headers = HashMap::new();
        headers.insert("content-encoding".to_string(), "aws-chunked".to_string());
        assert!(is_aws_chunked(&headers));
    }

    #[test]
    fn test_is_aws_chunked_with_sha256_header() {
        let mut headers = HashMap::new();
        headers.insert(
            "x-amz-content-sha256".to_string(),
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD".to_string(),
        );
        assert!(is_aws_chunked(&headers));
    }

    #[test]
    fn test_is_aws_chunked_with_sigv4a_sha256_header() {
        // MRAP requests use SigV4A; streaming payloads carry a different
        // x-amz-content-sha256 sentinel but the same chunk framing.
        let mut headers = HashMap::new();
        headers.insert(
            "x-amz-content-sha256".to_string(),
            "STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD".to_string(),
        );
        assert!(is_aws_chunked(&headers));
    }

    #[test]
    fn test_is_aws_chunked_false_for_regular_request() {
        let headers = HashMap::new();
        assert!(!is_aws_chunked(&headers));
    }

    // chunked-request-framing (GitHub issue #19) R6: the three trailer-carrying
    // sentinels must be recognized WITHOUT `Content-Encoding: aws-chunked`
    // present — the whole point of R6 is that a client may send one of these
    // and legitimately omit that header, since the sentinel alone already
    // implies aws-chunked framing (confirmed against real pyarrow and AWS CLI
    // CRT traffic, chunked-request-framing spec Phase 0.2/0.3). Each test below
    // therefore constructs headers with ONLY `x-amz-content-sha256` set, no
    // `content-encoding` at all, so a pass here cannot be attributed to the
    // other detection arm.

    #[test]
    fn test_is_aws_chunked_with_unsigned_payload_trailer_sentinel_alone() {
        let mut headers = HashMap::new();
        headers.insert(
            "x-amz-content-sha256".to_string(),
            "STREAMING-UNSIGNED-PAYLOAD-TRAILER".to_string(),
        );
        assert!(
            is_aws_chunked(&headers),
            "the unsigned-payload-trailer sentinel alone (no content-encoding) \
             must be detected as aws-chunked — this is the exact shape pyarrow \
             and the current AWS CLI CRT client send"
        );
    }

    #[test]
    fn test_is_aws_chunked_with_hmac_sha256_payload_trailer_sentinel_alone() {
        let mut headers = HashMap::new();
        headers.insert(
            "x-amz-content-sha256".to_string(),
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER".to_string(),
        );
        assert!(is_aws_chunked(&headers));
    }

    #[test]
    fn test_is_aws_chunked_with_ecdsa_payload_trailer_sentinel_alone() {
        let mut headers = HashMap::new();
        headers.insert(
            "x-amz-content-sha256".to_string(),
            "STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD-TRAILER".to_string(),
        );
        assert!(is_aws_chunked(&headers));
    }

    #[test]
    fn test_is_aws_chunked_does_not_match_bare_streaming_unsigned_payload() {
        // There is no bare `STREAMING-UNSIGNED-PAYLOAD` (without `-TRAILER`)
        // sentinel in the audited value set (aws-c-auth `signing_config.h`);
        // guard against a future accidental substring/prefix match reintroducing
        // one that doesn't exist.
        let mut headers = HashMap::new();
        headers.insert(
            "x-amz-content-sha256".to_string(),
            "STREAMING-UNSIGNED-PAYLOAD".to_string(),
        );
        assert!(!is_aws_chunked(&headers));
    }

    #[test]
    fn test_is_aws_chunked_does_not_match_event_stream_sentinel() {
        // `STREAMING-AWS4-HMAC-SHA256-EVENTS` is event-stream signing, a
        // different wire format entirely, and must NOT be treated as
        // aws-chunked.
        let mut headers = HashMap::new();
        headers.insert(
            "x-amz-content-sha256".to_string(),
            "STREAMING-AWS4-HMAC-SHA256-EVENTS".to_string(),
        );
        assert!(!is_aws_chunked(&headers));
    }

    #[test]
    fn test_get_decoded_content_length() {
        let mut headers = HashMap::new();
        headers.insert(
            "x-amz-decoded-content-length".to_string(),
            "710".to_string(),
        );
        assert_eq!(get_decoded_content_length(&headers), Some(710));
    }

    #[test]
    fn test_get_decoded_content_length_missing() {
        let headers = HashMap::new();
        assert_eq!(get_decoded_content_length(&headers), None);
    }

    #[test]
    fn test_get_decoded_content_length_invalid() {
        let mut headers = HashMap::new();
        headers.insert(
            "x-amz-decoded-content-length".to_string(),
            "not-a-number".to_string(),
        );
        assert_eq!(get_decoded_content_length(&headers), None);
    }

    // ---- IncrementalAwsChunkedDecoder unit tests (Task 1.1) ----

    /// Decode a complete body in a single `push`, matching the whole-buffer
    /// decoder's output.
    #[test]
    fn test_incremental_single_push_roundtrip() {
        let original = b"This is some data split into chunks";
        let encoded = encode_aws_chunked(original, 7);

        let mut decoder = IncrementalAwsChunkedDecoder::new();
        let decoded = decoder.push(&encoded).unwrap();
        let trailers = decoder.finish().unwrap();

        assert_eq!(decoded, original);
        assert!(trailers.trailers.is_empty());
        assert_eq!(trailers.decoded_len, original.len() as u64);
    }

    /// Feeding the encoded body one byte at a time (every framing boundary
    /// split) must still produce the same decoded object.
    #[test]
    fn test_incremental_byte_at_a_time() {
        let original = b"Hello, streaming world! 1234567890";
        let encoded = encode_aws_chunked(original, 5);

        let mut decoder = IncrementalAwsChunkedDecoder::new();
        let mut out = Vec::new();
        for b in &encoded {
            out.extend_from_slice(&decoder.push(std::slice::from_ref(b)).unwrap());
        }
        let trailers = decoder.finish().unwrap();

        assert_eq!(out, original);
        assert_eq!(trailers.decoded_len, original.len() as u64);
    }

    /// An empty object body frames as a single zero-size chunk and decodes to
    /// zero bytes.
    #[test]
    fn test_incremental_empty_body() {
        let encoded = encode_aws_chunked(b"", 10);

        let mut decoder = IncrementalAwsChunkedDecoder::new();
        let decoded = decoder.push(&encoded).unwrap();
        let trailers = decoder.finish().unwrap();

        assert!(decoded.is_empty());
        assert!(trailers.trailers.is_empty());
        assert_eq!(trailers.decoded_len, 0);
    }

    /// Trailers after the zero-size chunk are parsed identically to the
    /// whole-buffer decoder, including when the encoded body is split across the
    /// trailer section.
    #[test]
    fn test_incremental_with_trailers_split() {
        let trailers = &[
            ("x-amz-checksum-crc32", "abc123"),
            ("x-amz-trailer-signature", "deadbeef"),
        ];
        let encoded = encode_aws_chunked_with_trailers(b"payload", 3, trailers);

        // Split at every offset and confirm a consistent result.
        for split in 0..=encoded.len() {
            let mut decoder = IncrementalAwsChunkedDecoder::new();
            let mut out = Vec::new();
            out.extend_from_slice(&decoder.push(&encoded[..split]).unwrap());
            out.extend_from_slice(&decoder.push(&encoded[split..]).unwrap());
            let result = decoder.finish().unwrap();

            assert_eq!(out, b"payload", "split at {split}");
            assert_eq!(result.trailers.len(), 2, "split at {split}");
            assert_eq!(
                result.trailers[0],
                ("x-amz-checksum-crc32".to_string(), "abc123".to_string())
            );
            assert_eq!(
                result.trailers[1],
                (
                    "x-amz-trailer-signature".to_string(),
                    "deadbeef".to_string()
                )
            );
        }
    }

    /// `finish` before the body is fully framed is an error (truncated stream).
    #[test]
    fn test_incremental_truncated_finish_errors() {
        let truncated = b"5;chunk-signature=abc\r\nHel";
        let mut decoder = IncrementalAwsChunkedDecoder::new();
        let _ = decoder.push(truncated).unwrap();
        assert!(matches!(
            decoder.finish(),
            Err(AwsChunkedError::UnexpectedEof)
        ));
    }

    /// Bytes after a fully-framed body are rejected as a length mismatch, just
    /// as the whole-buffer decoder rejects trailing bytes.
    #[test]
    fn test_incremental_rejects_trailing_bytes() {
        let mut encoded = encode_aws_chunked(b"hello", 10);
        encoded.extend_from_slice(b"extra garbage");

        let mut decoder = IncrementalAwsChunkedDecoder::new();
        let result = decoder.push(&encoded);
        assert!(matches!(
            result,
            Err(AwsChunkedError::LengthMismatch { .. })
        ));
    }

    /// An invalid (non-hex) chunk size is rejected with the same error variant
    /// as the whole-buffer decoder.
    #[test]
    fn test_incremental_invalid_chunk_size() {
        let invalid = b"xyz;chunk-signature=abc\r\ndata\r\n0;chunk-signature=def\r\n\r\n";
        let mut decoder = IncrementalAwsChunkedDecoder::new();
        assert!(matches!(
            decoder.push(invalid),
            Err(AwsChunkedError::InvalidChunkSize(_))
        ));
    }

    /// A missing CRLF after chunk data is rejected with the same error the
    /// whole-buffer decoder produces.
    #[test]
    fn test_incremental_missing_data_crlf() {
        // 5 bytes of data "hello" followed by "XX" instead of CRLF.
        let body = b"5;chunk-signature=0\r\nhelloXX0;chunk-signature=0\r\n\r\n";
        let mut decoder = IncrementalAwsChunkedDecoder::new();
        assert!(matches!(
            decoder.push(body),
            Err(AwsChunkedError::InvalidChunkHeader(_))
        ));
    }

    /// `decoded_len` reflects emitted bytes as they accumulate across pushes.
    #[test]
    fn test_incremental_decoded_len_tracks_progress() {
        let original = vec![0xABu8; 100];
        let encoded = encode_aws_chunked(&original, 16);

        let mut decoder = IncrementalAwsChunkedDecoder::new();
        decoder.push(&encoded).unwrap();
        assert_eq!(decoder.decoded_len(), 100);
        let trailers = decoder.finish().unwrap();
        assert_eq!(trailers.decoded_len, 100);
    }

    // ---- IncrementalAwsChunkedDecoder property tests (Task 1.2) ----
}

/// Generative tests of [`IncrementalAwsChunkedDecoder`] over arbitrary splits into reads.
///
/// The decoder sees a client's upload body in whatever pieces the socket delivers, so a chunk
/// header, a chunk's data, its CRLF and the trailer section can each be split at any byte. The
/// example tests above fix a few splits; these vary the payload, the chunk size, the trailers and
/// every read boundary, and add arbitrary and corrupted input.
#[cfg(test)]
mod split_read_properties {
    use super::*;
    use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};

    /// One trailer line the encoder can write and the decoder must return unchanged: a key with
    /// no colon, CR or LF, and a value with no CR or LF, neither with surrounding whitespace
    /// (the decoder trims both).
    #[derive(Clone, Debug)]
    struct Trailer(String, String);

    const KEY_CHARS: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789-_.ABCXYZ";
    const VALUE_CHARS: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789+/=:;,. -_ABCXYZ";

    fn string_of(g: &mut Gen, chars: &[u8], max: usize) -> String {
        let len = usize::arbitrary(g) % (max + 1);
        (0..len)
            .map(|_| *g.choose(chars).expect("chars") as char)
            .collect()
    }

    impl Arbitrary for Trailer {
        fn arbitrary(g: &mut Gen) -> Self {
            let key = string_of(g, KEY_CHARS, 24);
            let value = string_of(g, VALUE_CHARS, 48);
            Trailer(key.trim().to_string(), value.trim().to_string())
        }
    }

    /// A chunk size from 1 byte to 70 KiB, weighted towards sizes smaller than the payload.
    #[derive(Clone, Copy, Debug)]
    struct ChunkSize(usize);

    impl Arbitrary for ChunkSize {
        fn arbitrary(g: &mut Gen) -> Self {
            ChunkSize(match u8::arbitrary(g) % 4 {
                0 => 1,
                1 => 1 + usize::arbitrary(g) % 16,
                2 => 1 + usize::arbitrary(g) % 512,
                _ => 1 + usize::arbitrary(g) % (70 * 1024),
            })
        }
    }

    /// Feed `encoded` to a fresh decoder in reads whose sizes cycle through `reads` (each
    /// `0..=69` bytes; a `0` also pushes an empty slice), then finish.
    fn decode_in_reads(
        encoded: &[u8],
        reads: &[u8],
    ) -> Result<(Vec<u8>, AwsChunkedTrailers), AwsChunkedError> {
        let mut decoder = IncrementalAwsChunkedDecoder::new();
        let mut decoded = Vec::new();
        let mut pos = 0usize;
        let mut index = 0usize;
        while pos < encoded.len() {
            let mut size = match reads.get(index % reads.len().max(1)) {
                Some(r) => usize::from(*r) % 70,
                None => encoded.len(),
            };
            index += 1;
            if size == 0 {
                decoded.extend_from_slice(&decoder.push(&[])?);
                size = 1;
            }
            let end = (pos + size).min(encoded.len());
            decoded.extend_from_slice(&decoder.push(&encoded[pos..end])?);
            pos = end;
        }
        let trailers = decoder.finish()?;
        Ok((decoded, trailers))
    }

    /// The encoding with bare `size\r\n` chunk headers, the form an unsigned-payload-trailer
    /// upload sends; the decoder accepts it at `parse_chunk_size`'s no-semicolon branch.
    fn encode_bare(payload: &[u8], chunk: ChunkSize, trailers: &[Trailer]) -> Vec<u8> {
        let mut out = Vec::new();
        for piece in payload.chunks(chunk.0) {
            out.extend_from_slice(format!("{:x}\r\n", piece.len()).as_bytes());
            out.extend_from_slice(piece);
            out.extend_from_slice(b"\r\n");
        }
        out.extend_from_slice(b"0\r\n");
        for t in trailers.iter().take(4) {
            out.extend_from_slice(format!("{}:{}\r\n", t.0, t.1).as_bytes());
        }
        out.extend_from_slice(b"\r\n");
        out
    }
    /// The encoding with signed (`size;chunk-signature=...`) headers, or bare ones if `bare`.
    fn encode(payload: &[u8], chunk: ChunkSize, trailers: &[Trailer], bare: bool) -> Vec<u8> {
        if bare {
            return encode_bare(payload, chunk, trailers);
        }
        let pairs: Vec<(&str, &str)> = trailers
            .iter()
            .take(4)
            .map(|t| (t.0.as_str(), t.1.as_str()))
            .collect();
        encode_aws_chunked_with_trailers(payload, chunk.0, &pairs)
    }
    /// The bare form really is bare, so the properties below cannot drift back to signed-only.
    #[test]
    fn the_bare_form_has_no_chunk_signature_and_decodes() {
        let payload = b"0123456789".to_vec();
        let trailers = vec![Trailer("x-amz-checksum-crc32".into(), "AAAAAA==".into())];
        let bare = encode(&payload, ChunkSize(4), &trailers, true);
        assert!(
            !String::from_utf8_lossy(&bare).contains("chunk-signature"),
            "the bare encoding carries a chunk signature"
        );
        let signed = encode(&payload, ChunkSize(4), &trailers, false);
        assert!(String::from_utf8_lossy(&signed).contains("chunk-signature="));
        let (decoded, finished) = decode_in_reads(&bare, &[3, 0, 7]).expect("a bare encoding");
        assert_eq!(decoded, payload);
        assert_eq!(finished.trailers.len(), 1);
    }

    fn round_trips(
        payload: Vec<u8>,
        chunk: ChunkSize,
        trailers: Vec<Trailer>,
        reads: Vec<u8>,
        bare: bool,
    ) -> TestResult {
        let encoded = encode(&payload, chunk, &trailers, bare);
        let (decoded, finished) = match decode_in_reads(&encoded, &reads) {
            Ok(r) => r,
            Err(e) => {
                return TestResult::error(format!(
                    "a valid {}-byte encoding was refused: {e}",
                    encoded.len()
                ))
            }
        };
        if decoded != payload {
            return TestResult::error(format!(
                "decoded {} bytes, payload is {} bytes; first difference at byte {:?}",
                decoded.len(),
                payload.len(),
                decoded.iter().zip(&payload).position(|(a, b)| a != b)
            ));
        }
        if finished.decoded_len != payload.len() as u64 {
            return TestResult::error(format!(
                "decoded_len {} for a {}-byte payload",
                finished.decoded_len,
                payload.len()
            ));
        }
        let expected: Vec<(String, String)> = trailers
            .iter()
            .take(4)
            .map(|t| (t.0.clone(), t.1.clone()))
            .collect();
        if finished.trailers != expected {
            return TestResult::error(format!(
                "trailers {:?}, expected {:?}",
                finished.trailers, expected
            ));
        }
        TestResult::passed()
    }

    #[test]
    fn any_split_of_an_encoding_decodes_to_its_payload_and_trailers() {
        QuickCheck::new().tests(3000).gen(Gen::new(400)).quickcheck(
            round_trips as fn(Vec<u8>, ChunkSize, Vec<Trailer>, Vec<u8>, bool) -> TestResult,
        );
    }

    /// Whatever the outcome, a decode that succeeds must account for every byte it emitted.
    fn consistent(result: Result<(Vec<u8>, AwsChunkedTrailers), AwsChunkedError>) -> TestResult {
        match result {
            Ok((decoded, finished)) if finished.decoded_len != decoded.len() as u64 => {
                TestResult::error(format!(
                    "emitted {} bytes but decoded_len is {}",
                    decoded.len(),
                    finished.decoded_len
                ))
            }
            _ => TestResult::passed(),
        }
    }

    #[test]
    fn arbitrary_bytes_decode_or_error_without_panicking() {
        fn property(bytes: Vec<u8>, reads: Vec<u8>) -> TestResult {
            consistent(decode_in_reads(&bytes, &reads))
        }
        QuickCheck::new()
            .tests(5000)
            .gen(Gen::new(600))
            .quickcheck(property as fn(Vec<u8>, Vec<u8>) -> TestResult);
    }

    /// Arbitrary bytes rarely get past the first header line, so also corrupt valid encodings:
    /// overwrite, insert or delete bytes at arbitrary positions.
    #[test]
    fn corrupted_encodings_decode_or_error_without_panicking() {
        fn property(
            payload: Vec<u8>,
            chunk: ChunkSize,
            trailers: Vec<Trailer>,
            edits: Vec<(u16, u8, u8)>,
            reads: Vec<u8>,
            bare: bool,
        ) -> TestResult {
            let mut encoded = encode(&payload, chunk, &trailers, bare);
            for (at, byte, op) in edits.iter().take(8) {
                if encoded.is_empty() {
                    break;
                }
                let at = usize::from(*at) % encoded.len();
                match op % 3 {
                    0 => encoded[at] = *byte,
                    1 => encoded.insert(at, *byte),
                    _ => {
                        encoded.remove(at);
                    }
                }
            }
            consistent(decode_in_reads(&encoded, &reads))
        }
        QuickCheck::new().tests(5000).gen(Gen::new(300)).quickcheck(
            property
                as fn(
                    Vec<u8>,
                    ChunkSize,
                    Vec<Trailer>,
                    Vec<(u16, u8, u8)>,
                    Vec<u8>,
                    bool,
                ) -> TestResult,
        );
    }

    fn no_prefix_completes(
        payload: Vec<u8>,
        chunk: ChunkSize,
        trailers: Vec<Trailer>,
        reads: Vec<u8>,
        bare: bool,
    ) -> TestResult {
        let encoded = encode(&payload, chunk, &trailers, bare);
        for cut in 0..encoded.len() {
            if let Ok((decoded, _)) = decode_in_reads(&encoded[..cut], &reads) {
                return TestResult::error(format!(
                    "a {cut}-byte prefix of a {}-byte encoding finished as a complete body of \
                     {} bytes",
                    encoded.len(),
                    decoded.len()
                ));
            }
        }
        TestResult::passed()
    }

    #[test]
    fn no_truncation_of_an_encoding_yields_a_complete_payload() {
        QuickCheck::new().tests(400).gen(Gen::new(120)).quickcheck(
            no_prefix_completes
                as fn(Vec<u8>, ChunkSize, Vec<Trailer>, Vec<u8>, bool) -> TestResult,
        );
    }
}
