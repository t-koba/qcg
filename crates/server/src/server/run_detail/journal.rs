use super::super::artifact_response;
use super::super::config::AppState;
use super::super::error::{ApiHttpError, ReadContext};
use super::{
    IfNoneMatch, current_opaque_tag, if_none_match_matches, parse_if_none_match,
    reserved_conditional_response, tag_list_matches, weak_etag,
};
use axum::body::{Body, Bytes};
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::Response;
use futures_util::StreamExt as _;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

/// Counts the exact nonblank NDJSON bytes the merged view will serve without
/// retaining the source files. The merge preserves every nonblank line and
/// adds a newline only when a final line is unterminated.
pub(super) async fn count_journal_response_bytes(
    file: &mut tokio::fs::File,
    len: u64,
    source: &'static str,
) -> Result<u64, ApiHttpError> {
    use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _};

    file.seek(std::io::SeekFrom::Start(0))
        .await
        .map_err(|e| ApiHttpError::internal_in("measure_journal", source, e))?;
    let mut remaining = len;
    let mut chunk = [0; 8192];
    let mut line_len = 0_u64;
    let mut line_has_content = false;
    let mut output_len = 0_u64;
    while remaining != 0 {
        let chunk_len = remaining.min(chunk.len() as u64) as usize;
        let read = file
            .read(&mut chunk[..chunk_len])
            .await
            .map_err(|e| ApiHttpError::internal_in("measure_journal", source, e))?;
        if read == 0 {
            return Err(ApiHttpError::internal_in(
                "measure_journal",
                source,
                "journal_changed",
            ));
        }
        remaining -= read as u64;
        for byte in &chunk[..read] {
            line_len = line_len.checked_add(1).ok_or_else(|| {
                ApiHttpError::internal_in("measure_journal", source, "size_overflow")
            })?;
            if *byte == b'\n' {
                if line_has_content {
                    output_len = output_len.checked_add(line_len).ok_or_else(|| {
                        ApiHttpError::internal_in("measure_journal", source, "size_overflow")
                    })?;
                }
                line_len = 0;
                line_has_content = false;
            } else if !byte.is_ascii_whitespace() {
                line_has_content = true;
            }
        }
    }
    if line_len != 0 && line_has_content {
        let final_len = line_len
            .checked_add(1)
            .ok_or_else(|| ApiHttpError::internal_in("measure_journal", source, "size_overflow"))?;
        output_len = output_len
            .checked_add(final_len)
            .ok_or_else(|| ApiHttpError::internal_in("measure_journal", source, "size_overflow"))?;
    }
    file.seek(std::io::SeekFrom::Start(0))
        .await
        .map_err(|e| ApiHttpError::internal_in("measure_journal", source, e))?;
    Ok(output_len)
}

/// Reads only nonblank lines from a pinned NDJSON file. Whitespace-only
/// lines are ignored by the merged view and never retained; once a line's
/// first content byte proves it belongs in the output, its withheld
/// whitespace prefix (reread from the pinned file in bounded pieces when
/// non-empty) and every subsequent byte are appended directly into the
/// preallocated, expected-output-bounded buffer, keeping the file cursor at
/// the current chunk end after prefix rereads.
pub(super) async fn read_nonblank_pinned_journal(
    file: &mut tokio::fs::File,
    len: u64,
    expected_output_len: u64,
    source: &'static str,
) -> Result<Vec<u8>, ApiHttpError> {
    use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _};

    let expected_output_len = usize::try_from(expected_output_len)
        .map_err(|_| ApiHttpError::internal_in("filter_journal", source, "size_overflow"))?;
    file.seek(std::io::SeekFrom::Start(0))
        .await
        .map_err(|e| ApiHttpError::internal_in("filter_journal", source, e))?;
    let mut output = Vec::with_capacity(expected_output_len);
    let mut remaining = len;
    let mut offset = 0_u64;
    let mut line_start = 0_u64;
    let mut line_len = 0_u64;
    let mut line_has_content = false;
    let mut chunk = [0; 8192];
    let mut prefix_buf = [0; 8192];

    while remaining != 0 {
        let chunk_len = remaining.min(chunk.len() as u64) as usize;
        let read = file
            .read(&mut chunk[..chunk_len])
            .await
            .map_err(|e| ApiHttpError::internal_in("filter_journal", source, e))?;
        if read == 0 {
            return Err(ApiHttpError::internal_in(
                "filter_journal",
                source,
                "journal_changed",
            ));
        }
        remaining -= read as u64;
        let chunk_end = offset
            .checked_add(read as u64)
            .ok_or_else(|| ApiHttpError::internal_in("filter_journal", source, "size_overflow"))?;

        for (index, byte) in chunk[..read].iter().enumerate() {
            let absolute = offset + index as u64;
            line_len = line_len.checked_add(1).ok_or_else(|| {
                ApiHttpError::internal_in("filter_journal", source, "size_overflow")
            })?;
            if *byte == b'\n' {
                if line_has_content {
                    let next_len = output.len().checked_add(1).ok_or_else(|| {
                        ApiHttpError::internal_in("filter_journal", source, "size_overflow")
                    })?;
                    if next_len > expected_output_len {
                        return Err(ApiHttpError::internal_in(
                            "filter_journal",
                            source,
                            "journal_changed",
                        ));
                    }
                    output.push(*byte);
                }
                line_start = absolute + 1;
                line_len = 0;
                line_has_content = false;
            } else if byte.is_ascii_whitespace() {
                if line_has_content {
                    let next_len = output.len().checked_add(1).ok_or_else(|| {
                        ApiHttpError::internal_in("filter_journal", source, "size_overflow")
                    })?;
                    if next_len > expected_output_len {
                        return Err(ApiHttpError::internal_in(
                            "filter_journal",
                            source,
                            "journal_changed",
                        ));
                    }
                    output.push(*byte);
                }
            } else {
                if line_len > expected_output_len as u64 {
                    return Err(ApiHttpError::internal_in(
                        "filter_journal",
                        source,
                        "journal_changed",
                    ));
                }
                if !line_has_content {
                    // The first content byte proves the withheld line is
                    // nonblank: flush its whitespace prefix and this byte
                    // directly into the bounded output without a per-record
                    // buffer.
                    let total = (output.len() as u64).checked_add(line_len).ok_or_else(|| {
                        ApiHttpError::internal_in("filter_journal", source, "size_overflow")
                    })?;
                    if total > expected_output_len as u64 {
                        return Err(ApiHttpError::internal_in(
                            "filter_journal",
                            source,
                            "journal_changed",
                        ));
                    }
                    let mut prefix_remaining = line_len.checked_sub(1).ok_or_else(|| {
                        ApiHttpError::internal_in("filter_journal", source, "size_overflow")
                    })?;
                    if prefix_remaining != 0 {
                        file.seek(std::io::SeekFrom::Start(line_start))
                            .await
                            .map_err(|e| ApiHttpError::internal_in("filter_journal", source, e))?;
                        while prefix_remaining != 0 {
                            let want = prefix_remaining.min(prefix_buf.len() as u64) as usize;
                            let got = file.read(&mut prefix_buf[..want]).await.map_err(|e| {
                                ApiHttpError::internal_in("filter_journal", source, e)
                            })?;
                            if got == 0 {
                                return Err(ApiHttpError::internal_in(
                                    "filter_journal",
                                    source,
                                    "journal_changed",
                                ));
                            }
                            prefix_remaining -= got as u64;
                            let next_len = output.len().checked_add(got).ok_or_else(|| {
                                ApiHttpError::internal_in("filter_journal", source, "size_overflow")
                            })?;
                            if next_len > expected_output_len {
                                return Err(ApiHttpError::internal_in(
                                    "filter_journal",
                                    source,
                                    "journal_changed",
                                ));
                            }
                            output.extend_from_slice(&prefix_buf[..got]);
                        }
                        file.seek(std::io::SeekFrom::Start(chunk_end))
                            .await
                            .map_err(|e| ApiHttpError::internal_in("filter_journal", source, e))?;
                    }
                    {
                        let next_len = output.len().checked_add(1).ok_or_else(|| {
                            ApiHttpError::internal_in("filter_journal", source, "size_overflow")
                        })?;
                        if next_len > expected_output_len {
                            return Err(ApiHttpError::internal_in(
                                "filter_journal",
                                source,
                                "journal_changed",
                            ));
                        }
                        output.push(*byte);
                    }
                    line_has_content = true;
                } else {
                    let next_len = output.len().checked_add(1).ok_or_else(|| {
                        ApiHttpError::internal_in("filter_journal", source, "size_overflow")
                    })?;
                    if next_len > expected_output_len {
                        return Err(ApiHttpError::internal_in(
                            "filter_journal",
                            source,
                            "journal_changed",
                        ));
                    }
                    output.push(*byte);
                }
            }
        }
        offset = chunk_end;
    }

    if line_has_content {
        let next_len = output
            .len()
            .checked_add(1)
            .ok_or_else(|| ApiHttpError::internal_in("filter_journal", source, "size_overflow"))?;
        if next_len > expected_output_len {
            return Err(ApiHttpError::internal_in(
                "filter_journal",
                source,
                "journal_changed",
            ));
        }
        output.push(b'\n');
    }
    if output.len() != expected_output_len {
        return Err(ApiHttpError::internal_in(
            "filter_journal",
            source,
            "journal_changed",
        ));
    }
    Ok(output)
}

async fn read_pinned_journal(
    file: &mut tokio::fs::File,
    len: u64,
) -> Result<Vec<u8>, ApiHttpError> {
    use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _};

    file.seek(std::io::SeekFrom::Start(0))
        .await
        .map_err(|e| ApiHttpError::internal("read_pinned_journal", e))?;
    let len = usize::try_from(len)
        .map_err(|_| ApiHttpError::internal("read_pinned_journal", "size_overflow"))?;
    let mut bytes = vec![0; len];
    file.read_exact(&mut bytes)
        .await
        .map_err(|e| ApiHttpError::internal("read_pinned_journal", e))?;
    Ok(bytes)
}

/// Fixed streaming chunk for merged journal bodies: the merged view never
/// retains a full merged-body buffer, only the two filtered source buffers,
/// merged record descriptors, and one chunk.
pub(super) const MERGED_JOURNAL_CHUNK_BYTES: usize = 8 * 1024;

/// One nonblank NDJSON line owned by either pinned source buffer. `offset`
/// and `len` index that source (`0` durable, `1` observed); `terminated`
/// records whether the stored line already ends with `\n`.
#[derive(Clone, Copy)]
pub(super) struct MergedJournalRecord {
    pub(super) seq: u64,
    source: u8,
    offset: usize,
    len: usize,
    pub(super) terminated: bool,
}

/// Low-allocation top-level `seq` extractor: validates the full line as JSON
/// (including trailing input via `from_slice`'s end check) while retaining
/// only the last top-level `seq` number. Both keys and values are borrowed as
/// `&RawValue`, so large string/array/object payloads — including escaped
/// strings in unrelated keys and in `seq` itself — are validated without
/// materializing their unescaped contents; only the small raw `seq` slice is
/// parsed via `serde_json::Number::as_u64`. Only a top-level object whose
/// final `seq` is a `u64` succeeds; anything else (missing, non-`u64`,
/// malformed, or non-object) fails closed. Neither keys nor values are
/// retained in owned body-sized form.
struct JournalSeq {
    seq: Option<u64>,
}

/// Decodes one hex digit without allocating.
fn journal_hex_val(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Reads one validated four-digit Unicode escape from `bytes`.
fn journal_unicode_unit(bytes: &[u8], start: usize) -> Option<u16> {
    let digits = bytes.get(start..start.checked_add(4)?)?;
    let mut value = 0_u16;
    for digit in digits {
        value = (value << 4) | u16::from(journal_hex_val(*digit)?);
    }
    Some(value)
}

/// `RawValue` validates JSON syntax without decoding escaped strings. Preserve
/// `Value`'s stricter Unicode behavior by checking surrogate pairs in-place,
/// only when a raw value contains a Unicode escape; no string is materialized.
fn raw_strings_have_valid_surrogate_pairs(raw: &str) -> bool {
    if !raw.contains("\\u") {
        return true;
    }
    let bytes = raw.as_bytes();
    let mut index = 0_usize;
    while index < bytes.len() {
        if bytes[index] != b'"' {
            index += 1;
            continue;
        }
        index += 1;
        while index < bytes.len() && bytes[index] != b'"' {
            if bytes[index] != b'\\' {
                index += 1;
                continue;
            }
            let Some(&escape) = bytes.get(index + 1) else {
                return false;
            };
            if escape != b'u' {
                index += 2;
                continue;
            }
            let Some(first) = journal_unicode_unit(bytes, index + 2) else {
                return false;
            };
            if (0xdc00..0xe000).contains(&first) {
                return false;
            }
            if (0xd800..0xdc00).contains(&first) {
                let Some(low_start) = index.checked_add(8) else {
                    return false;
                };
                if bytes.get(index + 6..index + 8) != Some(b"\\u") {
                    return false;
                }
                let Some(second) = journal_unicode_unit(bytes, low_start) else {
                    return false;
                };
                if !(0xdc00..0xe000).contains(&second) {
                    return false;
                }
                index += 12;
            } else {
                index += 6;
            }
        }
        if index >= bytes.len() {
            return false;
        }
        index += 1;
    }
    true
}

/// Matches a borrowed raw JSON spelling of `seq` without allocating for
/// ordinary or long keys. Escaped spellings are decoded only when the raw
/// string can fit the JSON maximum for three `\uXXXX` characters (20 bytes
/// including quotes), so even a hostile key cannot create body-sized scratch.
fn raw_key_is_seq(raw: &str) -> bool {
    const MAX_SEQ_KEY_BYTES: usize = 2 + 3 * 6;
    raw == "\"seq\""
        || (raw.len() <= MAX_SEQ_KEY_BYTES
            && raw.as_bytes().contains(&b'\\')
            && serde_json::from_str::<String>(raw).is_ok_and(|key| key == "seq"))
}

struct JournalSeqVisitor;

impl<'de> serde::de::Visitor<'de> for JournalSeqVisitor {
    type Value = JournalSeq;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a JSON object with a u64 seq field")
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut seq = None;
        while let Some(key) = map.next_key::<&serde_json::value::RawValue>()? {
            if !raw_strings_have_valid_surrogate_pairs(key.get()) {
                return Err(serde::de::Error::custom("invalid journal key Unicode"));
            }
            let is_seq = raw_key_is_seq(key.get());
            let raw: &serde_json::value::RawValue = map.next_value()?;
            if !raw_strings_have_valid_surrogate_pairs(raw.get()) {
                return Err(serde::de::Error::custom("invalid journal value Unicode"));
            }
            if is_seq {
                seq = serde_json::from_str::<serde_json::Number>(raw.get())
                    .ok()
                    .and_then(|number| number.as_u64());
            }
        }
        Ok(JournalSeq { seq })
    }
}

impl<'de> serde::Deserialize<'de> for JournalSeq {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(JournalSeqVisitor)
    }
}

/// `serde_json::Value` rejects at the 128th open container. RawValue's
/// iterative scanner bypasses that guard, so preflight depth and number range
/// before it can grow nesting scratch or accept a number Value would reject.
const MAX_JOURNAL_JSON_DEPTH: usize = 127;

fn journal_json_within_value_limits(bytes: &[u8]) -> bool {
    let mut depth = 0_usize;
    let mut in_string = false;
    let mut escaped = false;
    let mut index = 0_usize;
    while index < bytes.len() {
        let byte = bytes[index];
        if in_string {
            match (escaped, byte) {
                (true, _) => escaped = false,
                (false, b'\\') => escaped = true,
                (false, b'"') => in_string = false,
                _ => {}
            }
            index += 1;
            continue;
        }

        match byte {
            b'"' => in_string = true,
            b'[' | b'{' => {
                depth += 1;
                if depth > MAX_JOURNAL_JSON_DEPTH {
                    return false;
                }
            }
            b']' | b'}' => depth = depth.saturating_sub(1),
            b'-' | b'0'..=b'9' => {
                let start = index;
                index += 1;
                while index < bytes.len()
                    && matches!(bytes[index], b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-')
                {
                    index += 1;
                }
                if serde_json::from_slice::<serde_json::Number>(&bytes[start..index]).is_err() {
                    return false;
                }
                continue;
            }
            _ => {}
        }
        index += 1;
    }
    true
}

/// Decodes the `seq` order of one filtered source buffer. A line that does
/// not parse or carries no seq fails the request instead of being dropped
/// silently: the journal view must never hide corruption.
pub(super) fn decode_journal_records(
    bytes: &[u8],
    source: u8,
) -> Result<Vec<MergedJournalRecord>, ApiHttpError> {
    let mut decoded = Vec::new();
    let mut offset = 0_usize;
    for line in bytes.split_inclusive(|byte| *byte == b'\n') {
        let len = line.len();
        let terminated = line.ends_with(b"\n");
        if !line.iter().all(u8::is_ascii_whitespace) {
            if !journal_json_within_value_limits(line) {
                return Err(ApiHttpError::internal(
                    "decode_journal_records",
                    "missing_seq",
                ));
            }
            let seq = serde_json::from_slice::<JournalSeq>(line)
                .map_err(|e| ApiHttpError::internal("decode_journal_records", e))?
                .seq
                .ok_or_else(|| ApiHttpError::internal("decode_journal_records", "missing_seq"))?;
            decoded.push(MergedJournalRecord {
                seq,
                source,
                offset,
                len,
                terminated,
            });
        }
        offset = offset
            .checked_add(len)
            .ok_or_else(|| ApiHttpError::internal("decode_journal_records", "size_overflow"))?;
    }
    Ok(decoded)
}

/// Merge the append-ordered source records by their shared seq space. Reject
/// duplicate or reordered sequence values instead of inventing a history.
fn merge_journal_records(
    durable: &[u8],
    observed: &[u8],
) -> Result<Vec<MergedJournalRecord>, ApiHttpError> {
    let durable = decode_journal_records(durable, 0)?;
    let observed = decode_journal_records(observed, 1)?;
    let mut merged = Vec::with_capacity(durable.len() + observed.len());
    let (mut durable_index, mut observed_index) = (0, 0);
    let mut last_seq = 0;

    while durable_index < durable.len() || observed_index < observed.len() {
        let record = match (durable.get(durable_index), observed.get(observed_index)) {
            (Some(left), Some(right)) if left.seq == right.seq => {
                return Err(ApiHttpError::internal(
                    "merge_journal_records",
                    "duplicate_seq",
                ));
            }
            (Some(left), Some(right)) if left.seq < right.seq => *left,
            (Some(_), Some(right)) => *right,
            (Some(record), None) => *record,
            (None, Some(record)) => *record,
            (None, None) => unreachable!("at least one stream has a record"),
        };
        if record.seq <= last_seq {
            return Err(ApiHttpError::internal(
                "merge_journal_records",
                "seq_not_increasing",
            ));
        }
        last_seq = record.seq;
        if record.source == 0 {
            durable_index += 1;
        } else {
            observed_index += 1;
        }
        merged.push(record);
    }
    Ok(merged)
}

/// Exact-body validator for the merged view without a merged-body buffer:
/// hashes the same bytes the stream serves (newline-normalized lines in
/// merged seq order) so the digest can never diverge from the body.
fn merged_journal_etag(
    durable: &Bytes,
    observed: &Bytes,
    records: &[MergedJournalRecord],
) -> String {
    use sha2::{Digest as _, Sha256};
    let mut hasher = Sha256::new();
    for record in records {
        let source: &[u8] = if record.source == 0 {
            durable
        } else {
            observed
        };
        hasher.update(&source[record.offset..record.offset + record.len]);
        if !record.terminated {
            hasher.update(b"\n");
        }
    }
    weak_etag(&hex::encode(hasher.finalize()))
}

/// Bounded streaming body over the two owned source buffers and their merged
/// record descriptors. Emits fixed-size chunks without a full merged-body
/// buffer. Holds the shared response-budget [`Reservation`] while the body is
/// unpolled; the reservation is released when the stream completes (taken
/// eagerly) or when the stream — and therefore the body — is dropped.
struct MergedJournalStream {
    durable: Bytes,
    observed: Bytes,
    records: Vec<MergedJournalRecord>,
    next: usize,
    offset: usize,
    reservation: Option<artifact_response::Reservation>,
}

impl futures_util::Stream for MergedJournalStream {
    type Item = Result<Bytes, io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.next >= self.records.len() {
            self.reservation.take();
            return Poll::Ready(None);
        }
        let mut chunk = Vec::with_capacity(MERGED_JOURNAL_CHUNK_BYTES);
        while chunk.len() < MERGED_JOURNAL_CHUNK_BYTES && self.next < self.records.len() {
            let record = &self.records[self.next];
            let source: &[u8] = if record.source == 0 {
                &self.durable
            } else {
                &self.observed
            };
            let total = record.len + usize::from(!record.terminated);
            let remaining = total - self.offset;
            let want = (MERGED_JOURNAL_CHUNK_BYTES - chunk.len()).min(remaining);
            if self.offset < record.len {
                let take = want.min(record.len - self.offset);
                chunk.extend_from_slice(
                    &source[record.offset + self.offset..record.offset + self.offset + take],
                );
                self.offset += take;
                if take < want {
                    chunk.push(b'\n');
                    self.offset += 1;
                }
            } else {
                debug_assert!(!record.terminated);
                chunk.push(b'\n');
                self.offset += 1;
            }
            if self.offset >= total {
                self.next += 1;
                self.offset = 0;
            }
        }
        Poll::Ready(Some(Ok(Bytes::from(chunk))))
    }
}

/// Merged journal response over the owned filtered buffers: moves the `Vec`s
/// into `Bytes` without copying, validates every line, checks the exact
/// output length, hashes the exact served bytes once for the weak exact-body
/// validator, and streams the merged order in fixed-size chunks with a known
/// `Content-Length`. A matching `If-None-Match` yields 304 and releases the
/// reservation without polling the body.
pub(super) fn merged_journal_response(
    headers: &HeaderMap,
    durable: Vec<u8>,
    observed: Vec<u8>,
    output_len: u64,
    reservation: artifact_response::Reservation,
) -> Result<Response, ApiHttpError> {
    let durable = Bytes::from(durable);
    let observed = Bytes::from(observed);
    let records = merge_journal_records(&durable, &observed)?;
    let mut total = 0_u64;
    for record in &records {
        let line_len = (record.len as u64)
            .checked_add(u64::from(!record.terminated))
            .ok_or_else(|| ApiHttpError::internal("merged_journal_response", "size_overflow"))?;
        total = total
            .checked_add(line_len)
            .ok_or_else(|| ApiHttpError::internal("merged_journal_response", "size_overflow"))?;
    }
    if total != output_len {
        return Err(ApiHttpError::internal(
            "merged_journal_response",
            "journal_changed",
        ));
    }
    let served = merged_journal_etag(&durable, &observed, &records);
    let precondition = parse_if_none_match(headers)?;
    if if_none_match_matches(&precondition, &current_opaque_tag(&served)) {
        return Response::builder()
            .status(StatusCode::NOT_MODIFIED)
            .header(header::ETAG, served)
            .header(header::CACHE_CONTROL, "no-store")
            .body(Body::empty())
            .map_err(|e| ApiHttpError::internal("merged_journal_response", e));
    }
    let stream = MergedJournalStream {
        durable,
        observed,
        records,
        next: 0,
        offset: 0,
        reservation: Some(reservation),
    };
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/x-ndjson")
        .header(header::ETAG, served)
        .header(header::CACHE_CONTROL, "no-store")
        .header(header::CONTENT_LENGTH, output_len)
        .body(Body::from_stream(stream))
        .map_err(|e| ApiHttpError::internal("merged_journal_response", e))
}
pub(crate) async fn read_journal(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, ApiHttpError> {
    ReadContext::new(&id, None)
        .scope(read_journal_response(state, id, headers))
        .await
}

async fn read_journal_response(
    state: Arc<AppState>,
    id: String,
    headers: HeaderMap,
) -> Result<Response, ApiHttpError> {
    // Bounded journal snapshots are admitted against the aggregate response
    // budget before their body is buffered and use exact-body validators.
    // Unbounded live tails remain constant-memory streams with a weak
    // revision validator over (size + mtime): hashing the full body upfront
    // would defeat streaming and risk OOM. Both shapes pin the file size at
    // open so slow clients cannot hold graceful drain open forever (E05).
    let shutdown = state.shutdown.clone();
    let mut stream = state
        .service
        .open_journal_stream(id)
        .await
        .map_err(|e| ApiHttpError::from_api("read_journal", e))?;
    // Merged view (ADR 0001): observation records live in the sibling
    // `audit.jsonl`, so the public journal view interleaves both streams by
    // seq. Count exact output bytes with a fixed-size buffer, then reserve
    // before reading or constructing the response body.
    if stream.audit.is_some() {
        let mut audit = stream.audit.take().expect("checked above");
        let durable_len =
            count_journal_response_bytes(&mut stream.file, stream.len, "journal.jsonl").await?;
        let audit_len =
            count_journal_response_bytes(&mut audit, stream.audit_len, "audit.jsonl").await?;
        let output_len = durable_len
            .checked_add(audit_len)
            .ok_or_else(|| ApiHttpError::internal("read_journal", "size_overflow"))?;
        let reservation = state.artifact_response_budget.reserve(output_len)?;
        let durable = read_nonblank_pinned_journal(
            &mut stream.file,
            stream.len,
            durable_len,
            "journal.jsonl",
        )
        .await?;
        let observed =
            read_nonblank_pinned_journal(&mut audit, stream.audit_len, audit_len, "audit.jsonl")
                .await?;
        return merged_journal_response(&headers, durable, observed, output_len, reservation);
    }
    if stream.limit.is_some() {
        // The open handle pins the durable file length. The service checked
        // the per-run limit at open; reserve its exact response bytes before
        // constructing the buffered body.
        let reservation = state.artifact_response_budget.reserve(stream.len)?;
        let bytes = read_pinned_journal(&mut stream.file, stream.len).await?;
        return reserved_conditional_response(&headers, bytes, reservation, "application/x-ndjson");
    }
    // Unbounded live tail with a weak revision validator (E16): the ETag
    // names (size_at_open + mtime) so a changed journal moves the validator
    // without hashing the full body. Conditional requests with a matching
    // validator yield 304 without streaming.
    use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _};
    let mut file = stream.file;
    let metadata = file
        .metadata()
        .await
        .map_err(|e| ApiHttpError::internal("journal_metadata", e))?;
    let size_at_open = metadata.len();
    // Nanosecond mtime with fail-closed metadata (E05/E16): second
    // granularity aliases distinct revisions within one second, and a
    // zero fallback aliases every metadata failure onto the epoch.
    // A metadata failure therefore refuses the conditional read instead
    // of serving a colliding weak validator.
    let mtime_nanos = metadata
        .modified()
        .map_err(|e| ApiHttpError::internal("journal_modified", e))?
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| ApiHttpError::internal("journal_modified", "before_unix_epoch"))?
        .as_nanos();
    let revision_etag = weak_etag(&format!("{size_at_open}-{mtime_nanos}"));
    // Weak comparison for the revision validator (same parser as exact-body
    // paths, single precondition surface).
    match parse_if_none_match(&headers)? {
        IfNoneMatch::Absent => {}
        IfNoneMatch::Star => {
            return Response::builder()
                .status(StatusCode::NOT_MODIFIED)
                .header(header::ETAG, revision_etag)
                .header(header::CACHE_CONTROL, "no-store")
                .body(Body::empty())
                .map_err(|e| ApiHttpError::internal("read_journal", e));
        }
        IfNoneMatch::Tags(tags) => {
            if tag_list_matches(&tags, &current_opaque_tag(&revision_etag)) {
                return Response::builder()
                    .status(StatusCode::NOT_MODIFIED)
                    .header(header::ETAG, revision_etag)
                    .header(header::CACHE_CONTROL, "no-store")
                    .body(Body::empty())
                    .map_err(|e| ApiHttpError::internal("read_journal", e));
            }
        }
    }
    // Rewind: `open_journal_stream` may leave the cursor elsewhere; the
    // bounded size above is measured from the start. A seek failure fails
    // closed instead of streaming from a wrong offset with 200 OK (E05).
    file.seek(std::io::SeekFrom::Start(0))
        .await
        .map_err(|e| ApiHttpError::internal("read_journal", e))?;
    let read = ReadContext::current();
    let body = Body::from_stream(
        tokio_util::io::ReaderStream::new(file.take(size_at_open))
            .inspect(move |chunk| {
                if let Err(error) = chunk {
                    tracing::error!(
                        diagnostic_code = "journal_stream_failed",
                        operation = "read_journal",
                        run_id = read.run_id,
                        cause = %super::super::error::io_cause(error),
                        "journal stream failed"
                    );
                }
            })
            .take_until(async move { shutdown.cancelled().await }),
    );
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/x-ndjson")
        .header(header::ETAG, revision_etag)
        .header(header::CACHE_CONTROL, "no-store")
        .body(body)
        .map_err(|e| ApiHttpError::internal("read_journal", e))
}
