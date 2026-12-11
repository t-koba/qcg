use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use engine::StepError;

/// Decodes canonical padded base64 through the single shared decoder in
/// `model`, so an HTTP body and a `FileValue` cannot disagree about which
/// spellings are valid.
pub(crate) fn strict_base64_decode(encoded: &str) -> Result<Vec<u8>, String> {
    model::decode_canonical_base64(encoded)
}

/// Decodes a workspace file to a target through the gateway: the source is
/// opened handle-relative and the target replaced handle-relative, so a
/// parent swapped after resolution cannot redirect either side (E13). The
/// decoder streams quadruplets straight into the staged output file, so a
/// large source is never buffered whole in memory.
pub(crate) async fn decode_base64_file_atomic(
    fs: &engine::FsGateway,
    source_path: &camino::Utf8Path,
    target_path: &camino::Utf8Path,
    input_limit: Option<usize>,
    unix_mode: Option<u32>,
    node_id: &str,
) -> Result<usize, StepError> {
    let mut source = fs
        .open_read_resolved(source_path)
        .map_err(|error| StepError::from_gateway(node_id, error))?;
    let output_bytes = fs
        .write_file_atomic_stream(
            target_path,
            unix_mode.map(|mode| mode & 0o777),
            move |output| decode_base64_stream(&mut source, output, input_limit),
        )
        .await
        .map_err(|error| map_base64_stream_error(node_id, error))?;
    Ok(output_bytes)
}

pub(crate) fn decode_base64_quartet(quartet: &[u8; 4]) -> Result<([u8; 3], usize, bool), String> {
    let first = base64_value(quartet[0])?;
    let second = base64_value(quartet[1])?;
    if quartet[2] == b'=' {
        if quartet[3] != b'=' || second & 0x0f != 0 {
            return Err("non-canonical base64 padding".into());
        }
        return Ok(([first << 2 | second >> 4, 0, 0], 1, true));
    }
    let third = base64_value(quartet[2])?;
    if quartet[3] == b'=' {
        if third & 0x03 != 0 {
            return Err("non-canonical base64 padding".into());
        }
        return Ok((
            [first << 2 | second >> 4, second << 4 | third >> 2, 0],
            2,
            true,
        ));
    }
    let fourth = base64_value(quartet[3])?;
    Ok((
        [
            first << 2 | second >> 4,
            second << 4 | third >> 2,
            third << 6 | fourth,
        ],
        3,
        false,
    ))
}

pub(crate) fn base64_value(byte: u8) -> Result<u8, String> {
    match byte {
        b'A'..=b'Z' => Ok(byte - b'A'),
        b'a'..=b'z' => Ok(byte - b'a' + 26),
        b'0'..=b'9' => Ok(byte - b'0' + 52),
        b'+' => Ok(62),
        b'/' => Ok(63),
        _ => Err("base64 contains a non-alphabet character".into()),
    }
}

/// Streaming base64 chunk length, a multiple of three so only the final
/// chunk can carry padding.
const BASE64_STREAM_CHUNK: usize = 3 * 16 * 1024;

/// Typed marker for safe base64 content diagnostics produced by the
/// parser, limits, or byte-count overflow below. Only errors carrying
/// this marker keep their message in `map_base64_stream_error`; every
/// other `GatewayError::Io` (source/output I/O, staging, backend
/// failures) is sanitized via `StepError::from_gateway`. The marker
/// holds only static vocabulary plus numeric budgets, never raw
/// source/output I/O text or paths.
#[derive(Debug)]
struct Base64ContentError(String);

impl std::fmt::Display for Base64ContentError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Base64ContentError {}

fn content_error(message: String) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, Base64ContentError(message))
}

/// Decodes padded base64 from any reader into any writer. Reads are
/// accumulated until a full quartet is available, so a short read (pipes,
/// sockets, line-buffered sources) can never split or misalign a quartet.
fn decode_base64_stream(
    source: &mut impl std::io::Read,
    output: &mut impl std::io::Write,
    input_limit: Option<usize>,
) -> std::io::Result<usize> {
    let mut quartet = [0_u8; 4];
    let mut finished = false;
    let mut encoded_bytes = 0_usize;
    let mut output_bytes = 0_usize;
    loop {
        let mut filled = 0_usize;
        while filled < quartet.len() {
            let read = source.read(&mut quartet[filled..])?;
            if read == 0 {
                break;
            }
            filled += read;
            encoded_bytes = encoded_bytes.saturating_add(read);
            if let Some(limit) = input_limit
                && encoded_bytes > limit
            {
                return Err(content_error(format!(
                    "base64 source exceeds {limit} bytes"
                )));
            }
        }
        if filled == 0 {
            break;
        }
        if filled != quartet.len() {
            return Err(content_error(
                "base64 input length must be a multiple of four".into(),
            ));
        }
        if finished {
            return Err(content_error(
                "base64 data appeared after terminal padding".into(),
            ));
        }
        let (decoded, decoded_len, terminal) =
            decode_base64_quartet(&quartet).map_err(content_error)?;
        output.write_all(&decoded[..decoded_len])?;
        output_bytes = output_bytes.checked_add(decoded_len).ok_or_else(|| {
            std::io::Error::other(Base64ContentError(
                "base64 output byte count overflowed".into(),
            ))
        })?;
        if let Some(limit) = input_limit
            && output_bytes > limit
        {
            return Err(content_error(format!(
                "base64 decoded output exceeds {limit} bytes"
            )));
        }
        finished = terminal;
    }
    Ok(output_bytes)
}

/// Encodes bytes from any reader into any writer. Input is accumulated into
/// a three-byte-aligned buffer so short reads never introduce padding in
/// the middle of the stream; only the final flush can pad.
fn encode_base64_stream(
    source: &mut impl std::io::Read,
    output: &mut impl std::io::Write,
    input_limit: Option<usize>,
) -> std::io::Result<usize> {
    let mut pending: Vec<u8> = Vec::with_capacity(BASE64_STREAM_CHUNK);
    let mut buffer = vec![0_u8; BASE64_STREAM_CHUNK];
    let mut total = 0_usize;
    loop {
        let read = source.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        total = total.checked_add(read).ok_or_else(|| {
            std::io::Error::other(Base64ContentError("base64 source size overflowed".into()))
        })?;
        if let Some(limit) = input_limit
            && total > limit
        {
            return Err(content_error(format!(
                "base64 source exceeds {limit} bytes"
            )));
        }
        pending.extend_from_slice(&buffer[..read]);
        while pending.len() >= BASE64_STREAM_CHUNK {
            let encoded = BASE64.encode(&pending[..BASE64_STREAM_CHUNK]);
            output.write_all(encoded.as_bytes())?;
            pending.drain(..BASE64_STREAM_CHUNK);
        }
    }
    if !pending.is_empty() {
        let encoded = BASE64.encode(&pending);
        output.write_all(encoded.as_bytes())?;
    }
    Ok(total)
}

/// Encodes a workspace file to a target through the gateway, with the same
/// handle-relative source and target guarantees as the decoder (E13). The
/// encoder streams three-byte-aligned chunks into the staged output, so
/// neither side is buffered whole and no interior padding can appear.
pub(crate) async fn encode_base64_file_atomic(
    fs: &engine::FsGateway,
    source_path: &camino::Utf8Path,
    target_path: &camino::Utf8Path,
    input_limit: Option<usize>,
    node_id: &str,
) -> Result<usize, StepError> {
    let mut source = fs
        .open_read_resolved(source_path)
        .map_err(|error| StepError::from_gateway(node_id, error))?;
    let source_bytes = fs
        .write_file_atomic_stream(target_path, None, move |output| {
            encode_base64_stream(&mut source, output, input_limit)
        })
        .await
        .map_err(|error| map_base64_stream_error(node_id, error))?;
    Ok(source_bytes)
}

/// Maps a base64 streaming write failure: only I/O errors carrying the
/// private `Base64ContentError` marker (parser, limit, overflow) keep
/// their message. Everything else — staging/backend failures, raw
/// source/output I/O, or a foreign `GatewayError::Io` whose text merely
/// resembles a base64 diagnostic — is sanitized via `from_gateway`
/// (cancellation maps to `Cancelled`).
fn map_base64_stream_error(node_id: &str, error: engine::GatewayError) -> StepError {
    if let engine::GatewayError::Io(inner) = &error
        && let Some(marker) = inner
            .get_ref()
            .and_then(|cause| cause.downcast_ref::<Base64ContentError>())
    {
        return StepError::failed(node_id, marker.0.clone());
    }
    StepError::from_gateway(node_id, error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Cursor, Read, Write};

    /// A reader that returns at most one byte per call, simulating pipe or
    /// socket short reads.
    struct OneByteReader<R>(R);

    impl<R: Read> Read for OneByteReader<R> {
        fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
            if buffer.is_empty() {
                return Ok(0);
            }
            self.0.read(&mut buffer[..1])
        }
    }

    fn sample_data() -> Vec<u8> {
        (0..=255_u8)
            .cycle()
            .take(3 * BASE64_STREAM_CHUNK + 7)
            .collect()
    }

    #[test]
    fn short_read_encoding_matches_a_single_pass() {
        // The encoder must buffer across short reads: encoding each read
        // independently would inject padding mid-stream.
        let data = sample_data();
        let mut streamed = Vec::new();
        let total =
            encode_base64_stream(&mut OneByteReader(Cursor::new(&data)), &mut streamed, None)
                .expect("encoding should succeed");
        assert_eq!(total, data.len());
        assert_eq!(
            String::from_utf8(streamed).expect("utf8"),
            BASE64.encode(&data)
        );
    }

    #[test]
    fn short_read_decoding_round_trips() {
        // The decoder must assemble full quartets across short reads.
        let data = sample_data();
        let encoded = BASE64.encode(&data);
        let mut decoded = Vec::new();
        let total = decode_base64_stream(
            &mut OneByteReader(Cursor::new(encoded.as_bytes())),
            &mut decoded,
            None,
        )
        .expect("decoding should succeed");
        assert_eq!(total, data.len());
        assert_eq!(decoded, data);
    }

    #[test]
    fn streaming_limits_apply_without_buffering_everything() {
        let data = sample_data();
        let mut sink = Vec::new();
        let error =
            encode_base64_stream(&mut OneByteReader(Cursor::new(&data)), &mut sink, Some(10))
                .expect_err("the source limit must fail");
        assert!(error.to_string().contains("base64 source exceeds 10 bytes"));
        let mut decoded = Vec::new();
        let error = decode_base64_stream(
            &mut OneByteReader(Cursor::new(b"AAAAA".as_slice())),
            &mut decoded,
            None,
        )
        .expect_err("a trailing partial quartet must fail");
        assert!(error.to_string().contains("multiple of four"));
    }

    #[tokio::test]
    async fn file_helpers_sanitize_gateway_open_and_preserve_content_errors() {
        use crate::common::json_test_helpers::Harness;
        let harness = Harness::new("base64-sanitize");
        let sentinel = "SENTINEL_B64_d4e5f6";
        // Gateway open: an outside source sanitizes the path.
        let outside = camino::Utf8PathBuf::from(format!("/tmp/{sentinel}_src"));
        let target = harness.run.fs.resolve_write("out.bin").unwrap();
        let error = decode_base64_file_atomic(
            &harness.run.fs,
            &outside,
            &target,
            Some(1024),
            None,
            "base64",
        )
        .await
        .unwrap_err();
        assert!(!error.to_string().contains(sentinel));
        assert!(!error.is_cancelled());
        let error =
            encode_base64_file_atomic(&harness.run.fs, &outside, &target, Some(1024), "base64")
                .await
                .unwrap_err();
        assert!(!error.to_string().contains(sentinel));
        assert!(!error.is_cancelled());
        // Content errors from the streaming closure keep their safe message.
        std::fs::write(harness.run.workspace.join("bad.b64"), b"!!!").unwrap();
        let source = harness.run.fs.resolve_read("bad.b64").unwrap();
        let target = harness.run.fs.resolve_write("bad.bin").unwrap();
        let error = decode_base64_file_atomic(
            &harness.run.fs,
            &source,
            &target,
            Some(1024),
            None,
            "base64",
        )
        .await
        .unwrap_err();
        let message = error.to_string();
        assert!(
            message.contains("non-alphabet") || message.contains("multiple of four"),
            "content error must be preserved: {message}"
        );
        assert!(!error.is_cancelled());
        // Cancellation still maps to `Cancelled`.
        let cancelled = engine::StepError::from_gateway("base64", engine::GatewayError::Canceled);
        assert!(cancelled.is_cancelled());
    }

    #[test]
    fn spoofed_base64_io_text_is_sanitized_while_marker_content_is_kept() {
        // An arbitrary `GatewayError::Io` whose text resembles a base64
        // diagnostic must not inherit the content-error path: without the
        // private marker it sanitizes to the generic I/O summary.
        let sentinel = "SENTINEL_B64_spoof_9f8e7d";
        for spoof in [
            format!("base64 /tmp/{sentinel}"),
            format!("non-canonical base64 padding {sentinel}"),
            format!("base64 input length must be a multiple of four {sentinel}"),
            format!("base64 data appeared after terminal padding {sentinel}"),
            format!("base64 contains a non-alphabet character {sentinel}"),
            format!("base64 source exceeds 10 bytes {sentinel}"),
        ] {
            let gateway = engine::GatewayError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                spoof,
            ));
            let error = map_base64_stream_error("base64", gateway);
            assert!(
                !error.to_string().contains(sentinel),
                "spoofed Io text must be sanitized: {error}"
            );
            assert!(!error.is_cancelled());
        }
        // Raw source I/O failures carry no marker, so they sanitize too.
        let gateway = engine::GatewayError::Io(std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            format!("base64 /tmp/{sentinel}: broken pipe"),
        ));
        let error = map_base64_stream_error("base64", gateway);
        assert!(!error.to_string().contains(sentinel));
        // A backend failure naming the sentinel sanitizes as well.
        let gateway = engine::GatewayError::PathDenied {
            path: camino::Utf8PathBuf::from(format!("/tmp/{sentinel}")),
            workspace: camino::Utf8PathBuf::from("/workspace"),
        };
        let error = map_base64_stream_error("base64", gateway);
        assert!(!error.to_string().contains(sentinel));
        // Errors carrying the private marker keep their safe message.
        for message in [
            "base64 input length must be a multiple of four",
            "base64 source exceeds 10 bytes",
            "base64 output byte count overflowed",
            "base64 source size overflowed",
            "non-canonical base64 padding",
            "base64 contains a non-alphabet character",
            "base64 data appeared after terminal padding",
            "base64 decoded output exceeds 10 bytes",
        ] {
            let gateway = engine::GatewayError::Io(content_error(message.to_owned()));
            let error = map_base64_stream_error("base64", gateway);
            assert!(
                error.to_string().contains(message),
                "marker content must be preserved: {error}"
            );
            assert!(!error.is_cancelled());
        }
        let gateway = engine::GatewayError::Io(std::io::Error::other(Base64ContentError(
            "base64 source size overflowed".into(),
        )));
        let error = map_base64_stream_error("base64", gateway);
        assert!(error.to_string().contains("base64 source size overflowed"));
    }

    #[test]
    fn writer_short_writes_are_retried_by_write_all() {
        // A writer may accept fewer bytes than offered; write_all must loop.
        struct OneByteWriter(Vec<u8>, usize);
        impl Write for OneByteWriter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                let take = bytes.len().min(1);
                self.0.extend_from_slice(&bytes[..take]);
                self.1 += take;
                Ok(take)
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let data = sample_data();
        let mut writer = OneByteWriter(Vec::new(), 0);
        let total = encode_base64_stream(&mut Cursor::new(&data), &mut writer, None)
            .expect("encoding should succeed");
        assert_eq!(total, data.len());
        assert_eq!(writer.0, BASE64.encode(&data).into_bytes());
    }
}
