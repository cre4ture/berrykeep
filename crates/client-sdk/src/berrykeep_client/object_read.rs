//! Stream valid object bytes immediately and report the exact prefix available for range resume.

use super::*;

#[derive(Clone, Copy)]
pub(super) struct ObjectReadOptions {
    pub range: Option<(u64, u64)>,
    accept_full_response: bool,
}

impl ObjectReadOptions {
    pub const FULL: Self = Self {
        range: None,
        accept_full_response: true,
    };

    pub fn range(range: (u64, u64), accept_full_response: bool) -> Self {
        Self {
            range: Some(range),
            accept_full_response,
        }
    }

    pub fn resume_after(&mut self, bytes_written: u64) {
        if bytes_written > 0
            && let Some((start, end)) = self.range
        {
            self.range = Some((start + bytes_written, end));
            self.accept_full_response = false;
        }
    }
}

#[derive(Debug)]
pub(super) enum ObjectReadFailure {
    Transport {
        error: anyhow::Error,
        output_reusable: bool,
    },
    InterruptedRange {
        error: anyhow::Error,
        bytes_written: u64,
    },
    RejectedResponse(StatusCode),
    Output(anyhow::Error),
}

impl ObjectReadFailure {
    fn body(error: anyhow::Error, ranged_response: bool, bytes_written: u64) -> Self {
        if ranged_response {
            Self::InterruptedRange {
                error,
                bytes_written,
            }
        } else {
            Self::Transport {
                error,
                output_reusable: bytes_written == 0,
            }
        }
    }
}

pub(super) async fn read_object_response_to_writer(
    mut response: StreamedRelativePathResponse,
    options: ObjectReadOptions,
    writer: &mut dyn Write,
) -> std::result::Result<StreamedTransportResponseMeta, ObjectReadFailure> {
    let accepted_status = match response.status {
        StatusCode::PARTIAL_CONTENT => options.range.is_some(),
        StatusCode::OK => options.accept_full_response,
        _ => false,
    };
    if !accepted_status {
        // Drop the rejected body before it can contaminate a resumable partial file.
        return Err(ObjectReadFailure::RejectedResponse(response.status));
    }
    let expected_range_length = options
        .range
        .filter(|_| response.status == StatusCode::PARTIAL_CONTENT)
        .map(|(start, end)| end - start + 1);
    let mut bytes_written = 0_u64;
    while let Some(chunk) = response.body.next().await {
        let chunk = match chunk {
            Err(_) if expected_range_length == Some(bytes_written) => break,
            chunk => chunk
                .context("failed reading streamed transport response body")
                .map_err(|error| {
                    ObjectReadFailure::body(error, expected_range_length.is_some(), bytes_written)
                })?,
        };
        if let Some(expected) = expected_range_length
            && bytes_written + chunk.len() as u64 > expected
        {
            return Err(ObjectReadFailure::InterruptedRange {
                error: anyhow!(
                    "object range response exceeds requested length: expected={expected} actual_at_least={}",
                    bytes_written + chunk.len() as u64
                ),
                bytes_written,
            });
        }
        if !chunk.is_empty() {
            writer
                .write_all(&chunk)
                .context("failed writing streamed transport response body")
                .map_err(ObjectReadFailure::Output)?;
        }
        bytes_written += chunk.len() as u64;
    }

    let expected_length = expected_range_length.or_else(|| {
        response
            .headers
            .get(CONTENT_LENGTH)?
            .to_str()
            .ok()?
            .parse::<u64>()
            .ok()
    });
    if let Some(expected) = expected_length
        && bytes_written != expected
    {
        return Err(ObjectReadFailure::body(
            anyhow!("incomplete object response body: expected={expected} actual={bytes_written}"),
            expected_range_length.is_some(),
            bytes_written,
        ));
    }

    writer
        .flush()
        .context("failed flushing streamed transport response body")
        .map_err(ObjectReadFailure::Output)?;
    Ok(StreamedTransportResponseMeta {
        status: response.status,
        headers: response.headers,
        bytes_written,
    })
}
