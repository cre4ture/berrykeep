//! Keep ranged object-read attempts transactional with respect to the destination writer.
//! Only one download segment (at most 1 MiB) is buffered; full-object responses still stream.

use super::*;

#[derive(Debug)]
pub(super) enum ObjectReadFailure {
    Transport {
        error: anyhow::Error,
        output_reusable: bool,
    },
    InterruptedRange(anyhow::Error),
    Output(anyhow::Error),
}

impl ObjectReadFailure {
    fn body(error: anyhow::Error, buffered_range: bool, bytes_written: u64) -> Self {
        if buffered_range {
            Self::InterruptedRange(error)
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
    range: Option<(u64, u64)>,
    writer: &mut dyn Write,
) -> std::result::Result<StreamedTransportResponseMeta, ObjectReadFailure> {
    let mut buffered_range = range
        .filter(|_| response.status == StatusCode::PARTIAL_CONTENT)
        .map(|(start, end)| (end - start + 1, Vec::new()));
    let mut bytes_written = 0_u64;
    while let Some(chunk) = response.body.next().await {
        let chunk = chunk
            .context("failed reading streamed transport response body")
            .map_err(|error| {
                ObjectReadFailure::body(error, buffered_range.is_some(), bytes_written)
            })?;
        if let Some((expected, segment)) = &mut buffered_range {
            if bytes_written + chunk.len() as u64 > *expected {
                return Err(ObjectReadFailure::InterruptedRange(anyhow!(
                    "object range response exceeds requested length: expected={} actual_at_least={}",
                    expected,
                    bytes_written + chunk.len() as u64,
                )));
            }
            segment.extend_from_slice(&chunk);
        } else if !chunk.is_empty() {
            writer
                .write_all(&chunk)
                .context("failed writing streamed transport response body")
                .map_err(ObjectReadFailure::Output)?;
        }
        bytes_written += chunk.len() as u64;
    }

    let expected_length = buffered_range
        .as_ref()
        .map(|(expected, _)| *expected)
        .or_else(|| {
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
            buffered_range.is_some(),
            bytes_written,
        ));
    }

    if let Some((_, segment)) = buffered_range {
        writer
            .write_all(&segment)
            .context("failed writing completed object range")
            .map_err(ObjectReadFailure::Output)?;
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
