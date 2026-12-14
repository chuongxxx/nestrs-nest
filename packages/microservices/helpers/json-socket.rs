use serde::{Serialize, de::DeserializeOwned};
use std::{io, time::Duration};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};

const DELIMITER: u8 = b'#';
const MAX_PREFIX: usize = 32;

#[derive(Clone, Debug)]
pub struct JsonSocketOptions {
    pub maxBufferSize: usize,
    pub maxSendBufferSize: usize,
    pub incompleteMessageTimeout: Duration,
    pub messageReceiveTimeout: Duration,
    pub drainTimeout: Duration,
}
impl Default for JsonSocketOptions {
    fn default() -> Self {
        Self {
            maxBufferSize: 16 * 1024 * 1024,
            maxSendBufferSize: 128 * 1024 * 1024,
            incompleteMessageTimeout: Duration::from_secs(30),
            messageReceiveTimeout: Duration::from_secs(300),
            drainTimeout: Duration::from_secs(30),
        }
    }
}

// A zero timeout disables just this deadline. A successful read or write
// restarts the idle timer but never extends the whole-frame deadline.
async fn timed<T>(
    duration: Duration,
    message: &'static str,
    job: impl std::future::Future<Output = io::Result<T>>,
) -> io::Result<T> {
    if duration.is_zero() {
        return job.await;
    }
    tokio::time::timeout(duration, job)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, message))?
}
pub struct JsonSocketReader<R> {
    reader: BufReader<R>,
    options: JsonSocketOptions,
}
impl<R: AsyncRead + Unpin> JsonSocketReader<R> {
    pub fn new(reader: R, options: JsonSocketOptions) -> Self {
        Self {
            reader: BufReader::new(reader),
            options,
        }
    }

    pub async fn readPacket<T: DeserializeOwned>(&mut self) -> io::Result<Option<T>> {
        let mut first = [0];
        if self.reader.read(&mut first).await? == 0 {
            return Ok(None);
        }
        let timeout = self.options.messageReceiveTimeout;
        let packet = timed(
            timeout,
            "RPC packet receive deadline exceeded",
            self.readFrame(first[0]),
        )
        .await?;
        serde_json::from_slice(&packet)
            .map(Some)
            .map_err(io::Error::other)
    }

    async fn readFrame(&mut self, mut next: u8) -> io::Result<Vec<u8>> {
        let idle = self.options.incompleteMessageTimeout;
        let mut units = 0usize;
        let mut prefix = 0;
        while next != DELIMITER {
            prefix += 1;
            if !next.is_ascii_digit() || prefix > MAX_PREFIX {
                return Err(invalid("invalid RPC packet length"));
            }
            units = units
                .checked_mul(10)
                .and_then(|size| size.checked_add(usize::from(next - b'0')))
                .filter(|size| *size <= self.options.maxBufferSize)
                .ok_or_else(|| invalid("RPC packet exceeds maximum length"))?;
            next = timed(idle, "incomplete RPC packet", self.reader.read_u8()).await?;
        }
        if units == 0 {
            return Err(invalid("empty RPC packet"));
        }
        let mut body = Vec::with_capacity(units.min(8192));
        while units > 0 {
            let buffer = timed(idle, "incomplete RPC packet", self.reader.fill_buf()).await?;
            if buffer.is_empty() {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            let mut offset = 0;
            while offset < buffer.len() && units > 0 {
                let width = utf8Width(buffer[offset])?;
                let end = offset + width;
                if end > buffer.len() {
                    break;
                }
                let encoded = &buffer[offset..end];
                units = units
                    .checked_sub(utf16Width(encoded)?)
                    .ok_or_else(|| invalid("RPC packet ends inside a UTF-16 character"))?;
                offset = end;
            }
            body.extend_from_slice(&buffer[..offset]);
            if offset == buffer.len() || units == 0 {
                self.reader.consume(offset);
                continue;
            }
            let width = utf8Width(buffer[offset])?;
            let partial = &buffer[offset..];
            let mut encoded = [0u8; 4];
            encoded[..partial.len()].copy_from_slice(partial);
            let used = partial.len();
            self.reader.consume(offset + used);
            for byte in &mut encoded[used..width] {
                *byte = timed(idle, "incomplete RPC packet", self.reader.read_u8()).await?;
            }
            units = units
                .checked_sub(utf16Width(&encoded[..width])?)
                .ok_or_else(|| invalid("RPC packet ends inside a UTF-16 character"))?;
            body.extend_from_slice(&encoded[..width]);
        }
        Ok(body)
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
fn utf8Width(byte: u8) -> io::Result<usize> {
    match byte {
        0x00..=0x7f => Ok(1),
        0xc2..=0xdf => Ok(2),
        0xe0..=0xef => Ok(3),
        0xf0..=0xf4 => Ok(4),
        _ => Err(invalid("RPC packet contains invalid UTF-8")),
    }
}
fn utf16Width(encoded: &[u8]) -> io::Result<usize> {
    if encoded.len() == 1 {
        return Ok(1);
    }
    let character = std::str::from_utf8(encoded)
        .map_err(|_| invalid("RPC packet contains invalid UTF-8"))?
        .chars()
        .next()
        .ok_or_else(|| invalid("missing Unicode character"))?;
    Ok(character.len_utf16())
}

pub async fn writePacket<W: AsyncWrite + Unpin, T: Serialize>(
    writer: &mut W,
    packet: &T,
    options: &JsonSocketOptions,
) -> io::Result<()> {
    let frame = encodePacket(packet, options)?;
    writeFrame(writer, &frame, options).await
}
pub(crate) fn encodePacket<T: Serialize>(
    packet: &T,
    options: &JsonSocketOptions,
) -> io::Result<Vec<u8>> {
    let body = serde_json::to_string(packet).map_err(io::Error::other)?;
    let units = body.encode_utf16().count();
    let prefix = format!("{units}#");
    if options.maxSendBufferSize != 0
        && prefix.len().saturating_add(body.len()) > options.maxSendBufferSize
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            crate::MaxSendBufferSizeExceededException::new(
                prefix.len() + body.len(),
                options.maxSendBufferSize,
            ),
        ));
    }
    let mut frame = prefix.into_bytes();
    frame.extend_from_slice(body.as_bytes());
    drop(body);
    Ok(frame)
}
pub(crate) async fn writeFrame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frame: &[u8],
    options: &JsonSocketOptions,
) -> io::Result<()> {
    let mut pending = frame;
    {
        while !pending.is_empty() {
            let written = timed(
                options.drainTimeout,
                "RPC peer did not read pending response",
                writer.write(pending),
            )
            .await?;
            if written == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            pending = &pending[written..];
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{io::duplex, time::sleep};
    #[tokio::test(start_paused = true)]
    async fn idle_resets_but_frame_deadline_does_not() {
        for (idle, total, expected) in [
            (10, 100, "incomplete RPC packet"),
            (30, 45, "RPC packet receive deadline exceeded"),
            (0, 0, "ok"),
            (30, 100, "ok"),
        ] {
            let (mut tx, rx) = duplex(128);
            let opts = JsonSocketOptions {
                incompleteMessageTimeout: Duration::from_millis(idle),
                messageReceiveTimeout: Duration::from_millis(total),
                ..Default::default()
            };
            let mut reader = JsonSocketReader::new(rx, opts);
            let task = tokio::spawn(async move {
                for byte in b"2#42" {
                    tx.write_u8(*byte).await.unwrap();
                    sleep(Duration::from_millis(20)).await;
                }
            });
            let packet = reader.readPacket::<u32>().await;
            if expected == "ok" {
                assert_eq!(packet.unwrap(), Some(42));
            } else {
                let err = packet.unwrap_err();
                assert_eq!(err.kind(), io::ErrorKind::TimedOut);
                assert_eq!(err.to_string(), expected);
            }
            task.abort();
        }
    }
    #[tokio::test(start_paused = true)]
    async fn send_limit_counts_bytes_and_drain_tracks_progress() {
        let mut config = JsonSocketOptions {
            maxSendBufferSize: 7,
            maxBufferSize: 1,
            ..Default::default()
        };
        let mut output = Vec::new();
        assert!(writePacket(&mut output, &"😀", &config).await.is_err());
        assert!(output.is_empty());
        config.maxSendBufferSize = 8;
        writePacket(&mut output, &"😀", &config).await.unwrap();
        assert_eq!(output, "4#\"😀\"".as_bytes());
        let (mut writer, _reader) = duplex(1);
        let err = writePacket(&mut writer, &42, &config).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        let (mut tx, mut rx) = duplex(1);
        config.drainTimeout = Duration::from_millis(10);
        let reader = tokio::spawn(async move {
            for &expected in b"2#42" {
                sleep(Duration::from_millis(7)).await;
                assert_eq!(rx.read_u8().await.unwrap(), expected);
            }
        });
        writePacket(&mut tx, &42, &config).await.unwrap();
        reader.await.unwrap();
    }
}
