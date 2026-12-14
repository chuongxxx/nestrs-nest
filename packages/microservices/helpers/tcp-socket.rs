use crate::{JsonSocketOptions, WritePacket};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio::sync::mpsc;
#[derive(Clone)]
pub(crate) struct TcpSocket {
    options: JsonSocketOptions,
    pending: Arc<AtomicUsize>,
    tx: mpsc::Sender<std::io::Result<Frame>>,
}
pub(crate) struct Frame {
    pub bytes: Vec<u8>,
    pending: Arc<AtomicUsize>,
}
impl Drop for Frame {
    fn drop(&mut self) {
        self.pending.fetch_sub(self.bytes.len(), Ordering::AcqRel);
    }
}
impl TcpSocket {
    pub fn new(
        options: JsonSocketOptions,
        capacity: usize,
    ) -> (Self, mpsc::Receiver<std::io::Result<Frame>>) {
        let (tx, rx) = mpsc::channel(capacity);
        (
            Self {
                options,
                pending: Arc::default(),
                tx,
            },
            rx,
        )
    }
    pub async fn sendMessage(&self, packet: WritePacket) -> bool {
        let Ok(slot) = self.tx.reserve().await else {
            return false;
        };
        let bytes = match super::json_socket::encodePacket(&packet, &self.options) {
            Ok(b) => b,
            Err(e) => {
                slot.send(Err(e));
                return false;
            }
        };
        let max = self.options.maxSendBufferSize;
        if let Err(queued) = self
            .pending
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                n.checked_add(bytes.len())
                    .filter(|total| max == 0 || *total <= max)
            })
        {
            slot.send(Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                crate::MaxSendBufferSizeExceededException::new(
                    queued.saturating_add(bytes.len()),
                    max,
                ),
            )));
            return false;
        }
        slot.send(Ok(Frame {
            bytes,
            pending: self.pending.clone(),
        }));
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn pending_bytes_include_multiple_queued_frames_and_release_on_drop() {
        let packet = WritePacket::next("a", 1.into());
        let mut options = JsonSocketOptions::default();
        let limit = super::super::json_socket::encodePacket(&packet, &options)
            .unwrap()
            .len();
        options.maxSendBufferSize = limit;
        let (socket, mut frames) = TcpSocket::new(options, 3);
        assert!(socket.sendMessage(packet.clone()).await);
        let frame = frames.recv().await.unwrap().unwrap();
        assert!(!socket.sendMessage(packet.clone()).await);
        assert!(frames.recv().await.unwrap().is_err());
        drop(frame);
        assert!(socket.sendMessage(packet).await);
    }
}
