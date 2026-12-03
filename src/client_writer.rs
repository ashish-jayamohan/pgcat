//! The client's end of its connection to pgcat.

use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{ready, Context, Poll};

use tokio::io::AsyncWrite;

/// Writes to the client, and notes whether the client has been sent a
/// ReadyForQuery since pgcat last sent a server something for it. Until it
/// has, what pgcat sent may have run, whatever the client was told.
pub struct ClientWriter<T> {
    inner: T,
    /// Set when pgcat sends a server something for the client, cleared once a
    /// whole ReadyForQuery is written to the client. Atomic because pgcat
    /// forwards through a shared reference to the client.
    unanswered: AtomicBool,
    frames: Frames,
    /// The status of the transaction pgcat keeps for the client on several
    /// shards, if it keeps one: `T`, or `E` once the client was sent an
    /// error. Every ReadyForQuery carries it, whatever status it was written
    /// with: no one server's is the transaction's.
    pub transaction: Option<u8>,
}

impl<T> ClientWriter<T> {
    /// `inner` must be at a message boundary, as it is once startup is over.
    pub fn new(inner: T) -> ClientWriter<T> {
        ClientWriter {
            inner,
            unanswered: AtomicBool::new(false),
            frames: Frames::default(),
            transaction: None,
        }
    }

    /// pgcat is sending a server something for the client: the client's
    /// messages, or a plugin hook's query that was cut off or lost the server.
    pub fn forwarded(&self) {
        self.unanswered.store(true, Ordering::Relaxed);
    }

    /// pgcat sent a server something for the client, and hasn't sent the
    /// client a ReadyForQuery since.
    pub fn unanswered(&self) -> bool {
        self.unanswered.load(Ordering::Relaxed)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for ClientWriter<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        // In a transaction pgcat keeps, the client is sent a copy: each
        // ReadyForQuery in it says how the transaction stands.
        let mut copy = Vec::new();
        let buf = match this.transaction {
            Some(mut status) => {
                copy.extend_from_slice(buf);
                this.frames
                    .clone()
                    .follow(buf, |message, at| match message {
                        b'E' => status = b'E',
                        b'Z' => copy[at] = status,
                        _ => (),
                    });
                &copy[..]
            }
            None => buf,
        };
        let written = ready!(Pin::new(&mut this.inner).poll_write(cx, buf))?;

        let mut failed = false;
        if this
            .frames
            .follow(&buf[..written], |message, _| failed |= message == b'E')
        {
            *this.unanswered.get_mut() = false;
        }
        if failed {
            this.transaction = this.transaction.map(|_| b'E');
        }
        Poll::Ready(Ok(written))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

/// A message's type byte and length.
const HEADER: usize = 5;

/// Where the bytes written so far leave off in the messages they carry.
#[derive(Clone, Default)]
struct Frames {
    header: [u8; HEADER],
    /// How much of the current message's header has been written.
    header_len: usize,
    /// How much of the current message's body is still to come.
    body_left: usize,
}

impl Frames {
    /// Follow `bytes` through the messages they carry: whether a ReadyForQuery
    /// ends in them. `body` is told the type of each message that has some
    /// of its body in `bytes`, and where that starts.
    fn follow(&mut self, bytes: &[u8], mut body: impl FnMut(u8, usize)) -> bool {
        let mut ready = false;
        let mut at = 0;
        while at < bytes.len() {
            let bytes = &bytes[at..];
            if self.header_len < HEADER {
                let n = (HEADER - self.header_len).min(bytes.len());
                self.header[self.header_len..self.header_len + n].copy_from_slice(&bytes[..n]);
                self.header_len += n;
                at += n;
                if self.header_len < HEADER {
                    break;
                }
                let len = i32::from_be_bytes([
                    self.header[1],
                    self.header[2],
                    self.header[3],
                    self.header[4],
                ]);
                self.body_left = usize::try_from(len).unwrap_or(0).saturating_sub(4);
            } else {
                body(self.header[0], at);
                let n = self.body_left.min(bytes.len());
                self.body_left -= n;
                at += n;
            }
            if self.body_left == 0 {
                ready |= self.header[0] == b'Z';
                self.header_len = 0;
            }
        }
        ready
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    fn message(code: u8, body: &[u8]) -> Vec<u8> {
        let mut message = vec![code];
        message.extend_from_slice(&(body.len() as i32 + 4).to_be_bytes());
        message.extend_from_slice(body);
        message
    }

    #[test]
    fn a_ready_for_query_is_found_however_the_bytes_are_split() {
        let mut bytes = message(b'C', b"INSERT 0 1\0");
        bytes.extend(message(b'2', b""));
        bytes.extend(message(b'Z', b"I"));
        for split in 0..=bytes.len() {
            let mut frames = Frames::default();
            let first = frames.follow(&bytes[..split], |_, _| ());
            let second = frames.follow(&bytes[split..], |_, _| ());
            assert_eq!((first, second), (split == bytes.len(), split < bytes.len()));
        }
    }

    #[test]
    fn a_z_inside_a_message_is_not_a_ready_for_query() {
        let mut frames = Frames::default();
        let row = message(b'd', &message(b'Z', b"I"));
        assert!(!frames.follow(&row, |_, _| ()));
        assert!(!frames.follow(&message(b'C', b"COPY 1\0"), |_, _| ()));
        assert!(frames.follow(&message(b'Z', b"I"), |_, _| ()));
    }

    #[test]
    fn a_length_below_four_ends_the_message_at_its_header() {
        let mut frames = Frames::default();
        for len in [i32::MIN, -1, 0, 3] {
            let mut short = vec![b'C'];
            short.extend_from_slice(&len.to_be_bytes());
            assert!(!frames.follow(&short, |_, _| ()));
        }
        assert!(frames.follow(&message(b'Z', b"I"), |_, _| ()));
    }

    #[tokio::test]
    async fn a_transaction_pgcat_keeps_is_the_one_a_ready_for_query_tells_of() {
        let reply = |status: &[u8]| {
            let mut reply = message(b'C', b"SELECT 1\0");
            reply.extend(message(b'Z', status));
            reply
        };
        let failure = |status: &[u8]| {
            let mut failure = message(b'E', b"SERROR\0\0");
            failure.extend(message(b'Z', status));
            failure
        };
        // However the bytes are split: one write takes `split` of them.
        let whole = [reply(b"I"), failure(b"I"), reply(b"T")].concat();
        for split in 0..=whole.len() {
            let mut writer = ClientWriter::new(Vec::new());
            writer.transaction = Some(b'T');
            writer.write_all(&whole[..split]).await.unwrap();
            writer.write_all(&whole[split..]).await.unwrap();
            // It fails at the error: the server that sent the last reply
            // was not the one that failed.
            assert_eq!(
                writer.inner,
                [reply(b"T"), failure(b"E"), reply(b"E")].concat()
            );
            assert_eq!(writer.transaction, Some(b'E'));
        }

        // Without one, the client gets what was written.
        let mut writer = ClientWriter::new(Vec::new());
        writer.write_all(&whole).await.unwrap();
        assert_eq!(writer.inner, whole);
        assert_eq!(writer.transaction, None);
    }

    #[tokio::test]
    async fn only_a_whole_ready_for_query_answers_what_was_forwarded() {
        let mut writer = ClientWriter::new(Vec::new());
        assert!(!writer.unanswered());
        writer.forwarded();
        let complete = message(b'C', b"INSERT 0 1\0");
        writer.write_all(&complete).await.unwrap();
        assert!(writer.unanswered());
        let ready = message(b'Z', b"I");
        writer.write_all(&ready[..HEADER]).await.unwrap();
        assert!(writer.unanswered());
        writer.write_all(&ready[HEADER..]).await.unwrap();
        assert!(!writer.unanswered());
        assert_eq!(writer.inner, [complete, ready].concat());
    }
}
