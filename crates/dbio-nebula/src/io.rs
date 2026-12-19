//! The socket, its buffers, and Thrift's framed transport.
//!
//! A message is a frame: a four-byte big-endian length and that many
//! bytes. A reply is read whole into `buf` and parsed there in place; the
//! next request is written into `wbuf`, both kept for the connection's
//! life.

use crate::error::{Error, Result};
use dbio_core::connect::Connect;
use dbio_core::transport;
use std::io;
use std::time::Instant;

pub(crate) use dbio_core::stream::Stream;

const READ_BUF: usize = 64 * 1024;
/// A buffer grown past this for a large reply is shrunk back before the
/// next, so one huge result does not pin its memory on a pooled
/// connection.
const BUF_KEEP: usize = 16 << 20;

pub(crate) struct Io<S> {
    pub(crate) stream: S,
    /// The last reply: its frame header, then its payload.
    pub(crate) buf: Vec<u8>,
    /// The payload's length.
    len: usize,
    /// The request being written: a frame header's room, then the message.
    pub(crate) wbuf: Vec<u8>,
    max_message: usize,
    /// Set while a read or write waits. Still set at the next call, it
    /// means the future that waited was dropped part-way through an
    /// exchange, and where the connection stands is unknown.
    pub(crate) interrupted: bool,
    /// While connecting, when the login must be done by: a server that
    /// trickles its reply cannot stretch it past the connect timeout.
    pub(crate) deadline: Option<Instant>,
}

impl<S: Connect> Io<S> {
    pub(crate) fn new(stream: S, max_message: usize) -> Self {
        Self {
            stream,
            buf: vec![0; READ_BUF],
            len: 0,
            wbuf: Vec::with_capacity(4096),
            max_message,
            interrupted: false,
            deadline: None,
        }
    }

    /// The last reply's payload.
    #[inline]
    pub(crate) fn payload(&self) -> &[u8] {
        self.buf.get(4..4 + self.len).unwrap_or_default()
    }

    /// Starts a request: the frame header's room.
    #[inline]
    pub(crate) fn begin(&mut self) {
        self.wbuf.clear();
        self.wbuf.extend_from_slice(&[0; 4]);
    }

    /// Fills in the frame header of the request begun.
    fn seal(&mut self) -> Result<()> {
        let n = self.wbuf.len().saturating_sub(4);
        let n = u32::try_from(n).ok().filter(|&n| n <= i32::MAX as u32).ok_or(Error::Usage("a request over 2 GiB"))?;
        if let Some(h) = self.wbuf.get_mut(..4) {
            h.copy_from_slice(&n.to_be_bytes());
        }
        Ok(())
    }

    /// Sends the request begun, and nothing more: a oneway call.
    pub(crate) async fn send(&mut self) -> Result<()> {
        self.seal()?;
        self.interrupted = true;
        let r = transport::write_all(&mut self.stream, &self.wbuf).await;
        self.interrupted = false;
        r.map_err(Error::Io)
    }

    /// Sends the request begun and reads the reply whole: one write, and
    /// as few reads as the reply's size allows.
    pub(crate) async fn round_trip(&mut self) -> Result<()> {
        self.send().await?;
        self.len = 0;
        if self.buf.len() > BUF_KEEP {
            self.buf.truncate(READ_BUF);
            self.buf.shrink_to_fit();
        }
        self.interrupted = true;
        let mut w = 0;
        let r = async {
            self.fill(&mut w, 4).await?;
            let n = match self.buf.get(..4) {
                Some(&[a, b, c, d]) => u32::from_be_bytes([a, b, c, d]) as usize,
                _ => return Err(Error::Protocol("a short frame header")),
            };
            if n > self.max_message {
                return Err(Error::Protocol("a reply larger than the limit"));
            }
            if 4 + n > self.buf.len() {
                self.buf.resize(4 + n, 0);
            }
            self.fill(&mut w, 4 + n).await?;
            if w != 4 + n {
                return Err(Error::Protocol("bytes after the reply"));
            }
            self.len = n;
            Ok(())
        }
        .await;
        if r.is_ok() {
            self.interrupted = false;
        }
        r
    }

    /// Reads until `w` reaches `n`, filling what room there is.
    async fn fill(&mut self, w: &mut usize, n: usize) -> Result<()> {
        while *w < n {
            let room = self.buf.get_mut(*w..).unwrap_or_default();
            match transport::read(&mut self.stream, room).await {
                Ok(0) => return Err(Error::Io(io::ErrorKind::UnexpectedEof.into())),
                Ok(k) => {
                    *w += k;
                    if self.deadline.is_some_and(|d| Instant::now() > d) {
                        return Err(Error::Io(io::ErrorKind::TimedOut.into()));
                    }
                }
                Err(e) => return Err(Error::Io(e)),
            }
        }
        Ok(())
    }

    pub(crate) fn shutdown(&mut self) {
        self.stream.shutdown();
    }
}
