//! A request keeps its accept-time deadline while queued and during body I/O.

use crate::auth::{Identity, Manifest};
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use std::{
    io::{self, ErrorKind, Read, Write},
    net::TcpStream,
    time::{Duration, Instant},
};

pub(crate) fn decimal(s: &str, max: usize) -> Option<usize> {
    if (s.len() > 1 && s.starts_with('0')) || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok().filter(|n| *n <= max)
}

pub(crate) fn name_valid(s: &str) -> bool {
    (1..=64).contains(&s.len())
        && s.bytes()
            .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-'))
}

pub(crate) fn hex_valid(s: &str, len: usize) -> bool {
    s.len() == len && s.bytes().all(|b| matches!(b, b'a'..=b'f' | b'0'..=b'9'))
}

pub(crate) fn parse_digest(s: &str) -> Option<[u8; 32]> {
    if !hex_valid(s, 64) {
        return None;
    }
    let mut digest = [0; 32];
    for (i, byte) in digest.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).ok()?;
    }
    Some(digest)
}

pub(crate) struct Pending {
    pub(crate) socket: TcpStream,
    pub(crate) deadline: Instant,
    buf: [u8; 514],
    used: usize,
}

impl Pending {
    pub(crate) fn new(socket: TcpStream) -> Self {
        Self {
            socket,
            deadline: Instant::now() + Duration::from_secs(5),
            buf: [0; 514],
            used: 0,
        }
    }

    /// Only the header is ASCII. The same read may include binary payload.
    pub(crate) fn advance(&mut self) -> io::Result<Option<usize>> {
        let start = self.used;
        let count = match self.socket.read(&mut self.buf[start..]) {
            Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
            Ok(n) => n,
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {
                return Ok(None);
            }
            Err(e) => return Err(e),
        };
        self.used += count;
        for i in start..self.used {
            match self.buf[i] {
                b'\n' if i <= 512 => return Ok(Some(i)),
                32..=126 if i < 512 => (),
                _ => return Err(ErrorKind::InvalidData.into()),
            }
        }
        Ok(None)
    }

    pub(crate) fn authenticate<'a>(
        &mut self,
        end: usize,
        manifest: &'a Manifest,
    ) -> Result<(&'a Identity, String), &'static [u8]> {
        let header = std::str::from_utf8(&self.buf[..end]).expect("printable ASCII header");
        if header.starts_with(' ') || header.ends_with(' ') || header.contains("  ") {
            return Err(b"ERR BAD\n");
        }
        let Some((token, command)) = header.split_once(' ') else {
            return Err(b"ERR BAD\n");
        };
        let id = manifest.lookup(token);
        let start = token.len();
        let command = command.to_owned();
        self.buf[..start].fill(0);
        match id {
            Some(id) => Ok((id, command)),
            None => Err(b"ERR AUTH\n"),
        }
    }

    pub(crate) fn into_request(self, id: &Identity, end: usize) -> Request {
        Request {
            socket: self.socket,
            deadline: self.deadline,
            prefix: io::Cursor::new(self.buf[end + 1..self.used].to_vec()),
            tenant: id.tenant,
            #[cfg(feature = "postgres")]
            principal: id.principal.clone(),
            tenant_name: id.tenant_name.clone(),
        }
    }
}

pub(crate) struct Request {
    pub(crate) tenant: usize,
    #[cfg(feature = "postgres")]
    pub(crate) principal: String,
    pub(crate) tenant_name: String,
    pub(crate) deadline: Instant,
    pub(crate) socket: TcpStream,
    prefix: io::Cursor<Vec<u8>>,
}

impl Request {
    fn transfer(
        &mut self,
        event: PollFlags,
        mut op: impl FnMut(&mut TcpStream) -> io::Result<usize>,
    ) -> io::Result<usize> {
        loop {
            let Some(left) = self.deadline.checked_duration_since(Instant::now()) else {
                return Err(ErrorKind::TimedOut.into());
            };
            match op(&mut self.socket) {
                Err(e) if e.kind() == ErrorKind::WouldBlock => (),
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                result => return result,
            }
            let mut fd = [PollFd::new(&self.socket, event)];
            let timeout = Timespec::try_from(left).expect("bounded by five seconds");
            match poll(&mut fd, Some(&timeout)) {
                Err(rustix::io::Errno::INTR) => continue,
                Err(e) => return Err(e.into()),
                Ok(0) => return Err(ErrorKind::TimedOut.into()),
                // A hangup can still leave bytes to read. Let the socket
                // distinguish buffered data from EOF or a hard error.
                Ok(_) if !fd[0].revents().contains(event) => return op(&mut self.socket),
                Ok(_) => (),
            }
        }
    }

    pub(crate) fn read_exact(&mut self, mut buf: &mut [u8]) -> io::Result<()> {
        let prefix = self.prefix.read(buf)?;
        buf = &mut buf[prefix..];
        while !buf.is_empty() {
            let n = self.transfer(PollFlags::IN, |socket| socket.read(buf))?;
            if n == 0 {
                return Err(ErrorKind::UnexpectedEof.into());
            }
            buf = &mut buf[n..];
        }
        Ok(())
    }

    pub(crate) fn write_all(&mut self, mut buf: &[u8]) -> io::Result<()> {
        while !buf.is_empty() {
            let n = self.transfer(PollFlags::OUT, |socket| socket.write(buf))?;
            if n == 0 {
                return Err(ErrorKind::WriteZero.into());
            }
            buf = &buf[n..];
        }
        Ok(())
    }

    pub(crate) fn reply(&mut self, line: &str) -> io::Result<()> {
        self.write_all(format!("{line}\n").as_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_is_bounded_and_canonical() {
        assert_eq!(decimal("0", 0), Some(0));
        assert_eq!(decimal("65535", 65535), Some(65535));
        for s in [
            "",
            "00",
            "01",
            "+1",
            "-0",
            " 1",
            "65536",
            "18446744073709551616",
        ] {
            assert_eq!(decimal(s, 65535), None);
        }
    }
}
