//! Keep partial headers out of the worker pool. Admission covers queued jobs
//! as well as running handlers, so one tenant cannot fill the queue.

use crate::{Manifest, Request, Service, wire::Pending};
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    io::Errno,
    process::{Resource, getrlimit},
};
use std::{
    io::{self, ErrorKind, Read, Write},
    net::{Ipv4Addr, Shutdown, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
        mpsc::{Receiver, SyncSender, TrySendError, sync_channel},
    },
    thread,
    time::{Duration, Instant},
};

const WORKERS: usize = 32;

struct Limits {
    queue: usize,
    headers: usize,
}

impl Limits {
    fn for_fds(soft: u64) -> io::Result<Self> {
        if soft < 256 {
            return Err(io::Error::other("descriptor limit below 256"));
        }
        let queue = match soft {
            0..512 => 32,
            512..4096 => 128,
            _ => 1024,
        };
        // Leave room for active sockets, storage handles and the listener.
        let headers = (soft - queue - 160).min(2048) as usize;
        Ok(Self {
            queue: queue as usize,
            headers,
        })
    }
}

struct Permit(Arc<AtomicUsize>);

impl Permit {
    fn reserve(active: &Arc<AtomicUsize>, limit: usize) -> Option<Self> {
        // Only the listener adds work. Workers can only free capacity.
        if active.load(Relaxed) >= limit {
            return None;
        }
        active.fetch_add(1, Relaxed);
        Some(Self(Arc::clone(active)))
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}

struct Job {
    request: Request,
    command: String,
    _permit: Permit,
}

// An early rejection may leave part of a request in the receive buffer.
// Send a FIN, then drain a bounded amount without waiting for another byte.
fn finish(mut socket: TcpStream) {
    let _ = socket.shutdown(Shutdown::Write);
    let mut discard = [0; 4096];
    for _ in 0..4 {
        if !matches!(socket.read(&mut discard), Ok(n) if n > 0) {
            break;
        }
    }
}

fn worker(queue: &Mutex<Receiver<Job>>, service: &Service) {
    loop {
        // Release the receiver lock before executing any command.
        let next = queue.lock().expect("worker queue").recv();
        let Ok(mut job) = next else { return };
        if Instant::now() >= job.request.deadline {
            continue;
        }
        let args: Vec<_> = job.command.split(' ').collect();
        // A failed socket write ends this connection. Never append a second reply.
        let _ = service.handle(&mut job.request, &args);
        finish(job.request.socket);
    }
}

#[derive(Default)]
struct Counts {
    accepted: usize,
    admitted: usize,
    rejected: usize,
}

impl Counts {
    fn reject(&mut self, mut socket: TcpStream, mut reason: &[u8]) {
        self.rejected += 1;
        // Retry a short write or an interruption without blocking admission.
        for _ in 0..4 {
            match socket.write(reason) {
                Ok(n) if n > 0 && n < reason.len() => reason = &reason[n..],
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                _ => break,
            }
        }
        finish(socket);
    }
}

// A pending connection can fail independently of the listener. Back off
// on resource pressure and network errors reported by accept on Linux.
fn accept_backoff(error: &io::Error) -> bool {
    match Errno::from_io_error(error) {
        #[cfg(target_os = "linux")]
        Some(Errno::NONET) => true,
        Some(
            Errno::MFILE
            | Errno::NFILE
            | Errno::NOBUFS
            | Errno::NOMEM
            | Errno::PROTO
            | Errno::NETDOWN
            | Errno::NETUNREACH
            | Errno::HOSTDOWN
            | Errno::HOSTUNREACH
            | Errno::NOPROTOOPT
            | Errno::OPNOTSUPP,
        ) => true,
        _ => false,
    }
}

struct Admission<'a> {
    manifest: &'a Manifest,
    queue: SyncSender<Job>,
    active: Vec<Arc<AtomicUsize>>,
    tenant_limit: usize,
    counts: Counts,
}

impl Admission<'_> {
    fn submit(&mut self, mut pending: Pending, end: usize) {
        let (id, command) = match pending.authenticate(end, self.manifest) {
            Ok(data) => data,
            Err(reason) => return self.counts.reject(pending.socket, reason),
        };
        let Some(permit) = Permit::reserve(&self.active[id.tenant], self.tenant_limit) else {
            return self.counts.reject(pending.socket, b"ERR BUSY\n");
        };
        let job = Job {
            request: pending.into_request(id, end),
            command,
            _permit: permit,
        };
        match self.queue.try_send(job) {
            Ok(()) => self.counts.admitted += 1,
            Err(TrySendError::Full(job) | TrySendError::Disconnected(job)) => {
                self.counts.reject(job.request.socket, b"ERR BUSY\n");
            }
        }
    }

    fn listen(&mut self, listener: TcpListener, limit: usize, stop: &AtomicBool) -> io::Result<()> {
        let mut pending: Vec<Pending> = Vec::with_capacity(limit);
        let tick = Timespec::try_from(Duration::from_millis(100)).unwrap();
        while !stop.load(Relaxed) {
            let mut fds = Vec::with_capacity(pending.len() + 1);
            fds.push(PollFd::new(&listener, PollFlags::IN));
            fds.extend(
                pending
                    .iter()
                    .map(|p| PollFd::new(&p.socket, PollFlags::IN)),
            );
            match poll(&mut fds, Some(&tick)) {
                Err(Errno::INTR) => continue,
                Err(err) => return Err(err.into()),
                Ok(_) if stop.load(Relaxed) => break,
                Ok(_) => (),
            }
            let accepting = fds[0].revents().contains(PollFlags::IN);
            let ready: Vec<_> = fds[1..].iter().map(|fd| !fd.revents().is_empty()).collect();
            drop(fds);
            // Each swap brings down a socket already processed this round.
            for i in (0..pending.len()).rev() {
                if Instant::now() >= pending[i].deadline {
                    pending.swap_remove(i);
                } else if ready[i] {
                    match pending[i].advance() {
                        Ok(Some(end)) => self.submit(pending.swap_remove(i), end),
                        Ok(None) => (),
                        Err(err) => {
                            let closed = pending.swap_remove(i);
                            if err.kind() == ErrorKind::InvalidData {
                                self.counts.reject(closed.socket, b"ERR BAD\n");
                            }
                        }
                    }
                }
            }
            if accepting {
                self.accept_batch(&listener, &mut pending, limit, stop)?;
            }
        }
        Ok(())
    }

    fn accept_batch(
        &mut self,
        listener: &TcpListener,
        pending: &mut Vec<Pending>,
        limit: usize,
        stop: &AtomicBool,
    ) -> io::Result<()> {
        for _ in 0..64 {
            if stop.load(Relaxed) {
                break;
            }
            let socket = match listener.accept() {
                Ok((socket, _)) => socket,
                Err(e)
                    if matches!(
                        e.kind(),
                        ErrorKind::WouldBlock
                            | ErrorKind::Interrupted
                            | ErrorKind::ConnectionReset
                            | ErrorKind::ConnectionAborted
                    ) =>
                {
                    break;
                }
                Err(e) if accept_backoff(&e) => {
                    thread::sleep(Duration::from_millis(10));
                    break;
                }
                Err(e) => return Err(e),
            };
            self.counts.accepted += 1;
            if socket.set_nonblocking(true).is_err() {
                self.counts.rejected += 1;
                continue;
            }
            if pending.len() == limit {
                self.counts.reject(socket, b"ERR BUSY\n");
            } else {
                pending.push(Pending::new(socket));
            }
        }
        Ok(())
    }
}

pub(crate) fn serve(
    port: u16,
    manifest: &Manifest,
    service: &Service,
    stop: &AtomicBool,
) -> io::Result<()> {
    let limit = Limits::for_fds(getrlimit(Resource::Nofile).current.unwrap_or(u64::MAX))?;
    #[cfg(feature = "postgres")]
    let workers = match std::env::var_os("DB_SESSIONS") {
        Some(raw) => raw
            .to_str()
            .and_then(|s| crate::decimal(s, WORKERS))
            .filter(|n| *n >= 4)
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, "invalid DB_SESSIONS"))?,
        None => WORKERS,
    };
    #[cfg(not(feature = "postgres"))]
    let workers = WORKERS;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port))?;
    listener.set_nonblocking(true)?;
    let (send, receive) = sync_channel(limit.queue);
    let queue = Mutex::new(receive);
    thread::scope(|scope| {
        // Move the sender into the scope. Every exit, including spawn errors,
        // drops it before worker joins, allowing admitted requests to drain.
        let mut admission = Admission {
            manifest,
            queue: send,
            tenant_limit: workers / 4,
            active: (0..manifest.tenants)
                .map(|_| Arc::new(AtomicUsize::new(0)))
                .collect(),
            counts: Counts::default(),
        };
        for _ in 0..workers {
            thread::Builder::new().spawn_scoped(scope, || worker(&queue, service))?;
        }
        writeln!(io::stdout(), "READY {}", listener.local_addr()?.port())?;
        io::stdout().flush()?;
        let result = admission.listen(listener, limit.headers, stop);
        let Counts {
            accepted,
            admitted,
            rejected,
        } = admission.counts;
        eprintln!("accepted={accepted} admitted={admitted} rejected={rejected}");
        result
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accept_distinguishes_pressure_from_a_broken_listener() {
        for code in [Errno::MFILE, Errno::PROTO, Errno::NOMEM, Errno::HOSTUNREACH] {
            assert!(accept_backoff(&code.into()));
        }
        for code in [Errno::BADF, Errno::INVAL, Errno::NOTSOCK] {
            assert!(!accept_backoff(&code.into()));
        }
    }

    #[test]
    fn capacity_reserves_file_handles() {
        assert!(Limits::for_fds(255).is_err());
        for (soft, expected) in [
            (256, (32, 64)),
            (511, (32, 319)),
            (512, (128, 224)),
            (4095, (128, 2048)),
            (4096, (1024, 2048)),
            (u64::MAX, (1024, 2048)),
        ] {
            let limits = Limits::for_fds(soft).unwrap();
            assert_eq!((limits.queue, limits.headers), expected);
        }
    }

    #[test]
    fn releasing_a_job_returns_one_tenant_slot() {
        let active = Arc::new(AtomicUsize::new(0));
        let limit = WORKERS / 4;
        let mut permits: Vec<_> = (0..limit)
            .map(|_| Permit::reserve(&active, limit).unwrap())
            .collect();
        assert!(Permit::reserve(&active, limit).is_none());
        permits.pop();
        assert!(Permit::reserve(&active, limit).is_some());
        drop(permits);
        assert_eq!(active.load(Relaxed), 0);
    }
}
