//! Single-writer storage. Each tenant serializes filesystem changes, while
//! reads from and writes to sockets happen outside the critical section.

use crate::{Request, decimal, hex_valid};
use rustix::{
    fs::{
        AtFlags, CWD, Dir, FileType, FlockOperation, Mode, OFlags, Stat, flock, fsync, linkat,
        mkdirat, openat, statat, unlinkat,
    },
    io::Errno,
    process::geteuid,
};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, ErrorKind},
    os::{
        fd::AsFd,
        unix::fs::{FileExt, MetadataExt},
    },
    path::Path,
    sync::Mutex,
    time::Instant,
};

pub(crate) const CHUNK: usize = 1 << 20;
pub(crate) const MAX_BYTES: usize = 64 << 20;

pub(crate) enum Service {
    Local(Local),
    #[cfg(feature = "postgres")]
    Replicated(Box<crate::postgres::Database>),
}

pub(crate) struct Local {
    root: File,
    // None means inventory is required before the next operation.
    counts: Vec<Mutex<Option<usize>>>,
    limit: usize,
}

enum Operation {
    Stat,
    Abort,
    Put {
        total: usize,
        offset: usize,
        chunk: Vec<u8>,
    },
    Get {
        offset: usize,
        limit: usize,
    },
}

struct Transfer<'a> {
    hash: &'a str,
    stage: String,
    blob: String,
    op: Operation,
}

enum Reply {
    Part(usize),
    Done(usize),
    Data(usize, Vec<u8>),
    Removed,
    Error(&'static str),
}

impl Reply {
    fn send(self, r: &mut Request) -> io::Result<()> {
        match self {
            Self::Part(n) => r.reply(&format!("OK PART {n}")),
            Self::Done(n) => r.reply(&format!("OK DONE {n}")),
            Self::Data(total, data) => {
                r.reply(&format!("OK DATA {total} {}", data.len()))?;
                r.write_all(&data)
            }
            Self::Removed => r.reply("OK"),
            Self::Error(code) => r.reply(&format!("ERR {code}")),
        }
    }
}

// Match Go's macOS flush policy for files and directory entries.
#[cfg(any(target_os = "macos", test))]
fn sync_with_fallback(
    mut full: impl FnMut() -> rustix::io::Result<()>,
    mut plain: impl FnMut() -> rustix::io::Result<()>,
) -> rustix::io::Result<()> {
    rustix::io::retry_on_intr(|| match full() {
        Err(Errno::NOTSUP) => plain(),
        result => result,
    })
}

fn sync_storage(file: &File) -> rustix::io::Result<()> {
    #[cfg(target_os = "macos")]
    {
        sync_with_fallback(|| rustix::fs::fcntl_fullfsync(file), || fsync(file))
    }
    #[cfg(not(target_os = "macos"))]
    {
        rustix::io::retry_on_intr(|| fsync(file))
    }
}

fn directory(parent: impl AsFd, path: &Path) -> io::Result<File> {
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let fd = File::from(openat(parent, path, flags, Mode::empty())?);
    let info = fd.metadata()?;
    if info.uid() != geteuid().as_raw() || info.mode() & 0o7777 != 0o700 {
        return Err(ErrorKind::PermissionDenied.into());
    }
    Ok(fd)
}

fn inspect(dir: &File, name: &str) -> io::Result<Option<Stat>> {
    let info = match statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(stat) => stat,
        Err(Errno::NOENT) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    if FileType::from_raw_mode(info.st_mode) != FileType::RegularFile
        || info.st_uid != geteuid().as_raw()
        || info.st_mode & 0o7777 != 0o600
        || !(0..=MAX_BYTES as i64).contains(&info.st_size)
    {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(Some(info))
}

fn object_len(dir: &File, name: &str) -> io::Result<Option<usize>> {
    match inspect(dir, name)? {
        Some(info) if info.st_nlink == 1 => Ok(Some(info.st_size as usize)),
        Some(_) => Err(ErrorKind::InvalidData.into()),
        None => Ok(None),
    }
}

fn inventory(dir: &File) -> io::Result<usize> {
    let mut count = 0;
    let mut stale = Vec::new();
    for entry in Dir::read_from(dir)? {
        let entry = entry?;
        let name = entry
            .file_name()
            .to_str()
            .map_err(|_| ErrorKind::InvalidData)?;
        if matches!(name, "." | "..") {
            continue;
        }
        let (hash, suffix) = name.split_once('.').ok_or(ErrorKind::InvalidData)?;
        let peer = match suffix {
            "part" => format!("{hash}.blob"),
            "blob" => format!("{hash}.part"),
            _ => return Err(ErrorKind::InvalidData.into()),
        };
        if !hex_valid(hash, 64) {
            return Err(ErrorKind::InvalidData.into());
        }
        let info = inspect(dir, name)?.ok_or(ErrorKind::InvalidData)?;
        if let Some(other) = inspect(dir, &peer)? {
            // Only the two names of the exact same published inode are legal.
            if info.st_nlink != 2 || info.st_dev != other.st_dev || info.st_ino != other.st_ino {
                return Err(ErrorKind::InvalidData.into());
            }
            if suffix == "part" {
                stale.push(name.to_owned());
                continue;
            }
        } else if info.st_nlink != 1 {
            return Err(ErrorKind::InvalidData.into());
        }
        count += 1;
    }
    sync_storage(dir)?;
    if !stale.is_empty() {
        for name in stale {
            unlinkat(dir, name, AtFlags::empty())?
        }
        sync_storage(dir)?;
    }
    Ok(count)
}

fn hash_matches(file: &File, expected: &str, total: usize) -> io::Result<bool> {
    let mut h = Sha256::new();
    let mut buf = [0; 32768];
    let mut pos = 0;
    while pos < total {
        let size = buf.len().min(total - pos);
        file.read_exact_at(&mut buf[..size], pos as u64)?;
        h.update(&buf[..size]);
        pos += size;
    }
    Ok(crate::wire::parse_digest(expected) == Some(h.finalize().into()))
}

impl<'a> Transfer<'a> {
    fn parse(args: &[&'a str]) -> Option<Self> {
        let hash = *args.get(1)?;
        if !hex_valid(hash, 64) {
            return None;
        }
        let op = match args {
            ["STAT", _] => Operation::Stat,
            ["ABORT", _] => Operation::Abort,
            ["GET", _, offset, limit] => Operation::Get {
                offset: decimal(offset, MAX_BYTES)?,
                limit: decimal(limit, CHUNK).filter(|n| *n > 0)?,
            },
            ["PUT", _, total, offset, size] => {
                let total = decimal(total, MAX_BYTES)?;
                let offset = decimal(offset, total)?;
                let len = decimal(size, CHUNK.min(total - offset))?;
                if len == 0 && total != 0 {
                    return None;
                }
                Operation::Put {
                    total,
                    offset,
                    chunk: vec![0; len],
                }
            }
            _ => return None,
        };
        Some(Self {
            hash,
            stage: format!("{hash}.part"),
            blob: format!("{hash}.blob"),
            op,
        })
    }

    fn fetch(&self, dir: &File, total: usize, offset: usize, limit: usize) -> io::Result<Reply> {
        if offset > total {
            return Ok(Reply::Error("OFFSET"));
        }
        let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
        let file = File::from(openat(dir, self.blob.as_str(), flags, Mode::empty())?);
        let mut data = vec![0; limit.min(total - offset)];
        file.read_exact_at(&mut data, offset as u64)?;
        Ok(Reply::Data(total, data))
    }

    fn discard(&self, dir: &File, count: &mut usize) -> io::Result<()> {
        unlinkat(dir, self.stage.as_str(), AtFlags::empty())?;
        sync_storage(dir)?;
        *count -= 1;
        Ok(())
    }

    fn append(
        &self,
        dir: &File,
        count: &mut usize,
        create: bool,
        total: usize,
        offset: usize,
        chunk: &[u8],
    ) -> io::Result<Reply> {
        let mut flags = OFlags::RDWR | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
        if create {
            flags |= OFlags::CREATE | OFlags::EXCL
        }
        let stage = self.stage.as_str();
        let file = File::from(openat(dir, stage, flags, Mode::from_raw_mode(0o600))?);
        if create {
            *count += 1
        }
        let append = file
            .write_all_at(chunk, offset as u64)
            .and_then(|_| sync_storage(&file).map_err(Into::into));
        if let Err(e) = append {
            // If rollback fails, STAT discovers the length left on disk.
            if create {
                self.discard(dir, count)?;
            } else if file.set_len(offset as u64).is_ok() {
                let _ = sync_storage(&file);
            }
            return Err(e);
        }
        let next = offset + chunk.len();
        if next < total {
            if create {
                sync_storage(dir)?
            }
            return Ok(Reply::Part(next));
        }
        if !hash_matches(&file, self.hash, total)? {
            self.discard(dir, count)?;
            return Ok(Reply::Error("DIGEST"));
        }
        linkat(dir, stage, dir, self.blob.as_str(), AtFlags::empty())?;
        sync_storage(dir)?;
        unlinkat(dir, stage, AtFlags::empty())?;
        sync_storage(dir)?;
        Ok(Reply::Done(total))
    }

    fn apply(&self, dir: &File, count: &mut usize, capacity: usize) -> io::Result<Reply> {
        if let Some(total) = object_len(dir, &self.blob)? {
            return match self.op {
                Operation::Get { offset, limit } => self.fetch(dir, total, offset, limit),
                Operation::Stat => Ok(Reply::Done(total)),
                _ => Ok(Reply::Error("EXISTS")),
            };
        }
        if matches!(self.op, Operation::Get { .. }) {
            return Ok(Reply::Error("MISSING"));
        }
        let current = object_len(dir, &self.stage)?;
        match (&self.op, current) {
            (
                Operation::Put {
                    total,
                    offset,
                    chunk,
                },
                _,
            ) => {
                if current.unwrap_or(0) != *offset {
                    return Ok(Reply::Error("OFFSET"));
                }
                if current.is_none() && *count >= capacity {
                    return Ok(Reply::Error("FULL"));
                }
                self.append(dir, count, current.is_none(), *total, *offset, chunk)
            }
            (Operation::Abort, Some(_)) => {
                self.discard(dir, count)?;
                Ok(Reply::Removed)
            }
            (Operation::Stat, Some(n)) => Ok(Reply::Part(n)),
            _ => Ok(Reply::Error("MISSING")),
        }
    }
}

impl Local {
    pub(crate) fn new(root: &Path, tenants: usize, limit: usize) -> io::Result<Self> {
        let root = directory(CWD, root)?;
        flock(&root, FlockOperation::NonBlockingLockExclusive)?;
        let counts = (0..tenants).map(|_| Mutex::new(None)).collect();
        Ok(Self {
            root,
            counts,
            limit,
        })
    }

    fn open_tenant(&self, name: &str, count: &mut Option<usize>) -> io::Result<File> {
        if count.is_none() {
            match mkdirat(&self.root, name, Mode::from_raw_mode(0o700)) {
                Ok(()) | Err(Errno::EXIST) => (),
                Err(e) => return Err(e.into()),
            }
            sync_storage(&self.root)?;
        }
        let dir = directory(&self.root, Path::new(name))?;
        if count.is_none() {
            *count = Some(inventory(&dir)?)
        }
        Ok(dir)
    }

    fn operate(
        &self,
        tenant: usize,
        name: &str,
        t: &Transfer<'_>,
        mut expired: impl FnMut() -> bool,
    ) -> io::Result<Reply> {
        let account = &self.counts[tenant];
        let mut count = account.lock().unwrap_or_else(|poison| {
            let mut guard = poison.into_inner();
            *guard = None;
            account.clear_poison();
            guard
        });
        if expired() {
            return Err(ErrorKind::TimedOut.into());
        }
        // Take the counter, restoring it only after unambiguous completion.
        // I/O errors therefore force a fresh inventory on the next request.
        let mut used = count.take();
        let dir = self.open_tenant(name, &mut used)?;
        if expired() {
            *count = used;
            return Err(ErrorKind::TimedOut.into());
        }
        let reply = t.apply(
            &dir,
            used.as_mut().ok_or(ErrorKind::InvalidData)?,
            self.limit,
        )?;
        *count = used;
        Ok(reply)
    }
}

impl Service {
    pub(crate) fn new(root: &Path, tenants: usize, limit: usize) -> io::Result<Self> {
        // The binary and the explicit store selection must agree. A missing
        // database must never send a clustered worker back to local storage.
        let cluster = root.as_os_str() == "@postgres";
        if cluster != cfg!(feature = "postgres") {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        #[cfg(feature = "postgres")]
        if cluster {
            let db = crate::postgres::Database::new(limit)?;
            return Ok(Self::Replicated(Box::new(db)));
        }
        Local::new(root, tenants, limit).map(Self::Local)
    }

    pub(crate) fn handle(&self, r: &mut Request, args: &[&str]) -> io::Result<()> {
        let Some(mut t) = Transfer::parse(args) else {
            return r.reply("ERR BAD");
        };
        if let Operation::Put { chunk, .. } = &mut t.op
            && r.read_exact(chunk).is_err()
        {
            return r.reply("ERR BAD");
        }
        match self {
            Service::Local(store) => store
                .operate(r.tenant, &r.tenant_name, &t, || {
                    Instant::now() >= r.deadline
                })
                .unwrap_or(Reply::Error("IO"))
                .send(r),
            #[cfg(feature = "postgres")]
            Service::Replicated(db) => {
                let body = match &t.op {
                    Operation::Put { chunk, .. } => chunk.as_slice(),
                    _ => &[],
                };
                db.apply(r, args, body)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs,
        os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    };

    #[test]
    fn refuses_a_store_that_does_not_match_the_build() {
        let other = if cfg!(feature = "postgres") {
            "."
        } else {
            "@postgres"
        };
        assert!(matches!(
            Service::new(Path::new(other), 1, 1),
            Err(e) if e.kind() == io::ErrorKind::InvalidInput
        ));
    }

    #[test]
    fn fall_back_only_for_unsupported_flushes() {
        let unsupported = || Err(Errno::NOTSUP);
        assert_eq!(sync_with_fallback(unsupported, || Ok(())), Ok(()));
        assert_eq!(
            sync_with_fallback(unsupported, || Err(Errno::IO)),
            Err(Errno::IO)
        );
        let mut attempts = [Err(Errno::INTR), Err(Errno::IO)].into_iter();
        assert_eq!(
            sync_with_fallback(
                || attempts.next().unwrap(),
                || panic!("unexpected fallback")
            ),
            Err(Errno::IO)
        );
    }

    #[test]
    fn reject_out_of_bounds_before_allocating_a_chunk() {
        let hash = "a".repeat(64);
        assert!(Transfer::parse(&["PUT", &hash, "0", "0", "0"]).is_some());
        assert!(Transfer::parse(&["PUT", &hash, "0", "1", "0"]).is_none());
        assert!(Transfer::parse(&["PUT", &hash, "67108864", "67108864", "1"]).is_none());
        assert!(Transfer::parse(&["PUT", &hash, "67108864", "0", "1048577"]).is_none());
        assert!(Transfer::parse(&["GET", &hash, "0", "0"]).is_none());
    }

    #[test]
    fn expiry_after_inventory_preserves_the_recovered_count() -> io::Result<()> {
        let root = std::env::temp_dir().join(format!("transfer-recovery-{}", std::process::id()));
        let tenant = root.join("alpha");
        let mut builder = fs::DirBuilder::new();
        builder.mode(0o700).create(&root)?;
        builder.create(&tenant)?;
        let hash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        let stage = tenant.join(format!("{hash}.part"));
        let blob = tenant.join(format!("{hash}.blob"));
        fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&blob)?;
        fs::hard_link(&blob, &stage)?;

        let service = Local::new(&root, 1, 1)?;
        let t = Transfer::parse(&["STAT", hash]).unwrap();
        let mut times = [false, true].into_iter();
        let result = service.operate(0, "alpha", &t, || times.next().unwrap());
        assert!(matches!(result,Err(e) if e.kind()==ErrorKind::TimedOut));
        assert_eq!(*service.counts[0].lock().unwrap(), Some(1));
        assert!(!stage.try_exists()?);
        assert!(matches!(
            service.operate(0, "alpha", &t, || false)?,
            Reply::Done(0)
        ));
        drop(service);
        fs::remove_dir_all(root)
    }
}
