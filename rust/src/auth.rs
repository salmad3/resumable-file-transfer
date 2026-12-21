//! Load a fixed tenant map once. Only the token digest lives in the index.

use crate::{hex_valid, name_valid, wire::parse_digest};
use rustix::fs::{Mode, OFlags, open};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs::File,
    io::{self, Read},
    os::unix::fs::MetadataExt,
    path::Path,
};

const MAX_KEYS: usize = 65_536;
const MAX_BYTES: u64 = (MAX_KEYS * 195) as u64;

pub(crate) struct Identity {
    pub(crate) tenant: usize,
    #[cfg(feature = "postgres")]
    pub(crate) principal: String,
    pub(crate) tenant_name: String,
}

pub(crate) struct Manifest {
    keys: HashMap<[u8; 32], Identity>,
    pub(crate) tenants: usize,
}

impl Manifest {
    pub(crate) fn load(path: &Path) -> io::Result<Self> {
        let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
        let file = File::from(open(path, flags, Mode::empty())?);
        let info = file.metadata()?;
        if !info.is_file()
            || info.uid() != rustix::process::geteuid().as_raw()
            || info.mode() & 0o077 != 0
            || !(1..=MAX_BYTES).contains(&info.len())
        {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let mut text = String::new();
        file.take(MAX_BYTES + 1).read_to_string(&mut text)?;
        Self::parse(&text).ok_or(io::ErrorKind::InvalidData.into())
    }

    fn parse(text: &str) -> Option<Self> {
        if text.len() as u64 > MAX_BYTES {
            return None;
        }
        let mut keys = HashMap::new();
        let mut names = HashMap::new();
        for line in text.strip_suffix('\n')?.split('\n') {
            let mut fields = line.split(' ');
            let digest = parse_digest(fields.next()?)?;
            let tenant_name = fields.next()?;
            let principal = fields.next()?;
            if keys.len() == MAX_KEYS
                || fields.next().is_some()
                || !name_valid(tenant_name)
                || !name_valid(principal)
            {
                return None;
            }
            let next = names.len();
            let identity = Identity {
                tenant: *names.entry(tenant_name).or_insert(next),
                #[cfg(feature = "postgres")]
                principal: principal.to_owned(),
                tenant_name: tenant_name.to_owned(),
            };
            if keys.insert(digest, identity).is_some() {
                return None;
            }
        }
        Some(Self {
            keys,
            tenants: names.len(),
        })
    }

    pub(crate) fn lookup(&self, token: &str) -> Option<&Identity> {
        if !hex_valid(token, 64) {
            return None;
        }
        let hash: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        self.keys.get(&hash)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fmt::Write;

    #[test]
    fn nonadjacent_principals_share_limited_tenant_capacity() {
        let mut manifest = String::new();
        for (token, tenant, owner) in [
            ("a", "first", "alice"),
            ("b", "second", "alice"),
            ("c", "first", "bob"),
        ] {
            let hash = Sha256::digest(token.repeat(64).as_bytes());
            for byte in hash {
                write!(manifest, "{byte:02x}").unwrap();
            }
            writeln!(manifest, " {tenant} {owner}").unwrap();
        }
        let map = Manifest::parse(&manifest).unwrap();
        assert_eq!(map.tenants, 2);
        let first = map.lookup(&"a".repeat(64)).unwrap().tenant;
        assert_eq!(map.lookup(&"c".repeat(64)).unwrap().tenant, first);
        assert_ne!(map.lookup(&"b".repeat(64)).unwrap().tenant, first);
        assert!(map.lookup(&"d".repeat(64)).is_none());
        assert!(Manifest::parse(&manifest.repeat(2)).is_none());
    }
}
