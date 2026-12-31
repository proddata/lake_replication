//! Disposable, quota-controlled files. Retained WAL, never these files, owns replay.
use crate::direct_spill_reservation::{SpillGeneration, SpillReservation};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs::{self, DirBuilder, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    os::{
        fd::AsRawFd,
        unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    },
    path::{Path, PathBuf},
};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const HEADER: usize = 52;
#[derive(Clone, Copy)]
struct Mark {
    offset: u64,
    rows: u64,
    records: u64,
}
pub struct Transaction<'coordinator> {
    pub xid: u32,
    storage: TransactionStorage<'coordinator>,
    pub rows: u64,
    pub records: u64,
    pub bytes: u64,
    sub: HashMap<u32, Mark>,
}
enum TransactionStorage<'coordinator> {
    Disposable { file: File, path: PathBuf },
    // pgoutput can stream an empty segment to a filtered publication.
    // Track its XID and subtransaction marks without claiming an extent.
    Reserved(Option<SpillReservation<'coordinator>>),
}

enum Storage<'coordinator> {
    Disposable {
        directory: PathBuf,
        _lock: File,
    },
    Reserved {
        generation: SpillGeneration<'coordinator>,
        transaction_limit: u64,
        step_bytes: u64,
    },
}

pub struct Spill<'coordinator> {
    storage: Storage<'coordinator>,
    pub transactions: HashMap<u32, Transaction<'coordinator>>,
    pub used: u64,
    pub limit: u64,
    pub peak: u64,
    max_active: usize,
    record_limit: usize,
}
fn private_dir(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(m) => {
            if !m.is_dir() || m.uid() != unsafe { libc::geteuid() } || m.mode() & 0o077 != 0 {
                return Err("spill directory must be an owned private directory".into());
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            DirBuilder::new().mode(0o700).create(path)?;
        }
        Err(e) => return Err(e.into()),
    }
    Ok(())
}
impl<'coordinator> Spill<'coordinator> {
    pub fn open(
        base: &Path,
        identity: &str,
        limit: u64,
        max_active: usize,
        record_limit: usize,
    ) -> Result<Self> {
        private_dir(base)?;
        let token = Sha256::digest(identity.as_bytes())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        let directory = base.join(token);
        private_dir(&directory)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(directory.join(".owner"))?;
        let meta = lock.metadata()?;
        if !meta.is_file() || meta.uid() != unsafe { libc::geteuid() } || meta.mode() & 0o077 != 0 {
            return Err("unsafe spill owner file".into());
        }
        if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err("spill namespace is owned by another process".into());
        }
        let mut removed = 0;
        for entry in fs::read_dir(&directory)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_str().ok_or("invalid spill filename")?;
            if name == ".owner" {
                continue;
            }
            let digits = name
                .strip_prefix("tx-")
                .and_then(|s| s.strip_suffix(".bin"));
            let meta = fs::symlink_metadata(entry.path())?;
            if !digits.is_some_and(|s| s.len() == 10 && s.bytes().all(|b| b.is_ascii_digit()))
                || !meta.is_file()
                || meta.uid() != unsafe { libc::geteuid() }
                || meta.mode() & 0o077 != 0
            {
                return Err("unrecognized or unsafe spill artifact; refusing cleanup".into());
            }
            fs::remove_file(entry.path())?;
            removed += 1;
        }
        eprintln!(
            "direct_spill_open directory={} stale_files_removed={removed}",
            directory.display()
        );
        Ok(Self::new(
            Storage::Disposable {
                directory,
                _lock: lock,
            },
            limit,
            max_active,
            record_limit,
        ))
    }

    /// Use fixed transaction extents with exclusive generation ownership.
    pub fn with_reservations(
        generation: SpillGeneration<'coordinator>,
        capacity: u64,
        limit: u64,
        max_active: usize,
        record_limit: usize,
    ) -> Result<Self> {
        Self::with_incremental_reservations(
            generation,
            capacity,
            capacity,
            limit,
            max_active,
            record_limit,
        )
    }

    /// Reserve a first step on demand and admit growth before appending records.
    pub fn with_incremental_reservations(
        generation: SpillGeneration<'coordinator>,
        transaction_limit: u64,
        step_bytes: u64,
        limit: u64,
        max_active: usize,
        record_limit: usize,
    ) -> Result<Self> {
        if step_bytes == 0
            || step_bytes > transaction_limit
            || transaction_limit > limit
            || max_active == 0
            || record_limit == 0
        {
            return Err("invalid reserved transaction storage limits".into());
        }
        Ok(Self::new(
            Storage::Reserved {
                generation,
                transaction_limit,
                step_bytes,
            },
            limit,
            max_active,
            record_limit,
        ))
    }

    fn new(
        storage: Storage<'coordinator>,
        limit: u64,
        max_active: usize,
        record_limit: usize,
    ) -> Self {
        Self {
            storage,
            transactions: HashMap::new(),
            used: 0,
            limit,
            peak: 0,
            max_active,
            record_limit,
        }
    }
    pub fn start(&mut self, xid: u32) -> Result<()> {
        if xid == 0
            || self.transactions.contains_key(&xid)
            || self.transactions.len() >= self.max_active
        {
            return Err("invalid or excessive active transaction count".into());
        }
        let storage = match &self.storage {
            Storage::Disposable { directory, .. } => {
                let path = directory.join(format!("tx-{xid:010}.bin"));
                let file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .custom_flags(libc::O_NOFOLLOW)
                    .open(&path)?;
                TransactionStorage::Disposable { file, path }
            }
            Storage::Reserved { .. } => TransactionStorage::Reserved(None),
        };
        self.transactions.insert(
            xid,
            Transaction {
                xid,
                storage,
                rows: 0,
                records: 0,
                bytes: 0,
                sub: HashMap::new(),
            },
        );
        Ok(())
    }
    pub fn observe_sub(&mut self, top: u32, sub: u32) -> Result<()> {
        let tx = self
            .transactions
            .get_mut(&top)
            .ok_or("unknown transaction")?;
        if sub != top && !tx.sub.contains_key(&sub) {
            if tx.sub.len() >= 4096 {
                return Err("too many subtransactions".into());
            }
            tx.sub.insert(
                sub,
                Mark {
                    offset: tx.bytes,
                    rows: tx.rows,
                    records: tx.records,
                },
            );
        }
        Ok(())
    }
    pub fn append(&mut self, top: u32, payload: &str, rows: u32) -> Result<()> {
        if payload.len() > self.record_limit {
            return Err("single change exceeds spill record limit".into());
        }
        let extra = (HEADER + payload.len()) as u64;
        if self.used.checked_add(extra).is_none_or(|n| n > self.limit) {
            return Err("disposable spill byte budget exceeded; WAL not acknowledged".into());
        }
        let tx = self
            .transactions
            .get_mut(&top)
            .ok_or("unknown spill transaction")?;
        let mut header = Vec::with_capacity(HEADER);
        header.extend((payload.len() as u32).to_be_bytes());
        header.extend(rows.to_be_bytes());
        header.extend(tx.records.to_be_bytes());
        header.extend(top.to_be_bytes());
        let mut hash = Sha256::new();
        hash.update(&header);
        hash.update(payload.as_bytes());
        header.extend(hash.finalize());
        match &mut tx.storage {
            TransactionStorage::Disposable { file, .. } => {
                file.write_all(&header)?;
                file.write_all(payload.as_bytes())?;
            }
            TransactionStorage::Reserved(slot) => {
                let Storage::Reserved {
                    generation,
                    transaction_limit,
                    step_bytes,
                } = &self.storage
                else {
                    return Err("inconsistent spill transaction backend".into());
                };
                let reservation = match slot {
                    Some(reservation) => reservation,
                    None => slot.insert(generation.reserve(top, *step_bytes)?),
                };
                // Admit and synchronize a complete record in a single append.
                header.extend(payload.as_bytes());
                reservation.append_incremental(&header, *step_bytes, *transaction_limit)?;
            }
        }
        tx.bytes += extra;
        tx.rows += u64::from(rows);
        tx.records += 1;
        self.used += extra;
        self.peak = self.peak.max(self.used);
        Ok(())
    }
    pub fn abort_sub(&mut self, top: u32, sub: u32) -> Result<()> {
        let tx = self
            .transactions
            .get_mut(&top)
            .ok_or("unknown abort transaction")?;
        if let Some(mark) = tx.sub.get(&sub).copied() {
            match &mut tx.storage {
                TransactionStorage::Disposable { file, .. } => {
                    file.set_len(mark.offset)?;
                    file.seek(SeekFrom::Start(mark.offset))?;
                }
                TransactionStorage::Reserved(Some(reservation)) => {
                    reservation.truncate(mark.offset)?
                }
                TransactionStorage::Reserved(None) => debug_assert_eq!(mark.offset, 0),
            }
            self.used -= tx.bytes - mark.offset;
            tx.bytes = mark.offset;
            tx.rows = mark.rows;
            tx.records = mark.records;
            tx.sub.retain(|_, m| m.offset < mark.offset);
        }
        Ok(())
    }
    pub fn remove(&mut self, xid: u32) -> Result<()> {
        let tx = self
            .transactions
            .remove(&xid)
            .ok_or("unknown spill transaction")?;
        self.used -= tx.bytes;
        match tx.storage {
            TransactionStorage::Disposable { path, .. } => fs::remove_file(path)?,
            TransactionStorage::Reserved(Some(reservation)) => reservation.discard()?,
            TransactionStorage::Reserved(None) => debug_assert_eq!(tx.bytes, 0),
        }
        Ok(())
    }
    pub fn replay(&mut self, xid: u32) -> Result<Replay<'_>> {
        let tx = self
            .transactions
            .get_mut(&xid)
            .ok_or("unknown commit transaction")?;
        let file: Box<dyn Read + '_> = match &mut tx.storage {
            TransactionStorage::Disposable { file, .. } => {
                if file.metadata()?.len() != tx.bytes {
                    return Err("spill file length changed".into());
                }
                file.seek(SeekFrom::Start(0))?;
                Box::new(file)
            }
            TransactionStorage::Reserved(Some(reservation)) => {
                Box::new(reservation.reader(tx.bytes)?)
            }
            TransactionStorage::Reserved(None) => Box::new(std::io::empty()),
        };
        Ok(Replay {
            file,
            xid: tx.xid,
            expected_records: tx.records,
            expected_rows: tx.rows,
            expected_bytes: tx.bytes,
            index: 0,
            rows: 0,
            bytes: 0,
            limit: self.record_limit,
        })
    }
}
impl Drop for Spill<'_> {
    fn drop(&mut self) {
        for tx in self.transactions.values() {
            if let TransactionStorage::Disposable { path, .. } = &tx.storage {
                let _ = fs::remove_file(path);
            }
        }
    }
}
pub struct Replay<'a> {
    file: Box<dyn Read + 'a>,
    xid: u32,
    expected_records: u64,
    expected_rows: u64,
    expected_bytes: u64,
    index: u64,
    rows: u64,
    bytes: u64,
    limit: usize,
}
impl Replay<'_> {
    pub fn next(&mut self) -> Result<Option<(String, u32)>> {
        if self.index == self.expected_records {
            if self.rows != self.expected_rows || self.bytes != self.expected_bytes {
                return Err("spill record totals changed".into());
            }
            return Ok(None);
        }
        let mut h = [0u8; HEADER];
        self.file.read_exact(&mut h)?;
        let length = u32::from_be_bytes(h[0..4].try_into()?) as usize;
        let rows = u32::from_be_bytes(h[4..8].try_into()?);
        if length > self.limit
            || u64::from_be_bytes(h[8..16].try_into()?) != self.index
            || u32::from_be_bytes(h[16..20].try_into()?) != self.xid
        {
            return Err("invalid spill record header".into());
        }
        let mut body = vec![0; length];
        self.file.read_exact(&mut body)?;
        let mut digest = Sha256::new();
        digest.update(&h[..20]);
        digest.update(&body);
        if digest.finalize().as_slice() != &h[20..52] {
            return Err("spill checksum mismatch".into());
        }
        self.index += 1;
        self.rows += u64::from(rows);
        self.bytes += (HEADER + length) as u64;
        Ok(Some((String::from_utf8(body)?, rows)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::direct_spill_reservation::{
        SpillClaimState, SpillCoordinator, SpillFilesystem, SpillLimits, SpillOwner,
    };
    use std::sync::atomic::{AtomicU64, Ordering};
    static SERIAL: AtomicU64 = AtomicU64::new(0);
    fn base() -> PathBuf {
        let p = std::env::temp_dir().join(format!(
            "direct-spill-test-{}-{}",
            std::process::id(),
            SERIAL.fetch_add(1, Ordering::Relaxed)
        ));
        private_dir(&p).unwrap();
        p
    }
    #[test]
    fn quota_and_subabort_preserve_prefix() {
        let base = base();
        {
            let mut s = Spill::open(&base, "test", 200, 2, 100).unwrap();
            s.start(10).unwrap();
            s.append(10, "[1]", 1).unwrap();
            s.observe_sub(10, 11).unwrap();
            s.append(10, "[2]", 1).unwrap();
            s.observe_sub(10, 12).unwrap();
            s.append(10, "[3]", 1).unwrap();
            assert!(s.append(10, "[4]", 1).is_err());
            s.abort_sub(10, 11).unwrap();
            assert_eq!(s.used, 55);
            s.append(10, "[5]", 1).unwrap();
            let mut replay = s.replay(10).unwrap();
            assert_eq!(replay.next().unwrap(), Some(("[1]".into(), 1)));
            assert_eq!(replay.next().unwrap(), Some(("[5]".into(), 1)));
            assert_eq!(replay.next().unwrap(), None);
            drop(replay);
            s.remove(10).unwrap();
            assert_eq!(s.used, 0);
        }
        fs::remove_dir_all(base).unwrap();
    }
    #[test]
    fn corruption_is_rejected() {
        let base = base();
        {
            let mut s = Spill::open(&base, "test", 1000, 2, 100).unwrap();
            s.start(10).unwrap();
            s.append(10, "[1]", 1).unwrap();
            let TransactionStorage::Disposable { file, .. } =
                &mut s.transactions.get_mut(&10).unwrap().storage
            else {
                panic!("expected disposable storage");
            };
            file.seek(SeekFrom::Start(53)).unwrap();
            file.write_all(b"2").unwrap();
            assert!(s.replay(10).unwrap().next().is_err());
        }
        fs::remove_dir_all(base).unwrap();
    }
    #[test]
    fn ownership_stale_cleanup_and_symlinks() {
        let base = base();
        {
            let mut s = Spill::open(&base, "test", 1000, 1, 100).unwrap();
            assert!(Spill::open(&base, "test", 1000, 1, 100).is_err());
            s.start(10).unwrap();
            assert!(s.start(11).is_err());
            let Storage::Disposable { directory, .. } = &s.storage else {
                panic!("expected disposable storage");
            };
            let directory = directory.clone();
            drop(s);
            fs::write(directory.join("tx-0000000011.bin"), b"stale").unwrap();
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(
                directory.join("tx-0000000011.bin"),
                fs::Permissions::from_mode(0o600),
            )
            .unwrap();
            let s = Spill::open(&base, "test", 1000, 1, 100).unwrap();
            assert!(!directory.join("tx-0000000011.bin").exists());
            drop(s);
            std::os::unix::fs::symlink("/tmp", directory.join("tx-0000000012.bin")).unwrap();
            assert!(Spill::open(&base, "test", 1000, 1, 100).is_err());
        }
        fs::remove_dir_all(base).unwrap();
    }

    const OWNER: SpillOwner = SpillOwner {
        system: 1,
        database: 2,
        subscription: 3,
        stream: 4,
        generation: 5,
    };

    fn coordinator(path: &Path) -> SpillCoordinator {
        SpillCoordinator::open(
            path,
            SpillFilesystem::inspect(path).unwrap(),
            SpillLimits {
                subscription_bytes: 8 * 1024 * 1024,
                filesystem_bytes: 16 * 1024 * 1024,
                min_free_bytes: 0,
                min_free_inodes: 0,
                max_reservations: 2,
            },
        )
        .unwrap()
    }

    #[test]
    fn reserved_transactions_replay_the_retained_prefix_and_release_after_removal() {
        let base = base();
        let coordinator = coordinator(&base);
        let step = 64 * 1024;
        let mut store = Spill::with_incremental_reservations(
            coordinator.enroll(OWNER, |_| Ok(())).unwrap(),
            3 * step,
            step,
            4 * step,
            2,
            2 * step as usize,
        )
        .unwrap();
        store.start(10).unwrap();
        store.start(20).unwrap();
        assert!(store.start(30).is_err());
        store.observe_sub(20, 21).unwrap();
        store.abort_sub(20, 21).unwrap();
        assert_eq!(store.replay(20).unwrap().next().unwrap(), None);
        assert!(coordinator.observe().unwrap().claims.is_empty());
        store.append(10, "[1]", 1).unwrap();
        let first = coordinator.observe().unwrap();
        assert_eq!(
            first.live.charged_bytes,
            coordinator.extent_charge(step).unwrap()
        );
        store.observe_sub(10, 11).unwrap();
        let rolled_back = " ".repeat(step as usize) + "[2]";
        store.append(10, &rolled_back, 3).unwrap();
        let grown = coordinator.observe().unwrap();
        assert_eq!(grown.live.reservations, 1);
        assert_eq!(
            grown.live.charged_bytes,
            coordinator.extent_charge(2 * step).unwrap()
        );
        let charged = grown.live.charged_bytes;
        store.abort_sub(10, 11).unwrap();
        assert_eq!(coordinator.observe().unwrap().live.charged_bytes, charged);
        store.append(20, "[3]", 1).unwrap();
        store.append(10, "[4]", 2).unwrap();
        {
            let mut replay = store.replay(10).unwrap();
            assert_eq!(replay.next().unwrap(), Some(("[1]".into(), 1)));
            assert_eq!(replay.next().unwrap(), Some(("[4]".into(), 2)));
            assert_eq!(replay.next().unwrap(), None);
        }
        store.remove(10).unwrap();
        assert_eq!(coordinator.observe().unwrap().live.reservations, 1);
        assert_eq!(store.used, 55);
        store.remove(20).unwrap();
        assert_eq!(store.used, 0);
        assert_eq!(coordinator.observe().unwrap().total.reservations, 0);
        fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn failed_reserved_append_parks_the_claim_until_obsolete_reclamation() {
        let base = base();
        let coordinator = coordinator(&base);
        let mut store = Spill::with_reservations(
            coordinator.enroll(OWNER, |_| Ok(())).unwrap(),
            100,
            400,
            2,
            100,
        )
        .unwrap();
        store.start(10).unwrap();
        store.append(10, "[1]", 1).unwrap();
        assert!(store.append(10, "[2]", 1).is_err());
        assert_eq!(store.used, 55);
        assert!(store.replay(10).is_err());
        assert!(coordinator.reconcile(OWNER, |_| Ok(())).is_err());
        let charged = coordinator.observe().unwrap().live.charged_bytes;
        drop(store);
        let observation = coordinator.observe().unwrap();
        assert_eq!(observation.claims[0].state, SpillClaimState::Abandoned);
        assert_eq!(observation.abandoned.charged_bytes, charged);
        coordinator.reconcile(OWNER, |_| Ok(())).unwrap();
        assert_eq!(coordinator.observe().unwrap().total.reservations, 0);
        fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn reserved_replay_checks_corruption_and_changed_length() {
        let base = base();
        let coordinator = coordinator(&base);
        let mut store = Spill::with_reservations(
            coordinator.enroll(OWNER, |_| Ok(())).unwrap(),
            100,
            400,
            2,
            100,
        )
        .unwrap();
        store.start(10).unwrap();
        store.append(10, "[1]", 1).unwrap();
        let claim = fs::read_dir(&base)
            .unwrap()
            .map(|entry| entry.unwrap())
            .find(|entry| entry.file_name().to_string_lossy().starts_with("spill-"))
            .unwrap();
        let data = fs::read_dir(claim.path()).unwrap().next().unwrap().unwrap();
        let mut file = OpenOptions::new().write(true).open(data.path()).unwrap();
        file.seek(SeekFrom::Start(53)).unwrap();
        file.write_all(b"2").unwrap();
        assert!(store.replay(10).unwrap().next().is_err());
        file.set_len(54).unwrap();
        drop(file);
        assert!(store.replay(10).is_err());
        drop(store);
        coordinator.reconcile(OWNER, |_| Ok(())).unwrap();
        fs::remove_dir_all(base).unwrap();
    }
}
