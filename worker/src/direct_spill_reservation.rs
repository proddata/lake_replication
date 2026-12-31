//! Filesystem reservations for managed native streaming.
//!
//! A common private registry pins one operator-provisioned coordinator
//! directory per filesystem for managed workers. The caller supplies the
//! authenticated generation and common limits. Spill is disposable and has
//! no authority over WAL feedback.

use std::{
    collections::HashSet,
    ffi::{CStr, CString, c_int},
    fs::{File, Metadata, OpenOptions},
    io::{self, Error, ErrorKind, Read, Write},
    os::{
        fd::{AsRawFd, FromRawFd, IntoRawFd},
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    path::{Path, PathBuf},
    sync::Arc,
    time::SystemTime,
};

// Keep ledger scans bounded without making recovery depend on the admission limit.
const MAX_LEDGER_ENTRIES: usize = 65_536;
const MAX_REGISTRY_ENTRIES: usize = 1_024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SpillOwner {
    pub system: u64,
    pub database: u32,
    pub subscription: i64,
    pub stream: u128,
    pub generation: i64,
}

impl SpillOwner {
    pub(crate) fn valid(self) -> bool {
        self.system != 0
            && self.database != 0
            && self.subscription > 0
            && self.stream != 0
            && self.generation > 0
    }

    fn same_subscription(self, other: Self) -> bool {
        (self.system, self.database, self.subscription)
            == (other.system, other.database, other.subscription)
    }

    fn key(self) -> String {
        format!(
            "{}-{}-{}-{:032x}-{}",
            self.system, self.database, self.subscription, self.stream, self.generation
        )
    }

    fn parse(fields: &mut std::str::Split<'_, char>) -> Option<Self> {
        let owner = Self {
            system: fields.next()?.parse().ok()?,
            database: fields.next()?.parse().ok()?,
            subscription: fields.next()?.parse().ok()?,
            stream: u128::from_str_radix(fields.next()?, 16).ok()?,
            generation: fields.next()?.parse().ok()?,
        };
        owner.valid().then_some(owner)
    }

    fn name(self) -> String {
        format!("owner-{}", self.key())
    }

    fn parse_name(name: &str) -> Option<Self> {
        let mut fields = name.strip_prefix("owner-")?.split('-');
        let owner = Self::parse(&mut fields)?;
        (owner.name() == name).then_some(owner)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SpillFilesystem {
    pub device: u64,
    pub directory_inode: u64,
}

impl SpillFilesystem {
    pub fn inspect(path: &Path) -> io::Result<Self> {
        Ok(Self::of(&open_root(path)?.metadata()?))
    }

    fn of(metadata: &Metadata) -> Self {
        Self {
            device: metadata.dev(),
            directory_inode: metadata.ino(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SpillLimits {
    pub subscription_bytes: u64,
    pub filesystem_bytes: u64,
    pub min_free_bytes: u64,
    pub min_free_inodes: u64,
    pub max_reservations: usize,
}

impl SpillLimits {
    fn validate(self) -> io::Result<()> {
        if self.subscription_bytes == 0 || self.filesystem_bytes == 0 || self.max_reservations == 0
        {
            return Err(invalid("spill limits must be positive"));
        }
        if self.max_reservations > MAX_LEDGER_ENTRIES {
            return Err(invalid("spill reservation count exceeds ledger limit"));
        }
        Ok(())
    }

    fn name(self) -> String {
        format!(
            "policy-v1-{}-{}-{}-{}-{}",
            self.subscription_bytes,
            self.filesystem_bytes,
            self.min_free_bytes,
            self.min_free_inodes,
            self.max_reservations,
        )
    }

    fn parse_name(name: &str) -> Option<Self> {
        let mut fields = name.strip_prefix("policy-v1-")?.split('-');
        let limits = Self {
            subscription_bytes: fields.next()?.parse().ok()?,
            filesystem_bytes: fields.next()?.parse().ok()?,
            min_free_bytes: fields.next()?.parse().ok()?,
            min_free_inodes: fields.next()?.parse().ok()?,
            max_reservations: fields.next()?.parse().ok()?,
        };
        (limits.validate().is_ok() && limits.name() == name).then_some(limits)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SpillUsage {
    pub reservations: usize,
    pub charged_bytes: u64,
    pub allocated_bytes: u64,
    pub pending_bytes: u64,
    pub pending_inodes: u64,
}

impl SpillUsage {
    fn add(&mut self, usage: Self) -> io::Result<()> {
        self.reservations += usage.reservations;
        self.charged_bytes = sum(self.charged_bytes, usage.charged_bytes)?;
        self.allocated_bytes = sum(self.allocated_bytes, usage.allocated_bytes)?;
        self.pending_bytes = sum(self.pending_bytes, usage.pending_bytes)?;
        self.pending_inodes = sum(self.pending_inodes, usage.pending_inodes)?;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpillClaimState {
    Live,
    Abandoned,
}

#[derive(Debug, PartialEq, Eq)]
pub struct SpillClaimUsage {
    pub owner: SpillOwner,
    pub xid: u32,
    pub state: SpillClaimState,
    pub usage: SpillUsage,
}

#[derive(Debug, PartialEq, Eq)]
pub struct SpillGenerationStatus {
    pub owner: SpillOwner,
    pub locked: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpillGenerationState {
    Missing,
    Unlocked,
    Locked,
}

#[derive(Debug, PartialEq, Eq)]
pub struct SpillOwnerInventory {
    pub owner: SpillOwner,
    pub measured_at: SystemTime,
    pub generation: SpillGenerationState,
    pub total: SpillUsage,
    pub live: SpillUsage,
    pub abandoned: SpillUsage,
    pub claims: Vec<SpillClaimUsage>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct SpillObservation {
    pub filesystem: SpillFilesystem,
    /// The root's recorded limits, or the caller's limits on an unbound root.
    pub limits: SpillLimits,
    pub measured_at: SystemTime,
    pub available_bytes: u64,
    pub available_inodes: u64,
    pub total: SpillUsage,
    pub live: SpillUsage,
    pub abandoned: SpillUsage,
    pub generations: Vec<SpillGenerationStatus>,
    pub claims: Vec<SpillClaimUsage>,
}

pub struct SpillCoordinator {
    path: PathBuf,
    directory: File,
    identity: SpillFilesystem,
    limits: SpillLimits,
    registry: Option<SpillRootRegistry>,
}

struct SpillRootRegistry {
    path: PathBuf,
    directory: File,
    identity: SpillFilesystem,
}

/// Exclusive filesystem ownership for one authenticated launch generation.
pub struct SpillGeneration<'a> {
    coordinator: &'a SpillCoordinator,
    owner: SpillOwner,
    lock: Arc<File>,
}

pub struct SpillReservation<'a> {
    coordinator: &'a SpillCoordinator,
    claim_directory: File,
    owner_lock: Arc<File>,
    claim: Claim,
    payload: Option<(u64, u64)>,
    failed: bool,
}

#[derive(Clone, Copy)]
struct Claim {
    owner: SpillOwner,
    xid: u32,
    capacity: u64,
    charge: u64,
}

impl Claim {
    fn name(self) -> String {
        format!(
            "spill-{}-{}-{}-{}",
            self.owner.key(),
            self.xid,
            self.capacity,
            self.charge,
        )
    }

    fn parse(name: &str) -> Option<Self> {
        let mut fields = name.strip_prefix("spill-")?.split('-');
        let claim = Self {
            owner: SpillOwner::parse(&mut fields)?,
            xid: fields.next()?.parse().ok()?,
            capacity: fields.next()?.parse().ok()?,
            charge: fields.next()?.parse().ok()?,
        };
        (claim.valid() && claim.name() == name).then_some(claim)
    }

    fn valid(self) -> bool {
        self.owner.valid() && self.xid != 0 && self.capacity > 0 && self.charge > self.capacity
    }
}

enum LedgerEntry {
    Generation(SpillOwner),
    Claim(Claim),
}

#[derive(Default)]
struct Ledger {
    policy: Option<SpillLimits>,
    entries: Vec<LedgerEntry>,
}

impl Ledger {
    fn require_policy(&self, limits: SpillLimits) -> io::Result<()> {
        match self.policy {
            Some(policy) if policy == limits => Ok(()),
            Some(_) => Err(invalid("spill limits differ from the coordinator policy")),
            None => Err(invalid("spill ledger requires policy reconciliation")),
        }
    }
}

#[derive(Default)]
struct Charges {
    subscription: u64,
    total: SpillUsage,
}

#[derive(Default)]
struct ObservedClaims {
    total: SpillUsage,
    live: SpillUsage,
    abandoned: SpillUsage,
    claims: Vec<SpillClaimUsage>,
}

struct CleanupClaim {
    name: String,
    directory: SpillFilesystem,
    payload_inode: Option<u64>,
}

struct Space {
    unit: u64,
    bytes: u64,
    inodes: u64,
}

impl Space {
    fn sample(directory: &File) -> io::Result<Self> {
        let mut stat = std::mem::MaybeUninit::<libc::statvfs>::uninit();
        if unsafe { libc::fstatvfs(directory.as_raw_fd(), stat.as_mut_ptr()) } != 0 {
            return Err(Error::last_os_error());
        }
        let stat = unsafe { stat.assume_init() };
        let unit = stat.f_frsize as u64;
        if unit == 0 || stat.f_favail > stat.f_files {
            return Err(invalid("unavailable spill filesystem accounting"));
        }
        Ok(Self {
            unit,
            bytes: unit
                .checked_mul(stat.f_bavail as u64)
                .ok_or_else(overflow)?,
            inodes: stat.f_favail as u64,
        })
    }

    fn charge(&self, capacity: u64) -> io::Result<u64> {
        let rounded = capacity.div_ceil(self.unit);
        // One allocation unit each for the claim directory and file metadata.
        sum(rounded, 2)?.checked_mul(self.unit).ok_or_else(overflow)
    }

    fn require_headroom(&self, limits: SpillLimits, bytes: u64, inodes: u64) -> io::Result<()> {
        if self
            .bytes
            .checked_sub(bytes)
            .is_none_or(|n| n < limits.min_free_bytes)
        {
            return Err(Error::other("spill filesystem byte headroom exceeded"));
        }
        if self
            .inodes
            .checked_sub(inodes)
            .is_none_or(|n| n < limits.min_free_inodes)
        {
            return Err(Error::other("spill filesystem inode headroom exceeded"));
        }
        Ok(())
    }
}

impl SpillRootRegistry {
    fn open(path: &Path, identity: SpillFilesystem, root: SpillFilesystem) -> io::Result<Self> {
        if !path.is_absolute() || identity == root {
            return Err(invalid(
                "spill root registry must be a separate absolute path",
            ));
        }
        let directory = open_root(path)?;
        if SpillFilesystem::of(&directory.metadata()?) != identity {
            return Err(invalid("spill root registry identity changed"));
        }
        Ok(Self {
            path: path.to_path_buf(),
            directory,
            identity,
        })
    }

    fn lock(&self, flags: c_int) -> io::Result<File> {
        let lock = open_child(&self.directory, ".", libc::O_RDONLY | libc::O_DIRECTORY)?;
        flock(&lock, flags)?;
        if SpillFilesystem::inspect(&self.path)? != self.identity {
            return Err(invalid("spill root registry identity changed"));
        }
        Ok(lock)
    }

    fn binding(&self, device: u64) -> io::Result<Option<SpillFilesystem>> {
        let mut devices = HashSet::new();
        let mut binding = None;
        for name in names(&self.directory, MAX_REGISTRY_ENTRIES)? {
            let entry = Self::parse(&name).ok_or_else(|| invalid("unknown spill root binding"))?;
            if !devices.insert(entry.device) {
                return Err(invalid(
                    "multiple spill roots registered for one filesystem",
                ));
            }
            let directory = open_child(&self.directory, &name, libc::O_RDONLY | libc::O_DIRECTORY)?;
            let metadata = directory.metadata()?;
            verify_private(&metadata, 0o700)?;
            if metadata.dev() != self.identity.device {
                return Err(invalid(
                    "spill root binding crossed the registry filesystem",
                ));
            }
            names(&directory, 0)?;
            if entry.device == device {
                binding = Some(entry);
            }
        }
        Ok(binding)
    }

    fn name(identity: SpillFilesystem) -> String {
        format!("root-v1-{}-{}", identity.device, identity.directory_inode)
    }

    fn parse(name: &str) -> Option<SpillFilesystem> {
        let (device, inode) = name.strip_prefix("root-v1-")?.split_once('-')?;
        let identity = SpillFilesystem {
            device: device.parse().ok()?,
            directory_inode: inode.parse().ok()?,
        };
        (Self::name(identity) == name).then_some(identity)
    }
}

impl SpillCoordinator {
    pub fn open(path: &Path, identity: SpillFilesystem, limits: SpillLimits) -> io::Result<Self> {
        let directory = open_root(path)?;
        if !path.is_absolute() || SpillFilesystem::of(&directory.metadata()?) != identity {
            return Err(invalid("spill coordinator identity changed"));
        }
        limits.validate()?;
        Ok(Self {
            path: path.to_path_buf(),
            directory,
            identity,
            limits,
            registry: None,
        })
    }

    /// Bind one coordinator root per device in a deployment-wide, trusted
    /// private registry. The caller provisions and pins the common registry
    /// for all managed workers that can share a filesystem.
    pub fn open_managed(
        registry_path: &Path,
        registry_identity: SpillFilesystem,
        path: &Path,
        identity: SpillFilesystem,
        limits: SpillLimits,
    ) -> io::Result<Self> {
        let registry = SpillRootRegistry::open(registry_path, registry_identity, identity)?;
        let mut coordinator = Self::open(path, identity, limits)?;
        let _lock = registry.lock(libc::LOCK_EX)?;
        if SpillFilesystem::inspect(path)? != identity {
            return Err(invalid("spill coordinator identity changed"));
        }
        match registry.binding(identity.device)? {
            Some(root) if root == identity => {}
            Some(_) => {
                return Err(invalid(
                    "another spill root is registered for this filesystem",
                ));
            }
            None => {
                names(&registry.directory, MAX_REGISTRY_ENTRIES - 1)?;
                create_private_directory(&registry.directory, &SpillRootRegistry::name(identity))?;
                if registry.binding(identity.device)? != Some(identity) {
                    return Err(invalid("spill root registry binding changed"));
                }
            }
        }
        // Complete any interrupted registry update before returning a handle.
        registry.directory.sync_all()?;
        coordinator.registry = Some(registry);
        Ok(coordinator)
    }

    /// Reject coordinators opened without a managed filesystem binding.
    #[doc(hidden)]
    pub fn require_managed(&self) -> io::Result<()> {
        self.registry
            .as_ref()
            .map(|_| ())
            .ok_or_else(|| invalid("managed spill requires a registered coordinator root"))
    }

    fn lock_root(&self, flags: c_int) -> io::Result<File> {
        // A new open file description also serializes callers in this process.
        let lock = open_child(&self.directory, ".", libc::O_RDONLY | libc::O_DIRECTORY)?;
        flock(&lock, flags)?;
        if SpillFilesystem::inspect(&self.path)? != self.identity {
            return Err(invalid("spill coordinator identity changed"));
        }
        if let Some(registry) = &self.registry {
            let _lock = registry.lock(libc::LOCK_SH | (flags & libc::LOCK_NB))?;
            if registry.binding(self.identity.device)? != Some(self.identity) {
                return Err(invalid("spill root registry binding changed"));
            }
        }
        Ok(lock)
    }

    fn lock(&self) -> io::Result<File> {
        let lock = self.lock_root(libc::LOCK_EX)?;
        // Complete a previous directory update before relying on its charge.
        self.directory.sync_all()?;
        Ok(lock)
    }

    fn ledger(&self) -> io::Result<Ledger> {
        let mut ledger = Ledger::default();
        let mut generations = 0;
        let mut claims = 0;
        for name in names(&self.directory, 2 * MAX_LEDGER_ENTRIES + 1)? {
            let entry = if let Some(policy) = SpillLimits::parse_name(&name) {
                if ledger.policy.replace(policy).is_some() {
                    return Err(invalid("multiple spill coordinator policies"));
                }
                names(&self.open_claim(&name)?, 0)?;
                continue;
            } else if let Some(owner) = SpillOwner::parse_name(&name) {
                generations += 1;
                if generations > MAX_LEDGER_ENTRIES {
                    return Err(invalid("too many spill generations"));
                }
                self.open_generation(owner)?;
                LedgerEntry::Generation(owner)
            } else {
                claims += 1;
                if claims > MAX_LEDGER_ENTRIES {
                    return Err(invalid("too many spill reservations"));
                }
                LedgerEntry::Claim(
                    Claim::parse(&name).ok_or_else(|| invalid("unknown spill ledger entry"))?,
                )
            };
            ledger.entries.push(entry);
        }
        Ok(ledger)
    }

    fn open_generation(&self, owner: SpillOwner) -> io::Result<File> {
        let directory = self.open_claim(&owner.name())?;
        names(&directory, 0)?;
        Ok(directory)
    }

    fn verify_generation(&self, owner: SpillOwner, locked: &File) -> io::Result<()> {
        let linked = self.open_generation(owner)?;
        if SpillFilesystem::of(&linked.metadata()?) != SpillFilesystem::of(&locked.metadata()?) {
            return Err(invalid("spill generation directory changed"));
        }
        Ok(())
    }

    /// The caller must hold the database generation fence through this call.
    /// Authorization must confirm the exact live owner before enrollment.
    pub fn enroll(
        &self,
        owner: SpillOwner,
        authorize: impl FnOnce(SpillOwner) -> io::Result<()>,
    ) -> io::Result<SpillGeneration<'_>> {
        if !owner.valid() {
            return Err(invalid("invalid spill generation identity"));
        }
        let _lock = self.lock()?;
        authorize(owner)?;
        let ledger = self.ledger()?;
        if !ledger.entries.is_empty() {
            ledger.require_policy(self.limits)?;
        }
        let bind_policy = ledger.policy != Some(self.limits);
        let mut registered = false;
        let mut generations = 0;
        for entry in &ledger.entries {
            match entry {
                LedgerEntry::Generation(other) => {
                    generations += 1;
                    if owner.same_subscription(*other) && *other != owner {
                        return Err(Error::other(
                            "another spill generation requires reconciliation",
                        ));
                    }
                    registered |= *other == owner;
                }
                LedgerEntry::Claim(claim) if owner.same_subscription(claim.owner) => {
                    return Err(Error::other(
                        "spill reservations require generation reconciliation",
                    ));
                }
                LedgerEntry::Claim(_) => {}
            }
        }
        if !registered {
            if generations >= MAX_LEDGER_ENTRIES {
                return Err(invalid("too many spill generations"));
            }
            let space = Space::sample(&self.directory)?;
            let charges = self.charges(&ledger, owner, None, &space, None)?;
            let new_directories = 1 + u64::from(bind_policy);
            let directory_bytes = space
                .unit
                .checked_mul(new_directories)
                .ok_or_else(overflow)?;
            space.require_headroom(
                self.limits,
                sum(charges.total.pending_bytes, directory_bytes)?,
                sum(charges.total.pending_inodes, new_directories)?,
            )?;
            if bind_policy {
                // The ledger has no owners or claims when the policy changes.
                if let Some(old) = ledger.policy {
                    unlink(&self.directory, &old.name(), libc::AT_REMOVEDIR)?;
                    self.directory.sync_all()?;
                }
                let policy = self.limits.name();
                create_private_directory(&self.directory, &policy)?;
                names(&self.open_claim(&policy)?, 0)?;
                self.directory.sync_all()?;
            }
            create_private_directory(&self.directory, &owner.name())?;
        }
        let lock = self.open_generation(owner)?;
        flock(&lock, libc::LOCK_EX | libc::LOCK_NB)?;
        self.directory.sync_all()?;
        Ok(SpillGeneration {
            coordinator: self,
            owner,
            lock: Arc::new(lock),
        })
    }

    /// Account for allocation rounding and metadata when validating and
    /// reporting the configured fixed payload extent. Admission rechecks
    /// available space and all active charges under the exclusive lock.
    pub fn extent_charge(&self, capacity: u64) -> io::Result<u64> {
        if capacity == 0 {
            return Err(invalid("empty spill extent"));
        }
        let _lock = self.lock_root(libc::LOCK_SH)?;
        Space::sample(&self.directory)?.charge(capacity)
    }

    /// Sample the pinned filesystem and its reservation ledger without
    /// modifying either. A claim without a live lock still requires the
    /// caller to prove its generation obsolete before reclaiming it.
    pub fn observe(&self) -> io::Result<SpillObservation> {
        let _lock = self.lock_root(libc::LOCK_SH)?;
        let space = Space::sample(&self.directory)?;
        let measured_at = SystemTime::now();
        let ledger = self.ledger()?;
        let generations = ledger
            .entries
            .iter()
            .filter_map(|entry| match entry {
                LedgerEntry::Generation(owner) => Some(*owner),
                LedgerEntry::Claim(_) => None,
            })
            .map(|owner| {
                Ok(SpillGenerationStatus {
                    owner,
                    locked: has_exclusive_lock(&self.open_generation(owner)?)?,
                })
            })
            .collect::<io::Result<Vec<_>>>()?;
        let observed = self.observe_claims(&ledger.entries, &space, None)?;
        Ok(SpillObservation {
            filesystem: self.identity,
            limits: ledger.policy.unwrap_or(self.limits),
            measured_at,
            available_bytes: space.bytes,
            available_inodes: space.inodes,
            total: observed.total,
            live: observed.live,
            abandoned: observed.abandoned,
            generations,
            claims: observed.claims,
        })
    }

    /// Inventory one exact owner while the caller holds its database fence.
    /// Authorization runs before reading the ledger. Lock status is advisory
    /// because a worker can release its locks during or after observation.
    pub fn inventory(
        &self,
        owner: SpillOwner,
        authorize: impl FnOnce(SpillOwner) -> io::Result<()>,
    ) -> io::Result<SpillOwnerInventory> {
        if !owner.valid() {
            return Err(invalid("invalid spill generation identity"));
        }
        let _lock = self.lock_root(libc::LOCK_SH)?;
        authorize(owner)?;
        let space = Space::sample(&self.directory)?;
        let measured_at = SystemTime::now();
        let ledger = self.ledger()?;
        let generation = match self.open_generation(owner) {
            Ok(directory) if has_exclusive_lock(&directory)? => SpillGenerationState::Locked,
            Ok(_) => SpillGenerationState::Unlocked,
            Err(error) if error.kind() == ErrorKind::NotFound => SpillGenerationState::Missing,
            Err(error) => return Err(error),
        };
        let observed = self.observe_claims(&ledger.entries, &space, Some(owner))?;
        Ok(SpillOwnerInventory {
            owner,
            measured_at,
            generation,
            total: observed.total,
            live: observed.live,
            abandoned: observed.abandoned,
            claims: observed.claims,
        })
    }

    fn observe_claims(
        &self,
        entries: &[LedgerEntry],
        space: &Space,
        owner: Option<SpillOwner>,
    ) -> io::Result<ObservedClaims> {
        let mut observed = ObservedClaims::default();
        self.scan_claims(entries, space, |claim, directory, usage| {
            if owner.is_some_and(|owner| claim.owner != owner) {
                return Ok(());
            }
            let state = if has_exclusive_lock(directory)? {
                observed.live.add(usage)?;
                SpillClaimState::Live
            } else {
                observed.abandoned.add(usage)?;
                SpillClaimState::Abandoned
            };
            observed.total.add(usage)?;
            observed.claims.push(SpillClaimUsage {
                owner: claim.owner,
                xid: claim.xid,
                state,
                usage,
            });
            Ok(())
        })?;
        Ok(observed)
    }

    fn reserve(
        &self,
        generation: &SpillGeneration<'_>,
        xid: u32,
        capacity: u64,
    ) -> io::Result<SpillReservation<'_>> {
        let _lock = self.lock()?;
        let owner = generation.owner;
        self.verify_generation(owner, &generation.lock)?;
        let space = Space::sample(&self.directory)?;
        let claim = Claim {
            owner,
            xid,
            capacity,
            charge: space.charge(capacity)?,
        };
        if !claim.valid() {
            return Err(invalid("invalid spill reservation identity or capacity"));
        }
        let ledger = self.ledger()?;
        ledger.require_policy(self.limits)?;
        let charges = self.charges(&ledger, owner, Some(xid), &space, None)?;
        if charges.total.reservations >= self.limits.max_reservations
            || sum(charges.subscription, claim.charge)? > self.limits.subscription_bytes
            || sum(charges.total.charged_bytes, claim.charge)? > self.limits.filesystem_bytes
        {
            return Err(Error::other("spill reservation limit exceeded"));
        }
        space.require_headroom(
            self.limits,
            sum(charges.total.pending_bytes, claim.charge)?,
            sum(charges.total.pending_inodes, 2)?,
        )?;
        let name = claim.name();
        create_private_directory(&self.directory, &name)?;
        let claim_directory = self.open_claim(&name)?;
        flock(&claim_directory, libc::LOCK_EX | libc::LOCK_NB)?;
        self.directory.sync_all()?;
        Ok(SpillReservation {
            coordinator: self,
            claim_directory,
            owner_lock: Arc::clone(&generation.lock),
            claim,
            payload: None,
            failed: false,
        })
    }

    /// Reclaim the exact obsolete owner under the caller's database fence.
    /// The generation and every transaction must be unlocked before deletion.
    pub fn reconcile(
        &self,
        owner: SpillOwner,
        authorize_obsolete: impl FnOnce(SpillOwner) -> io::Result<()>,
    ) -> io::Result<usize> {
        if !owner.valid() {
            return Err(invalid("invalid spill generation identity"));
        }
        let _lock = self.lock()?;
        authorize_obsolete(owner)?;
        self.reconcile_locked(owner)
    }

    /// Reconcile an exact owner after the launcher has authorized its drop.
    /// The original managed root must still match the recorded binding.
    pub fn reconcile_dropped(
        registry: &Path,
        index: SpillFilesystem,
        root: &Path,
        data: SpillFilesystem,
        limits: SpillLimits,
        owner: SpillOwner,
    ) -> io::Result<usize> {
        if !owner.valid() {
            return Err(invalid("invalid spill generation identity"));
        }
        let registry = SpillRootRegistry::open(registry, index, data)?;
        let mut coordinator = Self::open(root, data, limits)?;
        coordinator.registry = Some(registry);
        let _lock = coordinator.lock_root(libc::LOCK_EX | libc::LOCK_NB)?;
        coordinator.directory.sync_all()?;
        coordinator.reconcile_locked(owner)
    }

    fn reconcile_locked(&self, owner: SpillOwner) -> io::Result<usize> {
        let generation = match self.open_generation(owner) {
            Ok(directory) => {
                flock(&directory, libc::LOCK_EX | libc::LOCK_NB)?;
                Some(directory)
            }
            Err(error) if error.kind() == ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        let mut xids = HashSet::new();
        let mut obsolete = Vec::new();
        for entry in self.ledger()?.entries {
            let LedgerEntry::Claim(claim) = entry else {
                continue;
            };
            if claim.owner != owner {
                continue;
            }
            if !xids.insert(claim.xid) {
                return Err(invalid("duplicate spill reservation"));
            }
            obsolete.push(self.preflight_cleanup(claim)?);
        }
        let count = obsolete.len();
        // The root lock prevents new claim owners after preflight. Reopen one
        // claim at a time to keep recovery independent of the descriptor limit.
        for claim in obsolete {
            self.clean_preflighted(claim)?;
        }
        if let Some(generation) = generation {
            self.verify_generation(owner, &generation)?;
            unlink(&self.directory, &owner.name(), libc::AT_REMOVEDIR)?;
            self.directory.sync_all()?;
        }
        Ok(count)
    }

    fn preflight_cleanup(&self, claim: Claim) -> io::Result<CleanupClaim> {
        let name = claim.name();
        let directory = self.open_claim(&name)?;
        flock(&directory, libc::LOCK_EX | libc::LOCK_NB)?;
        let payload = data(&directory, self.identity.device)?;
        Ok(CleanupClaim {
            name,
            directory: SpillFilesystem::of(&directory.metadata()?),
            payload_inode: payload.map(|data| data.inode),
        })
    }

    fn clean_preflighted(&self, claim: CleanupClaim) -> io::Result<()> {
        let directory = self.open_claim(&claim.name)?;
        flock(&directory, libc::LOCK_EX | libc::LOCK_NB)?;
        if SpillFilesystem::of(&directory.metadata()?) != claim.directory {
            return Err(invalid("spill reservation directory changed"));
        }
        self.clean(&directory, &claim.name, claim.payload_inode)
    }

    fn charges(
        &self,
        ledger: &Ledger,
        owner: SpillOwner,
        new_xid: Option<u32>,
        space: &Space,
        replacement: Option<Claim>,
    ) -> io::Result<Charges> {
        let mut charges = Charges::default();
        let mut matched = false;
        self.scan_claims(&ledger.entries, space, |claim, _, mut usage| {
            if let Some(next) =
                replacement.filter(|next| next.owner == claim.owner && next.xid == claim.xid)
            {
                // This is the same directory and payload. Only the outstanding
                // byte promise changes, even if blocks were allocated ahead.
                matched = true;
                usage.charged_bytes = next.charge.max(usage.allocated_bytes);
                usage.pending_bytes = next.charge.saturating_sub(usage.allocated_bytes);
            }
            if claim.owner == owner && Some(claim.xid) == new_xid {
                return Err(Error::new(
                    ErrorKind::AlreadyExists,
                    "spill transaction already reserved",
                ));
            }
            charges.total.add(usage)?;
            if claim.owner.same_subscription(owner) {
                charges.subscription = sum(charges.subscription, usage.charged_bytes)?;
            }
            Ok(())
        })?;
        if replacement.is_some() && !matched {
            return Err(invalid("missing spill claim during growth"));
        }
        Ok(charges)
    }

    fn check_write_limits(
        &self,
        owner: SpillOwner,
        space: &Space,
        replacement: Option<Claim>,
    ) -> io::Result<()> {
        let ledger = self.ledger()?;
        ledger.require_policy(self.limits)?;
        let charges = self.charges(&ledger, owner, None, space, replacement)?;
        if charges.subscription > self.limits.subscription_bytes
            || charges.total.charged_bytes > self.limits.filesystem_bytes
        {
            return Err(Error::other("spill reservation limit exceeded"));
        }
        space.require_headroom(
            self.limits,
            charges.total.pending_bytes,
            charges.total.pending_inodes,
        )
    }

    fn scan_claims(
        &self,
        entries: &[LedgerEntry],
        space: &Space,
        mut visit: impl FnMut(Claim, &File, SpillUsage) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut keys = HashSet::new();
        for entry in entries {
            let LedgerEntry::Claim(claim) = entry else {
                continue;
            };
            if claim.charge != space.charge(claim.capacity)?
                || !keys.insert((claim.owner, claim.xid))
            {
                return Err(invalid("invalid or duplicate spill reservation"));
            }
            let directory = self.open_claim(&claim.name())?;
            let (allocated_bytes, pending_inodes) = match data(&directory, self.identity.device)? {
                Some(file) => {
                    let metadata = file.file.metadata()?;
                    if metadata.len() > claim.capacity {
                        return Err(invalid("spill file exceeds its reserved extent"));
                    }
                    (metadata.blocks().checked_mul(512).ok_or_else(overflow)?, 0)
                }
                None => (0, 1),
            };
            visit(
                *claim,
                &directory,
                SpillUsage {
                    reservations: 1,
                    charged_bytes: claim.charge.max(allocated_bytes),
                    allocated_bytes,
                    pending_bytes: claim.charge.saturating_sub(allocated_bytes),
                    pending_inodes,
                },
            )?;
        }
        Ok(())
    }

    fn open_claim(&self, name: &str) -> io::Result<File> {
        let directory = open_child(&self.directory, name, libc::O_RDONLY | libc::O_DIRECTORY)?;
        let metadata = directory.metadata()?;
        verify_private(&metadata, 0o700)?;
        if metadata.dev() != self.identity.device {
            return Err(invalid("spill reservation is on a different device"));
        }
        Ok(directory)
    }

    fn clean(&self, directory: &File, name: &str, payload_inode: Option<u64>) -> io::Result<()> {
        let linked = self.open_claim(name)?;
        if SpillFilesystem::of(&linked.metadata()?) != SpillFilesystem::of(&directory.metadata()?) {
            return Err(invalid("spill reservation directory changed"));
        }
        let data = data(directory, self.identity.device)?;
        if data.as_ref().map(|data| data.inode) != payload_inode {
            return Err(invalid("spill payload changed before discard"));
        }
        if let Some(data) = data {
            data.verify_link(directory)?;
            unlink(directory, &data.name, 0)?;
            drop(data);
        }
        directory.sync_all()?;
        unlink(&self.directory, name, libc::AT_REMOVEDIR)?;
        self.directory.sync_all()
    }
}

impl<'a> SpillGeneration<'a> {
    pub fn reserve(&self, xid: u32, capacity: u64) -> io::Result<SpillReservation<'a>> {
        self.coordinator.reserve(self, xid, capacity)
    }
}

impl SpillReservation<'_> {
    fn require_usable(&self) -> io::Result<()> {
        if self.failed {
            return Err(invalid("spill reservation stopped after write failure"));
        }
        Ok(())
    }

    fn verify_claim_link(&self) -> io::Result<()> {
        self.coordinator
            .verify_generation(self.claim.owner, &self.owner_lock)?;
        let linked = self.coordinator.open_claim(&self.claim.name())?;
        if SpillFilesystem::of(&linked.metadata()?)
            != SpillFilesystem::of(&self.claim_directory.metadata()?)
        {
            return Err(invalid("spill reservation directory changed"));
        }
        Ok(())
    }

    fn verified_payload(&self) -> io::Result<Option<SpillData>> {
        let existing = data(&self.claim_directory, self.coordinator.identity.device)?;
        let identity = existing
            .as_ref()
            .map(|data| data.file.metadata().map(|m| (m.ino(), m.len())))
            .transpose()?;
        if identity != self.payload {
            return Err(invalid("spill payload identity or length changed"));
        }
        if existing.as_ref().is_some_and(|data| data.name == "pending") {
            return Err(invalid("spill file identity is pending"));
        }
        Ok(existing)
    }

    fn open_writer(&self, data: &SpillData, flags: c_int) -> io::Result<File> {
        let file = open_child(
            &self.claim_directory,
            &data.name,
            libc::O_WRONLY | libc::O_NONBLOCK | flags,
        )?;
        let metadata = file.metadata()?;
        verify_data(&metadata, self.coordinator.identity.device)?;
        if Some((metadata.ino(), metadata.len())) != self.payload {
            return Err(invalid("spill file changed during open"));
        }
        Ok(file)
    }

    pub fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.append_with_sample(
            bytes,
            self.claim.capacity,
            self.claim.capacity,
            Space::sample,
        )
    }

    /// Grow a single claim before writing. Truncation retains its high-water charge.
    pub fn append_incremental(&mut self, bytes: &[u8], step: u64, maximum: u64) -> io::Result<()> {
        self.append_with_sample(bytes, step, maximum, Space::sample)
    }

    fn append_with_sample(
        &mut self,
        bytes: &[u8],
        step: u64,
        maximum: u64,
        sample: impl Fn(&File) -> io::Result<Space>,
    ) -> io::Result<()> {
        self.require_usable()?;
        let result = self.write(bytes, step, maximum, sample);
        self.failed = result.is_err();
        result
    }

    fn write(
        &mut self,
        bytes: &[u8],
        step: u64,
        maximum: u64,
        sample: impl Fn(&File) -> io::Result<Space>,
    ) -> io::Result<()> {
        let coordinator = self.coordinator;
        let _lock = coordinator.lock()?;
        self.verify_claim_link()?;
        if step == 0 || step > maximum || self.claim.capacity > maximum {
            return Err(invalid("invalid spill growth bounds"));
        }
        let space = sample(&coordinator.directory)?;
        let existing = self.verified_payload()?;
        let len = self.payload.map_or(0, |(_, len)| len);
        let end = sum(len, bytes.len() as u64)?;
        if end > maximum {
            return Err(Error::other("spill write exceeds reserved extent"));
        }
        let replacement = if end > self.claim.capacity {
            let capacity = end.div_ceil(step).saturating_mul(step).min(maximum);
            Some(Claim {
                capacity,
                charge: space.charge(capacity)?,
                ..self.claim
            })
        } else {
            None
        };
        coordinator.check_write_limits(self.claim.owner, &space, replacement)?;
        if let Some(next) = replacement {
            // Rename preserves the open directory's inode and exclusive lock.
            // Persist the new promise before any payload can exceed the old one.
            rename_claim(&coordinator.directory, self.claim, next)?;
            self.claim = next;
            coordinator.directory.sync_all()?;
            self.verify_claim_link()?;
        }
        let mut file = match existing {
            Some(data) => self.open_writer(&data, libc::O_APPEND)?,
            None => create_data(&self.claim_directory, coordinator.identity.device)?,
        };
        // Record the inode before writing so discard can verify a partial write.
        let inode = file.metadata()?.ino();
        self.payload = Some((inode, len));
        file.write_all(bytes)?;
        file.sync_data()?;
        self.claim_directory.sync_all()?;
        self.payload = Some((inode, end));
        coordinator.check_write_limits(self.claim.owner, &sample(&coordinator.directory)?, None)
    }

    /// Open the exact payload written by this reservation. Borrowing the claim
    /// keeps the read descriptor from outliving it or surviving discard.
    pub fn reader(&self, length: u64) -> io::Result<impl Read + '_> {
        self.require_usable()?;
        let _lock = self.coordinator.lock_root(libc::LOCK_SH)?;
        self.verify_claim_link()?;
        if self.payload.map_or(0, |(_, len)| len) != length {
            return Err(invalid("spill replay length differs from reservation"));
        }
        Ok(SpillReader(self.verified_payload()?.map(|data| data.file)))
    }

    /// Truncate a rolled-back subtransaction while keeping the original charge.
    pub fn truncate(&mut self, length: u64) -> io::Result<()> {
        self.require_usable()?;
        let result = self.truncate_payload(length);
        self.failed = result.is_err();
        result
    }

    fn truncate_payload(&mut self, length: u64) -> io::Result<()> {
        let _lock = self.coordinator.lock()?;
        self.verify_claim_link()?;
        if length > self.payload.map_or(0, |(_, len)| len) {
            return Err(invalid("spill truncate would grow the payload"));
        }
        if let Some(data) = self.verified_payload()? {
            let file = self.open_writer(&data, 0)?;
            file.set_len(length)?;
            file.sync_data()?;
            self.payload = Some((file.metadata()?.ino(), length));
        }
        Ok(())
    }

    pub fn discard(self) -> io::Result<()> {
        let _lock = self.coordinator.lock()?;
        self.verify_claim_link()?;
        self.coordinator.clean(
            &self.claim_directory,
            &self.claim.name(),
            self.payload.map(|(inode, _)| inode),
        )
    }
}

struct SpillReader(Option<File>);

impl Read for SpillReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match &mut self.0 {
            Some(file) => file.read(buf),
            None => Ok(0),
        }
    }
}

fn open_root(path: &Path) -> io::Result<File> {
    let directory = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)?;
    verify_private(&directory.metadata()?, 0o700)?;
    Ok(directory)
}

fn verify_private(metadata: &Metadata, mode: u32) -> io::Result<()> {
    if metadata.uid() != unsafe { libc::geteuid() } || metadata.mode() & 0o7777 != mode {
        return Err(invalid(
            "spill object must have private permissions and the worker owner",
        ));
    }
    Ok(())
}

fn verify_data(metadata: &Metadata, device: u64) -> io::Result<()> {
    verify_private(metadata, 0o600)?;
    if !metadata.is_file() || metadata.dev() != device || metadata.nlink() != 1 {
        return Err(invalid("unsafe or changed spill file"));
    }
    Ok(())
}

struct SpillData {
    file: File,
    name: String,
    inode: u64,
}

impl SpillData {
    fn verify_link(&self, directory: &File) -> io::Result<()> {
        let name = CString::new(self.name.as_str()).map_err(Error::other)?;
        let linked = path_stat(directory, &name)?;
        let opened = self.file.metadata()?;
        if linked.st_dev as u64 != opened.dev()
            || linked.st_ino as u64 != self.inode
            || linked.st_nlink != 1
        {
            return Err(invalid("spill file identity changed"));
        }
        Ok(())
    }
}

fn data(directory: &File, device: u64) -> io::Result<Option<SpillData>> {
    let Some(name) = names(directory, 1)?.pop() else {
        return Ok(None);
    };
    let entry = CString::new(name.as_str()).map_err(Error::other)?;
    let before = path_stat(directory, &entry)?;
    if before.st_mode & libc::S_IFMT != libc::S_IFREG
        || before.st_nlink != 1
        || before.st_dev as u64 != device
    {
        return Err(invalid("unsafe spill file"));
    }
    let file = open_child(directory, &name, libc::O_RDONLY | libc::O_NONBLOCK)?;
    let metadata = file.metadata()?;
    verify_data(&metadata, device)?;
    if metadata.ino() != before.st_ino as u64 {
        return Err(invalid("spill file changed during open"));
    }
    if name != format!("data-{}", metadata.ino()) && (name != "pending" || metadata.len() != 0) {
        return Err(invalid("spill file does not match its recorded identity"));
    }
    Ok(Some(SpillData {
        file,
        name,
        inode: metadata.ino(),
    }))
}

fn create_data(directory: &File, device: u64) -> io::Result<File> {
    let file = open_child(
        directory,
        "pending",
        libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
    )?;
    let metadata = file.metadata()?;
    verify_data(&metadata, device)?;
    let name = CString::new(format!("data-{}", metadata.ino())).map_err(Error::other)?;
    let fd = directory.as_raw_fd();
    // No payload is written until the directory records the file's identity.
    if unsafe { libc::renameat(fd, c"pending".as_ptr(), fd, name.as_ptr()) } != 0 {
        return Err(Error::last_os_error());
    }
    directory.sync_all()?;
    Ok(file)
}

fn path_stat(directory: &File, name: &CStr) -> io::Result<libc::stat> {
    let mut metadata = std::mem::MaybeUninit::uninit();
    if unsafe {
        libc::fstatat(
            directory.as_raw_fd(),
            name.as_ptr(),
            metadata.as_mut_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } != 0
    {
        return Err(Error::last_os_error());
    }
    Ok(unsafe { metadata.assume_init() })
}

fn open_child(directory: &File, name: &str, flags: c_int) -> io::Result<File> {
    let name = CString::new(name).map_err(Error::other)?;
    let fd = unsafe {
        libc::openat(
            directory.as_raw_fd(),
            name.as_ptr(),
            flags | libc::O_CLOEXEC | libc::O_NOFOLLOW,
            0o600 as libc::c_uint,
        )
    };
    if fd < 0 {
        Err(Error::last_os_error())
    } else {
        Ok(unsafe { File::from_raw_fd(fd) })
    }
}

fn create_private_directory(directory: &File, name: &str) -> io::Result<()> {
    let name = CString::new(name).map_err(Error::other)?;
    if unsafe { libc::mkdirat(directory.as_raw_fd(), name.as_ptr(), 0o700) } != 0 {
        return Err(Error::last_os_error());
    }
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn rename_claim(directory: &File, old: Claim, new: Claim) -> io::Result<()> {
    let fd = directory.as_raw_fd();
    let old = CString::new(old.name()).map_err(Error::other)?;
    let new = CString::new(new.name()).map_err(Error::other)?;
    #[cfg(target_os = "linux")]
    let result =
        unsafe { libc::renameat2(fd, old.as_ptr(), fd, new.as_ptr(), libc::RENAME_NOREPLACE) };
    #[cfg(target_os = "macos")]
    let result =
        unsafe { libc::renameatx_np(fd, old.as_ptr(), fd, new.as_ptr(), libc::RENAME_EXCL) };
    if result != 0 {
        return Err(Error::last_os_error());
    }
    Ok(())
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn rename_claim(_: &File, _: Claim, _: Claim) -> io::Result<()> {
    Err(Error::new(
        ErrorKind::Unsupported,
        "exclusive spill rename unavailable",
    ))
}

fn unlink(directory: &File, name: &str, flags: c_int) -> io::Result<()> {
    let name = CString::new(name).map_err(Error::other)?;
    if unsafe { libc::unlinkat(directory.as_raw_fd(), name.as_ptr(), flags) } != 0 {
        return Err(Error::last_os_error());
    }
    Ok(())
}

fn flock(file: &File, flags: c_int) -> io::Result<()> {
    if unsafe { libc::flock(file.as_raw_fd(), flags) } != 0 {
        return Err(Error::last_os_error());
    }
    Ok(())
}

fn has_exclusive_lock(file: &File) -> io::Result<bool> {
    match flock(file, libc::LOCK_SH | libc::LOCK_NB) {
        Ok(()) => Ok(false),
        Err(error) if error.kind() == ErrorKind::WouldBlock => Ok(true),
        Err(error) => Err(error),
    }
}

struct DirectoryEntries(*mut libc::DIR);

impl Drop for DirectoryEntries {
    fn drop(&mut self) {
        unsafe { libc::closedir(self.0) };
    }
}

fn names(directory: &File, max: usize) -> io::Result<Vec<String>> {
    let iterator = open_child(directory, ".", libc::O_RDONLY | libc::O_DIRECTORY)?;
    let dir = unsafe { libc::fdopendir(iterator.as_raw_fd()) };
    if dir.is_null() {
        return Err(Error::last_os_error());
    }
    let _ = iterator.into_raw_fd();
    let dir = DirectoryEntries(dir);
    let mut names = Vec::new();
    loop {
        // POSIX distinguishes end-of-directory from failure through errno.
        let errno = unsafe {
            #[cfg(target_os = "linux")]
            {
                libc::__errno_location()
            }
            #[cfg(target_os = "macos")]
            {
                libc::__error()
            }
        };
        unsafe { *errno = 0 };
        let entry = unsafe { libc::readdir(dir.0) };
        if entry.is_null() {
            return if unsafe { *errno } == 0 {
                Ok(names)
            } else {
                Err(Error::last_os_error())
            };
        }
        let name = unsafe { CStr::from_ptr((*entry).d_name.as_ptr()) };
        if matches!(name.to_bytes(), b"." | b"..") {
            continue;
        }
        if names.len() >= max {
            return Err(invalid("too many spill artifacts"));
        }
        names.push(name.to_str().map_err(Error::other)?.to_owned());
    }
}

fn sum(left: u64, right: u64) -> io::Result<u64> {
    left.checked_add(right).ok_or_else(overflow)
}

fn overflow() -> Error {
    invalid("spill accounting overflow")
}

fn invalid(message: &str) -> Error {
    Error::new(ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs,
        os::unix::fs::{DirBuilderExt, symlink},
        sync::atomic::{AtomicU64, Ordering},
    };

    const FIRST: SpillOwner = SpillOwner {
        system: 13,
        database: 41,
        subscription: 5,
        stream: 72,
        generation: 1,
    };
    const SECOND: SpillOwner = SpillOwner {
        subscription: 6,
        stream: 73,
        ..FIRST
    };

    struct Root {
        path: PathBuf,
        unit: u64,
    }

    impl Root {
        fn new() -> Self {
            static SERIAL: AtomicU64 = AtomicU64::new(0);
            let path = std::env::temp_dir().join(format!(
                "spill-coordinator-{}-{}",
                std::process::id(),
                SERIAL.fetch_add(1, Ordering::Relaxed),
            ));
            fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
            let unit = Space::sample(&open_root(&path).unwrap()).unwrap().unit;
            Self { path, unit }
        }

        fn open(&self, subscription_units: u64, filesystem_units: u64) -> SpillCoordinator {
            self.open_with(SpillLimits {
                subscription_bytes: subscription_units * self.unit,
                filesystem_bytes: filesystem_units * self.unit,
                min_free_bytes: 0,
                min_free_inodes: 0,
                max_reservations: 8,
            })
        }

        fn open_with(&self, limits: SpillLimits) -> SpillCoordinator {
            SpillCoordinator::open(
                &self.path,
                SpillFilesystem::inspect(&self.path).unwrap(),
                limits,
            )
            .unwrap()
        }

        fn open_managed(&self, registry: &Self) -> io::Result<SpillCoordinator> {
            SpillCoordinator::open_managed(
                &registry.path,
                SpillFilesystem::inspect(&registry.path)?,
                &self.path,
                SpillFilesystem::inspect(&self.path)?,
                SpillLimits {
                    subscription_bytes: 3 * self.unit,
                    filesystem_bytes: 3 * self.unit,
                    min_free_bytes: 0,
                    min_free_inodes: 0,
                    max_reservations: 8,
                },
            )
        }
    }

    impl Drop for Root {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.path).unwrap();
        }
    }

    fn authorized(_: SpillOwner) -> io::Result<()> {
        Ok(())
    }

    fn reserve(
        coordinator: &SpillCoordinator,
        owner: SpillOwner,
        xid: u32,
        capacity: u64,
    ) -> io::Result<SpillReservation<'_>> {
        coordinator
            .enroll(owner, authorized)?
            .reserve(xid, capacity)
    }

    #[test]
    fn growth_replaces_one_locked_claim_and_reconciles_its_high_water() {
        let root = Root::new();
        let worker = root.open(6, 6);
        let step = root.unit;
        let max = 3 * step + 1;
        let mut claim = reserve(&worker, FIRST, 7, step).unwrap();
        let inode = claim.claim_directory.metadata().unwrap().ino();
        claim.append_incremental(b"x", step, max).unwrap();
        assert_eq!(worker.observe().unwrap().live.charged_bytes, 3 * step);
        claim
            .append_incremental(&vec![1; step as usize], step, max)
            .unwrap();
        assert_eq!(claim.claim.capacity, 2 * step);
        claim
            .append_incremental(&vec![2; 2 * step as usize], step, max)
            .unwrap();
        assert_eq!(claim.claim.capacity, max);
        assert_eq!(claim.claim_directory.metadata().unwrap().ino(), inode);
        let live = worker.observe().unwrap().live;
        assert_eq!(live.reservations, 1);
        assert_eq!(live.charged_bytes, 6 * step);
        claim.truncate(1).unwrap();
        claim.append_incremental(b"y", step, max).unwrap();
        let mut bytes = Vec::new();
        claim.reader(2).unwrap().read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"xy");
        drop(claim);
        assert_eq!(worker.observe().unwrap().abandoned.charged_bytes, 6 * step);
        assert_eq!(worker.reconcile(FIRST, authorized).unwrap(), 1);
        assert_eq!(worker.observe().unwrap().abandoned, SpillUsage::default());
    }

    #[test]
    fn growth_refusal_preserves_existing_charge_and_payload() {
        let root = Root::new();
        let worker = root.open(4, 6);
        let step = root.unit;
        let mut claim = reserve(&worker, FIRST, 7, step).unwrap();
        claim.append(b"x").unwrap();
        let other = reserve(&worker, SECOND, 8, step).unwrap();
        let before = worker.observe().unwrap().live;
        let err = claim
            .append_incremental(&vec![0; step as usize], step, 2 * step)
            .unwrap_err();
        assert!(err.to_string().contains("reservation limit"));
        assert_eq!(worker.observe().unwrap().live, before);
        assert_eq!(claim.claim.capacity, step);
        assert_eq!(claim.payload.unwrap().1, 1);
        assert!(claim.append(b"x").is_err());
        drop(other);
    }

    #[cfg(target_os = "linux")]
    #[test]
    #[ignore = "requires the isolated 8 MiB tmpfs from make test-streaming-disk-race"]
    fn competing_allocator_after_sample_retains_partial_write_charge() {
        let mount = std::env::temp_dir();
        assert_eq!(mount, Path::new("/spill-budget"));
        assert!(
            fs::read_to_string("/proc/mounts")
                .unwrap()
                .lines()
                .any(|line| {
                    line.split_whitespace()
                        .skip(1)
                        .take(2)
                        .eq(["/spill-budget", "tmpfs"])
                })
        );
        let root = Root::new();
        let worker = root.open(8, 8);
        let step = root.unit;
        let mut claim = reserve(&worker, FIRST, 7, step).unwrap();
        claim.append(&vec![1; step as usize]).unwrap();
        let competitor = File::create_new(mount.join("competitor")).unwrap();
        let error = claim
            .append_with_sample(&vec![2; 2 * step as usize], step, 3 * step, |directory| {
                let sample = Space::sample(directory)?;
                assert!((5 * step..=8 << 20).contains(&sample.bytes));
                // Leave one block for a two-block append after taking the sample.
                (&competitor).write_all(&vec![0; (sample.bytes - step) as usize])?;
                assert_eq!(Space::sample(directory)?.bytes, step);
                Ok(sample)
            })
            .unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::ENOSPC));
        let usage = worker.observe().unwrap().live;
        assert_eq!(usage.allocated_bytes, 2 * step);
        assert_eq!(usage.charged_bytes, 5 * step);
        assert!(claim.reader(step).is_err());
        assert!(claim.append(b"x").is_err());
        competitor.set_len(0).unwrap();
        claim.discard().unwrap();
        assert_eq!(worker.observe().unwrap().live, SpillUsage::default());
    }

    #[test]
    fn growth_checks_pending_bytes_before_renaming() {
        let root = Root::new();
        let worker = root.open(5, 5);
        let step = root.unit;
        let mut claim = reserve(&worker, FIRST, 7, step).unwrap();
        let error = claim
            .append_with_sample(&vec![1; step as usize + 1], step, 2 * step, |_| {
                Ok(Space {
                    unit: step,
                    bytes: 3 * step,
                    inodes: 1,
                })
            })
            .unwrap_err();
        assert!(error.to_string().contains("byte headroom"));
        assert_eq!(worker.observe().unwrap().live.charged_bytes, 3 * step);
        assert!(claim.payload.is_none());
    }

    #[test]
    fn generation_enrollment_is_exclusive_even_without_transactions() {
        let root = Root::new();
        let left = root.open(6, 6);
        let right = root.open(6, 6);
        let start = std::sync::Barrier::new(2);
        let hold = std::sync::Barrier::new(2);
        let attempt = |coordinator: &SpillCoordinator| {
            start.wait();
            let generation = coordinator.enroll(FIRST, authorized);
            hold.wait();
            generation.is_ok()
        };
        std::thread::scope(|scope| {
            let a = scope.spawn(|| attempt(&left));
            let b = scope.spawn(|| attempt(&right));
            assert_ne!(a.join().unwrap(), b.join().unwrap());
        });

        let live = left.enroll(FIRST, authorized).unwrap();
        let later = SpillOwner {
            generation: 2,
            ..FIRST
        };
        let other_stream = SpillOwner {
            stream: 90,
            ..FIRST
        };
        assert!(right.enroll(later, authorized).is_err());
        assert!(right.enroll(other_stream, authorized).is_err());
        assert!(right.reconcile(FIRST, authorized).is_err());
        let observation = right.observe().unwrap();
        assert_eq!(observation.total.reservations, 0);
        assert_eq!(
            observation.generations,
            vec![SpillGenerationStatus {
                owner: FIRST,
                locked: true
            }]
        );
        let inventory = right.inventory(FIRST, authorized).unwrap();
        assert_eq!(inventory.generation, SpillGenerationState::Locked);
        assert!(inventory.claims.is_empty());
        drop(live);
        assert!(!right.observe().unwrap().generations[0].locked);
        assert_eq!(
            right.inventory(FIRST, authorized).unwrap().generation,
            SpillGenerationState::Unlocked
        );
        assert!(right.enroll(later, authorized).is_err());
        assert_eq!(right.reconcile(FIRST, authorized).unwrap(), 0);
        assert!(right.enroll(later, authorized).is_ok());
    }

    #[test]
    fn rejects_stale_enrollment_and_reconcile_without_authorization() {
        let root = Root::new();
        let coordinator = root.open(6, 12);
        let later = SpillOwner {
            generation: 2,
            ..FIRST
        };
        let deny = |owner| {
            assert_eq!(owner, FIRST);
            Err(Error::new(
                ErrorKind::PermissionDenied,
                "database fence rejected generation",
            ))
        };
        assert_eq!(
            coordinator.enroll(FIRST, deny).err().unwrap().kind(),
            ErrorKind::PermissionDenied
        );
        assert_eq!(fs::read_dir(&root.path).unwrap().count(), 0);
        let abandoned = reserve(&coordinator, FIRST, 7, 1).unwrap();
        drop(abandoned);
        assert_eq!(
            coordinator.reconcile(FIRST, deny).unwrap_err().kind(),
            ErrorKind::PermissionDenied
        );
        assert_eq!(coordinator.observe().unwrap().abandoned.reservations, 1);
        assert_eq!(coordinator.reconcile(FIRST, authorized).unwrap(), 1);
        let active = coordinator.enroll(later, authorized).unwrap();
        assert_eq!(coordinator.reconcile(FIRST, authorized).unwrap(), 0);
        assert!(active.reserve(7, 1).unwrap().discard().is_ok());
    }

    #[test]
    fn inventory_authorizes_the_exact_owner_under_lock_before_scanning() {
        let root = Root::new();
        let coordinator = root.open(6, 12);
        let invalid_owner = SpillOwner {
            generation: 0,
            ..FIRST
        };
        let unexpected_authorization = |_| panic!("invalid owner reached authorization");
        assert_eq!(
            coordinator
                .inventory(invalid_owner, unexpected_authorization)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData
        );
        let unknown = root.path.join("unknown");
        fs::write(&unknown, b"untouched").unwrap();
        let denied = coordinator.inventory(FIRST, |owner| {
            assert_eq!(owner, FIRST);
            assert_eq!(
                coordinator
                    .lock_root(libc::LOCK_EX | libc::LOCK_NB)
                    .unwrap_err()
                    .kind(),
                ErrorKind::WouldBlock
            );
            Err(Error::new(ErrorKind::PermissionDenied, "denied"))
        });
        assert_eq!(denied.unwrap_err().kind(), ErrorKind::PermissionDenied);
        assert!(coordinator.inventory(FIRST, authorized).is_err());
        assert_eq!(fs::read(&unknown).unwrap(), b"untouched");
    }

    #[test]
    fn reconcile_preflights_every_claim_and_keeps_unrelated_generations() {
        let root = Root::new();
        let external = Root::new();
        let coordinator = root.open(6, 12);
        let generation = coordinator.enroll(FIRST, authorized).unwrap();
        let first = generation.reserve(7, 1).unwrap();
        let mut second = generation.reserve(8, 1).unwrap();
        let unrelated = reserve(&coordinator, SECOND, 7, 1).unwrap();
        second.append(b"x").unwrap();
        let first_path = root.path.join(first.claim.name());
        let second_path = root.path.join(second.claim.name());
        let data = fs::read_dir(&second_path)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let hard_link = external.path.join("hardlink");
        fs::hard_link(data, &hard_link).unwrap();
        drop(generation);
        drop(first);
        drop(second);

        assert!(coordinator.reconcile(FIRST, authorized).is_err());
        assert!(first_path.exists());
        assert!(second_path.exists());
        fs::remove_file(hard_link).unwrap();
        assert_eq!(coordinator.reconcile(FIRST, authorized).unwrap(), 2);
        assert_eq!(coordinator.reconcile(FIRST, authorized).unwrap(), 0);
        assert_eq!(coordinator.observe().unwrap().live.reservations, 1);
        unrelated.discard().unwrap();
    }

    #[test]
    fn reconciliation_refuses_payloads_changed_after_preflight() {
        let root = Root::new();
        let external = Root::new();
        let coordinator = root.open(6, 6);
        let generation = coordinator.enroll(FIRST, authorized).unwrap();
        let empty = generation.reserve(7, 1).unwrap();
        let mut written = generation.reserve(8, 1).unwrap();
        written.append(b"x").unwrap();
        let original = data(&written.claim_directory, coordinator.identity.device)
            .unwrap()
            .unwrap()
            .name;
        let claims = [empty.claim, written.claim];
        drop(empty);
        drop(written);
        drop(generation);

        let lock = coordinator.lock().unwrap();
        let empty = coordinator.preflight_cleanup(claims[0]).unwrap();
        let written = coordinator.preflight_cleanup(claims[1]).unwrap();
        let original_path = root.path.join(&written.name).join(original);
        let backup_path = external.path.join("original");
        fs::rename(&original_path, &backup_path).unwrap();
        for claim in [empty, written] {
            let directory = coordinator.open_claim(&claim.name).unwrap();
            let replacement = create_data(&directory, coordinator.identity.device).unwrap();
            let replacement_path = root
                .path
                .join(&claim.name)
                .join(format!("data-{}", replacement.metadata().unwrap().ino()));
            drop(replacement);
            assert_eq!(
                coordinator
                    .clean_preflighted(claim)
                    .unwrap_err()
                    .to_string(),
                "spill payload changed before discard"
            );
            assert!(replacement_path.exists());
            fs::remove_file(replacement_path).unwrap();
        }
        fs::rename(backup_path, original_path).unwrap();
        drop(lock);

        assert_eq!(coordinator.observe().unwrap().abandoned.reservations, 2);
        assert_eq!(coordinator.reconcile(FIRST, authorized).unwrap(), 2);
        assert!(coordinator.observe().unwrap().generations.is_empty());
    }

    #[test]
    fn reconciliation_removes_the_empty_file_left_before_payload_naming() {
        let root = Root::new();
        let coordinator = root.open(3, 3);
        let claim = reserve(&coordinator, FIRST, 7, 1).unwrap();
        let pending = open_child(
            &claim.claim_directory,
            "pending",
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
        )
        .unwrap();
        drop(pending);
        drop(claim);

        assert_eq!(coordinator.observe().unwrap().abandoned.reservations, 1);
        assert_eq!(coordinator.reconcile(FIRST, authorized).unwrap(), 1);
        assert_eq!(coordinator.reconcile(FIRST, authorized).unwrap(), 0);
        assert!(coordinator.ledger().unwrap().entries.is_empty());
    }

    #[test]
    fn legacy_claims_require_reconciliation_and_their_transaction_lock() {
        let root = Root::new();
        let coordinator = root.open(3, 3);
        let claim = Claim {
            owner: FIRST,
            xid: 7,
            capacity: 1,
            charge: 3 * root.unit,
        };
        fs::DirBuilder::new()
            .mode(0o700)
            .create(root.path.join(claim.name()))
            .unwrap();
        let live = coordinator.open_claim(&claim.name()).unwrap();
        flock(&live, libc::LOCK_EX | libc::LOCK_NB).unwrap();
        assert_eq!(
            coordinator
                .enroll(SECOND, authorized)
                .err()
                .unwrap()
                .to_string(),
            "spill ledger requires policy reconciliation"
        );
        assert!(coordinator.reconcile(FIRST, authorized).is_err());
        let observation = coordinator.observe().unwrap();
        assert_eq!(observation.live.reservations, 1);
        assert!(observation.generations.is_empty());
        let inventory = coordinator.inventory(FIRST, authorized).unwrap();
        assert_eq!(inventory.generation, SpillGenerationState::Missing);
        assert_eq!(inventory.live, observation.live);
        assert_eq!(inventory.claims, observation.claims);
        drop(live);
        assert_eq!(
            coordinator.inventory(FIRST, authorized).unwrap().abandoned,
            inventory.total
        );
        assert_eq!(coordinator.reconcile(FIRST, authorized).unwrap(), 1);
        assert!(coordinator.enroll(FIRST, authorized).is_ok());
    }

    #[test]
    fn replacement_of_generation_directory_fences_existing_handles() {
        let root = Root::new();
        let external = Root::new();
        let coordinator = root.open(6, 6);
        let generation = coordinator.enroll(FIRST, authorized).unwrap();
        let mut claim = generation.reserve(7, 2).unwrap();
        claim.append(b"x").unwrap();
        let marker = root.path.join(FIRST.name());
        fs::rename(&marker, external.path.join("old")).unwrap();
        fs::DirBuilder::new().mode(0o700).create(&marker).unwrap();
        assert!(generation.reserve(8, 1).is_err());
        assert!(claim.reader(1).is_err());
        assert!(claim.append(b"y").is_err());
        assert!(claim.discard().is_err());
        drop(generation);
        assert_eq!(coordinator.reconcile(FIRST, authorized).unwrap(), 1);
    }

    #[test]
    fn abandoned_generations_block_enrollment_and_keep_filesystem_charges() {
        let root = Root::new();
        let old_worker = root.open(3, 6);
        let mut first = reserve(&old_worker, FIRST, 7, 1).unwrap();
        first.append(b"x").unwrap();
        drop(first);
        drop(old_worker);

        let worker = root.open(3, 6);
        let next = SpillOwner {
            generation: 2,
            ..FIRST
        };
        assert!(reserve(&worker, next, 8, 1).is_err());
        let second = reserve(&worker, SECOND, 8, 1).unwrap();
        let third = SpillOwner {
            subscription: 7,
            ..FIRST
        };
        assert!(reserve(&worker, third, 9, 1).is_err());
        worker.reconcile(FIRST, authorized).unwrap();
        reserve(&worker, next, 8, 1).unwrap().discard().unwrap();
        second.discard().unwrap();
    }

    #[test]
    fn observes_live_and_abandoned_usage_with_and_without_payloads() {
        let root = Root::new();
        let writer = root.open(6, 12);
        let observer = root.open(6, 12);
        let mut live = reserve(&writer, FIRST, 7, 2).unwrap();
        let old_owner = SECOND;
        let abandoned = reserve(&writer, old_owner, 8, 1).unwrap();
        let abandoned_path = root.path.join(abandoned.claim.name());
        drop(abandoned);
        live.append(b"x").unwrap();
        live.append(b"y").unwrap();
        let data = fs::read_dir(root.path.join(live.claim.name()))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .metadata()
            .unwrap();
        let allocated = data.blocks() * 512;
        let charge = 3 * root.unit;
        let before = SystemTime::now();
        let snapshot = observer.observe().unwrap();
        assert!(observer.extent_charge(0).is_err());
        assert_eq!(observer.extent_charge(2).unwrap(), live.claim.charge);
        assert_eq!(
            observer.extent_charge(root.unit + 1).unwrap(),
            4 * root.unit
        );
        assert_eq!(snapshot.filesystem, writer.identity);
        assert_eq!(snapshot.limits, writer.limits);
        assert!(snapshot.measured_at >= before);
        assert_eq!(
            snapshot.live,
            SpillUsage {
                reservations: 1,
                charged_bytes: charge.max(allocated),
                allocated_bytes: allocated,
                pending_bytes: charge.saturating_sub(allocated),
                pending_inodes: 0,
            }
        );
        assert_eq!(
            snapshot.abandoned,
            SpillUsage {
                reservations: 1,
                charged_bytes: charge,
                allocated_bytes: 0,
                pending_bytes: charge,
                pending_inodes: 1,
            }
        );
        assert_eq!(
            snapshot.total,
            SpillUsage {
                reservations: 2,
                charged_bytes: charge + charge.max(allocated),
                allocated_bytes: allocated,
                pending_bytes: charge + charge.saturating_sub(allocated),
                pending_inodes: 1,
            }
        );
        assert!(snapshot.claims.contains(&SpillClaimUsage {
            owner: FIRST,
            xid: 7,
            state: SpillClaimState::Live,
            usage: snapshot.live,
        }));
        assert!(snapshot.claims.contains(&SpillClaimUsage {
            owner: old_owner,
            xid: 8,
            state: SpillClaimState::Abandoned,
            usage: snapshot.abandoned,
        }));
        assert!(abandoned_path.exists());
        assert!(observer.reconcile(FIRST, authorized).is_err());
        live.discard().unwrap();
        observer.reconcile(old_owner, authorized).unwrap();
        assert_eq!(observer.observe().unwrap().total, SpillUsage::default());
    }

    #[test]
    fn inventory_matches_observation_for_only_the_requested_generation() {
        let root = Root::new();
        let coordinator = root.open(9, 12);
        let generation = coordinator.enroll(FIRST, authorized).unwrap();
        let mut live = generation.reserve(7, 1).unwrap();
        live.append(b"x").unwrap();
        drop(generation.reserve(8, 1).unwrap());
        let other = reserve(&coordinator, SECOND, 7, 1).unwrap();

        let mut inventory = coordinator.inventory(FIRST, authorized).unwrap();
        let aggregate = coordinator.observe().unwrap();
        assert_eq!(inventory.owner, FIRST);
        assert_eq!(inventory.generation, SpillGenerationState::Locked);
        assert_eq!(inventory.total.reservations, 2);
        assert_eq!(inventory.live.reservations, 1);
        assert_eq!(inventory.abandoned, aggregate.abandoned);
        let mut total = inventory.total;
        total
            .add(coordinator.inventory(SECOND, authorized).unwrap().total)
            .unwrap();
        assert_eq!(total, aggregate.total);
        let mut matching_claims: Vec<_> = aggregate
            .claims
            .into_iter()
            .filter(|claim| claim.owner == FIRST)
            .collect();
        matching_claims.sort_unstable_by_key(|claim| claim.xid);
        inventory.claims.sort_unstable_by_key(|claim| claim.xid);
        assert_eq!(inventory.claims, matching_claims);

        for owner in [
            SpillOwner {
                generation: 2,
                ..FIRST
            },
            SpillOwner {
                stream: 90,
                ..FIRST
            },
        ] {
            let inventory = coordinator.inventory(owner, authorized).unwrap();
            assert_eq!(inventory.generation, SpillGenerationState::Missing);
            assert_eq!(inventory.total, SpillUsage::default());
            assert!(inventory.claims.is_empty());
        }

        live.discard().unwrap();
        other.discard().unwrap();
    }

    #[test]
    fn lowered_reservation_limit_blocks_admission_but_allows_observation_and_reclaim() {
        let root = Root::new();
        let writer = root.open(12, 12);
        let generation = writer.enroll(FIRST, authorized).unwrap();
        for xid in [7, 8, 9] {
            drop(generation.reserve(xid, 1).unwrap());
        }
        drop(generation);
        let worker = root.open_with(SpillLimits {
            max_reservations: 1,
            ..writer.limits
        });

        let observation = worker.observe().unwrap();
        assert_eq!(observation.abandoned.reservations, 3);
        assert_eq!(observation.limits, writer.limits);
        assert_eq!(
            reserve(&worker, SECOND, 10, 1).err().unwrap().to_string(),
            "spill limits differ from the coordinator policy"
        );
        assert_eq!(worker.reconcile(FIRST, authorized).unwrap(), 3);
        assert_eq!(worker.observe().unwrap().abandoned.reservations, 0);
        reserve(&worker, SECOND, 10, 1).unwrap().discard().unwrap();
        assert_eq!(writer.observe().unwrap().limits, worker.limits);
    }

    #[test]
    fn concurrent_enrollment_binds_one_policy_even_without_reservations() {
        let root = Root::new();
        let left = root.open(3, 3);
        let right = root.open(3, 6);
        let gate = std::sync::Barrier::new(2);
        let attempt = |coordinator: &SpillCoordinator, owner| {
            gate.wait();
            coordinator.enroll(owner, authorized).map(|_| ())
        };
        let (left_result, right_result) = std::thread::scope(|scope| {
            let a = scope.spawn(|| attempt(&left, FIRST));
            let b = scope.spawn(|| attempt(&right, SECOND));
            (a.join().unwrap(), b.join().unwrap())
        });
        let (winner, rejected) = match (left_result, right_result) {
            (Ok(()), Err(error)) => (left.limits, error),
            (Err(error), Ok(())) => (right.limits, error),
            results => panic!("expected exactly one successful enrollment, got {results:?}"),
        };
        assert_eq!(
            rejected.to_string(),
            "spill limits differ from the coordinator policy"
        );
        let observation = root.open(3, 12).observe().unwrap();
        assert_eq!(observation.limits, winner);
        assert_eq!(observation.generations.len(), 1);
        assert_eq!(observation.total.reservations, 0);
    }

    #[test]
    fn missing_policy_blocks_new_allocations_and_leaves_claims_reconcilable() {
        let root = Root::new();
        let worker = root.open(6, 6);
        let generation = worker.enroll(FIRST, authorized).unwrap();
        let mut claim = generation.reserve(7, 1).unwrap();
        fs::remove_dir(root.path.join(worker.limits.name())).unwrap();

        assert!(generation.reserve(8, 1).is_err());
        assert!(claim.append(b"x").is_err());
        assert_eq!(worker.observe().unwrap().live.reservations, 1);
        drop(claim);
        drop(generation);
        assert_eq!(worker.reconcile(FIRST, authorized).unwrap(), 1);
        reserve(&worker, SECOND, 8, 1).unwrap().discard().unwrap();
    }

    #[test]
    fn a_live_reservation_does_not_recreate_a_missing_payload() {
        let root = Root::new();
        let writer = root.open(3, 3);
        let mut claim = reserve(&writer, FIRST, 7, 2).unwrap();
        claim.append(b"x").unwrap();
        let directory = root.path.join(claim.claim.name());
        let data = fs::read_dir(&directory)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        fs::remove_file(data).unwrap();
        assert!(claim.append(b"y").is_err());
        assert_eq!(fs::read_dir(&directory).unwrap().count(), 0);
        assert_eq!(writer.observe().unwrap().live.pending_inodes, 1);
        drop(claim);
        assert_eq!(writer.observe().unwrap().abandoned.pending_inodes, 1);
        writer.reconcile(FIRST, authorized).unwrap();
    }

    #[test]
    fn rejects_excess_writes_and_recovers_an_empty_durable_claim() {
        let root = Root::new();
        let worker = root.open(6, 6);
        let claim = reserve(&worker, FIRST, 7, 1).unwrap();
        drop(claim);
        assert!(reserve(&worker, FIRST, 7, 1).is_err());
        worker.reconcile(FIRST, authorized).unwrap();

        let mut claim = reserve(&worker, FIRST, 7, 1).unwrap();
        claim.append(b"x").unwrap();
        assert!(claim.append(b"y").is_err());
        assert!(claim.append(b"").is_err());
        assert!(worker.reconcile(FIRST, authorized).is_err());
        claim.discard().unwrap();
        reserve(&worker, FIRST, 7, 1).unwrap().discard().unwrap();
    }

    #[test]
    fn retains_reservation_between_file_unlink_and_charge_release() {
        let root = Root::new();
        let worker = root.open(3, 3);
        let mut claim = reserve(&worker, FIRST, 7, 1).unwrap();
        claim.append(b"x").unwrap();
        let directory = root.path.join(claim.claim.name());
        let data = fs::read_dir(&directory)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        drop(claim);
        fs::remove_file(data).unwrap();
        assert!(reserve(&worker, SECOND, 8, 1).is_err());
        worker.reconcile(FIRST, authorized).unwrap();
        reserve(&worker, SECOND, 8, 1).unwrap().discard().unwrap();
        assert!(!directory.exists());
    }

    #[test]
    fn rejects_symlinks_and_hardlinks_without_releasing_charge() {
        let root = Root::new();
        let worker = root.open(3, 3);
        let mut claim = reserve(&worker, FIRST, 7, 1).unwrap();
        claim.append(b"x").unwrap();
        let data = fs::read_dir(root.path.join(claim.claim.name()))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let other = Root::new();
        let linked = other.path.join("linked");
        fs::hard_link(&data, &linked).unwrap();
        assert!(claim.discard().is_err());
        assert!(worker.reconcile(FIRST, authorized).is_err());
        assert!(reserve(&worker, SECOND, 8, 1).is_err());
        assert_eq!(fs::read(&linked).unwrap(), b"x");
        fs::remove_file(&linked).unwrap();

        fs::rename(&data, &linked).unwrap();
        symlink(&linked, &data).unwrap();
        assert!(worker.observe().is_err());
        assert!(worker.reconcile(FIRST, authorized).is_err());
        assert!(data.is_symlink());
        assert_eq!(fs::read(&linked).unwrap(), b"x");
        fs::remove_file(&data).unwrap();
        worker.reconcile(FIRST, authorized).unwrap();
        reserve(&worker, SECOND, 8, 1).unwrap().discard().unwrap();
    }

    #[test]
    fn rejects_replacement_with_a_different_regular_file() {
        let root = Root::new();
        let worker = root.open(3, 3);
        let mut claim = reserve(&worker, FIRST, 7, 1).unwrap();
        claim.append(b"x").unwrap();
        let data = fs::read_dir(root.path.join(claim.claim.name()))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let other = Root::new();
        fs::rename(&data, other.path.join("original")).unwrap();
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&data)
            .unwrap();
        assert!(claim.discard().is_err());
        assert!(worker.reconcile(FIRST, authorized).is_err());
        assert!(data.exists());
    }

    #[test]
    fn live_discard_rejects_replacement_named_for_its_own_inode() {
        let root = Root::new();
        let worker = root.open(6, 6);
        let mut claim = reserve(&worker, FIRST, 7, 1).unwrap();
        claim.append(b"x").unwrap();
        let mut replacement = reserve(&worker, SECOND, 8, 1).unwrap();
        replacement.append(b"y").unwrap();
        let claim_path = root.path.join(claim.claim.name());
        let original = data(&claim.claim_directory, worker.identity.device)
            .unwrap()
            .unwrap()
            .name;
        let transplanted = data(&replacement.claim_directory, worker.identity.device)
            .unwrap()
            .unwrap()
            .name;
        let other = Root::new();
        fs::rename(claim_path.join(&original), other.path.join("original")).unwrap();
        fs::rename(
            root.path.join(replacement.claim.name()).join(&transplanted),
            claim_path.join(&transplanted),
        )
        .unwrap();

        assert_eq!(
            claim.discard().unwrap_err().to_string(),
            "spill payload changed before discard"
        );
        assert_eq!(fs::read(claim_path.join(&transplanted)).unwrap(), b"y");
        assert_eq!(
            worker.observe().unwrap().abandoned.charged_bytes,
            3 * root.unit
        );
        fs::remove_file(claim_path.join(transplanted)).unwrap();
        fs::rename(other.path.join("original"), claim_path.join(original)).unwrap();
        worker.reconcile(FIRST, authorized).unwrap();
    }

    #[test]
    fn a_replaced_root_cannot_accept_or_delete_spill() {
        let root = Root::new();
        let worker = root.open(6, 6);
        let mut claim = reserve(&worker, FIRST, 7, 1).unwrap();
        claim.append(b"x").unwrap();
        let replacement = Root::new();
        let old_path = replacement.path.join("old");
        fs::rename(&root.path, &old_path).unwrap();
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&root.path)
            .unwrap();
        assert!(claim.append(b"x").is_err());
        assert!(claim.discard().is_err());
        assert!(reserve(&worker, SECOND, 8, 1).is_err());
        assert!(worker.observe().is_err());
        assert_eq!(fs::read_dir(&root.path).unwrap().count(), 0);
        assert_eq!(fs::read_dir(old_path).unwrap().count(), 3);
    }

    #[test]
    fn checks_headroom_with_pending_reservations_and_prospective_inodes() {
        let root = Root::new();
        let limits = SpillLimits {
            subscription_bytes: 6 * root.unit,
            filesystem_bytes: 6 * root.unit,
            min_free_bytes: u64::MAX,
            min_free_inodes: 0,
            max_reservations: 2,
        };
        let worker = root.open_with(limits);
        let error = reserve(&worker, FIRST, 7, 1).err().unwrap();
        assert!(error.to_string().contains("byte headroom"));
        let worker = root.open_with(SpillLimits {
            min_free_bytes: 0,
            min_free_inodes: u64::MAX,
            ..limits
        });
        let error = reserve(&worker, FIRST, 7, 1).err().unwrap();
        assert!(error.to_string().contains("inode headroom"));

        let sample = Space {
            unit: 4096,
            bytes: 8192,
            inodes: 2,
        };
        let limits = SpillLimits {
            min_free_bytes: 4096,
            min_free_inodes: 1,
            ..limits
        };
        assert!(sample.require_headroom(limits, 4096, 1).is_ok());
        assert!(sample.require_headroom(limits, 4097, 1).is_err());
        assert!(sample.require_headroom(limits, 4096, 2).is_err());
    }

    #[test]
    fn parks_append_and_retains_charge_when_headroom_falls_after_sync() {
        let root = Root::new();
        let worker = root.open_with(SpillLimits {
            subscription_bytes: 3 * root.unit,
            filesystem_bytes: 3 * root.unit,
            min_free_bytes: 1,
            min_free_inodes: 1,
            max_reservations: 2,
        });
        for (bytes, inodes, reason) in [
            (0, u64::MAX, "byte headroom"),
            (u64::MAX, 0, "inode headroom"),
        ] {
            let mut claim = reserve(&worker, FIRST, 7, 1).unwrap();
            let samples = std::cell::Cell::new(0);
            let error = claim
                .append_with_sample(b"x", 1, 1, |_| {
                    let count = samples.get();
                    samples.set(count + 1);
                    Ok(if count == 0 {
                        Space {
                            unit: root.unit,
                            bytes: u64::MAX,
                            inodes: u64::MAX,
                        }
                    } else {
                        Space {
                            unit: root.unit,
                            bytes,
                            inodes,
                        }
                    })
                })
                .unwrap_err();
            assert!(error.to_string().contains(reason));
            assert_eq!(samples.get(), 2);
            let snapshot = worker.observe().unwrap();
            assert_eq!(snapshot.live.charged_bytes, 3 * root.unit);
            assert!(snapshot.live.allocated_bytes > 0);
            assert!(claim.append(b"").is_err());
            drop(claim);
            assert_eq!(worker.observe().unwrap().abandoned, snapshot.live);
            assert!(reserve(&worker, SECOND, 8, 1).is_err());
            worker.reconcile(FIRST, authorized).unwrap();
        }
    }

    #[test]
    fn concurrent_reservations_share_one_filesystem_budget() {
        let root = Root::new();
        let left = root.open(3, 3);
        let right = root.open(3, 3);
        let gate = std::sync::Barrier::new(2);
        let attempt = |coordinator: &SpillCoordinator, owner| {
            gate.wait();
            reserve(coordinator, owner, 7, 1).is_ok()
        };
        std::thread::scope(|scope| {
            let a = scope.spawn(|| attempt(&left, FIRST));
            let b = scope.spawn(|| attempt(&right, SECOND));
            assert_ne!(a.join().unwrap(), b.join().unwrap());
        });
    }

    #[test]
    fn managed_roots_on_one_device_race_for_one_binding() {
        let registry = Root::new();
        let left = Root::new();
        let right = Root::new();
        let left_id = SpillFilesystem::inspect(&left.path).unwrap();
        let right_id = SpillFilesystem::inspect(&right.path).unwrap();
        assert_eq!(left_id.device, right_id.device);
        assert_ne!(left_id.directory_inode, right_id.directory_inode);
        let gate = std::sync::Barrier::new(2);
        let attempt = |root: &Root| {
            gate.wait();
            root.open_managed(&registry)
        };
        let (a, b) = std::thread::scope(|scope| {
            let a = scope.spawn(|| attempt(&left));
            let b = scope.spawn(|| attempt(&right));
            (a.join().unwrap(), b.join().unwrap())
        });
        let (winner, loser, error) = match (a, b) {
            (Ok(_), Err(error)) => (&left, &right, error),
            (Err(error), Ok(_)) => (&right, &left, error),
            _ => panic!("exactly one coordinator root must open"),
        };
        assert!(error.to_string().contains("another spill root"));
        assert!(winner.open_managed(&registry).is_ok());
        assert!(loser.open_managed(&registry).is_err());
        assert_eq!(fs::read_dir(&registry.path).unwrap().count(), 1);
        assert_eq!(fs::read_dir(&loser.path).unwrap().count(), 0);
        assert!(loser.open(3, 3).require_managed().is_err());
    }

    #[test]
    fn managed_workers_share_the_registered_roots_charges() {
        let registry = Root::new();
        let root = Root::new();
        let left = root.open_managed(&registry).unwrap();
        let right = root.open_managed(&registry).unwrap();
        left.require_managed().unwrap();
        let claim = reserve(&left, FIRST, 7, 1).unwrap();
        assert_eq!(right.observe().unwrap().live.charged_bytes, 3 * root.unit);
        assert!(reserve(&right, SECOND, 7, 1).is_err());
        claim.discard().unwrap();
        assert!(reserve(&right, SECOND, 7, 1).is_ok());
    }

    #[test]
    fn dropped_cleanup_preserves_unrelated_live_claims_and_the_recorded_policy() {
        let registry = Root::new();
        let root = Root::new();
        let index = SpillFilesystem::inspect(&registry.path).unwrap();
        let data = SpillFilesystem::inspect(&root.path).unwrap();
        let limits = root.open(3, 6).limits;
        let coordinator =
            SpillCoordinator::open_managed(&registry.path, index, &root.path, data, limits)
                .unwrap();
        let mut dropped = reserve(&coordinator, FIRST, 7, 16).unwrap();
        dropped.append(b"dropped").unwrap();
        let mut live = reserve(&coordinator, SECOND, 7, 16).unwrap();
        live.append(b"live").unwrap();
        let reconcile = |owner| {
            SpillCoordinator::reconcile_dropped(
                &registry.path,
                index,
                &root.path,
                data,
                SpillLimits {
                    max_reservations: 1,
                    ..limits
                },
                owner,
            )
        };

        assert_eq!(reconcile(FIRST).unwrap_err().kind(), ErrorKind::WouldBlock);
        drop(dropped);
        assert_eq!(
            reconcile(SpillOwner {
                generation: FIRST.generation + 1,
                ..FIRST
            })
            .unwrap(),
            0
        );
        assert_eq!(coordinator.observe().unwrap().total.reservations, 2);
        assert_eq!(reconcile(FIRST).unwrap(), 1);
        assert_eq!(reconcile(FIRST).unwrap(), 0);
        let observation = coordinator.observe().unwrap();
        assert_eq!(observation.limits, limits);
        assert_eq!(observation.generations.len(), 1);
        assert_eq!(observation.generations[0].owner, SECOND);
        assert_eq!(observation.claims.len(), 1);
        assert_eq!(observation.claims[0].owner, SECOND);
        assert_eq!(observation.claims[0].state, SpillClaimState::Live);
        live.discard().unwrap();
    }

    #[test]
    fn dropped_cleanup_requires_an_existing_binding_and_pinned_directories() {
        let registry = Root::new();
        let root = Root::new();
        let other = Root::new();
        let index = SpillFilesystem::inspect(&registry.path).unwrap();
        let data = SpillFilesystem::inspect(&root.path).unwrap();
        let other_identity = SpillFilesystem::inspect(&other.path).unwrap();
        let coordinator = root.open(3, 3);
        drop(reserve(&coordinator, FIRST, 7, 1).unwrap());
        let reconcile = |index, root, data| {
            SpillCoordinator::reconcile_dropped(
                &registry.path,
                index,
                root,
                data,
                coordinator.limits,
                FIRST,
            )
        };

        assert!(reconcile(index, &root.path, data).is_err());
        assert_eq!(fs::read_dir(&registry.path).unwrap().count(), 0);
        let managed = root.open_managed(&registry).unwrap();
        assert!(reconcile(other_identity, &root.path, data).is_err());
        assert!(reconcile(index, &other.path, data).is_err());
        assert!(reconcile(index, &other.path, other_identity).is_err());
        assert_eq!(managed.observe().unwrap().abandoned.reservations, 1);
        assert_eq!(reconcile(index, &root.path, data).unwrap(), 1);
    }

    #[test]
    fn dropped_cleanup_does_not_wait_for_the_registry_or_coordinator_lock() {
        let registry = Root::new();
        let root = Root::new();
        let index = SpillFilesystem::inspect(&registry.path).unwrap();
        let coordinator = root.open_managed(&registry).unwrap();
        for path in [&registry.path, &root.path] {
            let lock = open_root(path).unwrap();
            flock(&lock, libc::LOCK_EX | libc::LOCK_NB).unwrap();
            std::thread::scope(|scope| {
                let (send, receive) = std::sync::mpsc::channel();
                let root = &root.path;
                let registry = &registry.path;
                let data = coordinator.identity;
                let limits = coordinator.limits;
                scope.spawn(move || {
                    let _ = send.send(SpillCoordinator::reconcile_dropped(
                        registry, index, root, data, limits, FIRST,
                    ));
                });
                let outcome = receive.recv_timeout(std::time::Duration::from_secs(5));
                drop(lock);
                assert_eq!(outcome.unwrap().unwrap_err().kind(), ErrorKind::WouldBlock);
            });
        }
    }

    #[test]
    fn an_inconsistent_registry_fences_open_and_live_coordinators() {
        let registry = Root::new();
        let root = Root::new();
        let other = Root::new();
        let coordinator = root.open_managed(&registry).unwrap();
        let duplicate = registry.path.join(SpillRootRegistry::name(
            SpillFilesystem::inspect(&other.path).unwrap(),
        ));
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&duplicate)
            .unwrap();
        assert!(root.open_managed(&registry).is_err());
        assert!(coordinator.observe().is_err());
        fs::remove_dir(duplicate).unwrap();
        assert!(coordinator.observe().is_ok());

        let binding = registry
            .path
            .join(SpillRootRegistry::name(coordinator.identity));
        fs::remove_dir(&binding).unwrap();
        fs::write(&binding, b"unsafe record").unwrap();
        assert!(root.open_managed(&registry).is_err());
        assert!(coordinator.observe().is_err());
        fs::remove_file(binding).unwrap();
        assert!(coordinator.observe().is_err());
    }

    #[test]
    fn managed_open_and_existing_handles_reject_a_replaced_registry() {
        let registry = Root::new();
        let replacement = Root::new();
        let root = Root::new();
        let coordinator = root.open_managed(&registry).unwrap();
        let registry_identity = SpillFilesystem::inspect(&registry.path).unwrap();
        let moved = replacement.path.join("original");
        fs::rename(&registry.path, moved).unwrap();
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&registry.path)
            .unwrap();
        assert!(coordinator.observe().is_err());
        assert!(
            SpillCoordinator::open_managed(
                &registry.path,
                registry_identity,
                &root.path,
                coordinator.identity,
                coordinator.limits,
            )
            .is_err()
        );
        assert_eq!(fs::read_dir(&registry.path).unwrap().count(), 0);
    }
}
