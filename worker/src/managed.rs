//! Destination transactions owned by a managed worker generation.
use crate::direct_spill_reservation::{
    SpillCoordinator, SpillGeneration, SpillOwner, SpillOwnerInventory,
};
use crate::wire::{Client, Error, TlsConfig, address_is_loopback};
use std::collections::BTreeSet;

/// Managed direct CDC cannot advance past a transaction outside its bounds.
pub const NATIVE_BUFFER_LIMIT_EXIT: i32 = 75;

/// SQL scalar subquery for the provider that owns the installed control schema.
/// With trusted installation the customer can own the extension itself. Only
/// the namespace recorded as an extension member identifies the runtime owner.
pub const NATIVE_CONTROL_OWNER: &str = "(SELECT ns.nspowner
    FROM pg_catalog.pg_namespace ns
    JOIN pg_catalog.pg_roles owner ON owner.oid=ns.nspowner AND owner.rolsuper
    JOIN pg_catalog.pg_depend d ON d.classid='pg_catalog.pg_namespace'::regclass
        AND d.objid=ns.oid AND d.objsubid=0 AND d.deptype='e'
    JOIN pg_catalog.pg_extension e ON d.refclassid='pg_catalog.pg_extension'::regclass
        AND d.refobjid=e.oid AND d.refobjsubid=0
    WHERE ns.nspname='lake_replication' AND e.extname='lake_replication')";

pub type Rows = Vec<Vec<Option<String>>>;

/// Dedicated local destination connection for authenticated spill ownership.
/// A worker login enrolls its current generation and reconciles predecessors.
/// An administrator login can reconcile obsolete generations directly.
pub struct NativeSpillControl {
    client: Client,
}

impl NativeSpillControl {
    pub fn connect(
        address: &str,
        user: &str,
        database: &str,
        password: Option<&str>,
        tls: Option<&TlsConfig>,
    ) -> Result<Self, Error> {
        if !address_is_loopback(address) {
            return Err(Error::Protocol(
                "native spill control requires a loopback database connection".into(),
            ));
        }
        Ok(Self {
            client: Client::connect_named_secure(
                address,
                user,
                database,
                false,
                "lake_replication_native_spill",
                password,
                tls,
            )?,
        })
    }

    pub fn enroll<'a>(
        &mut self,
        coordinator: &'a SpillCoordinator,
        subscription: i64,
        generation: i64,
    ) -> Result<SpillGeneration<'a>, Error> {
        self.with_owner("native_spill_owner", subscription, generation, |owner| {
            coordinator.enroll(owner, |_| Ok(()))
        })
    }

    /// Read current charges under the same worker fence used for enrollment.
    pub fn current_inventory(
        &mut self,
        coordinator: &SpillCoordinator,
        subscription: i64,
        generation: i64,
    ) -> Result<SpillOwnerInventory, Error> {
        self.with_owner("native_spill_owner", subscription, generation, |owner| {
            coordinator.inventory(owner, |_| Ok(()))
        })
    }

    /// Inspect retired charges without mutating files. Reconciliation must
    /// authenticate again because this observation expires at commit.
    pub fn obsolete_inventory(
        &mut self,
        coordinator: &SpillCoordinator,
        subscription: i64,
        generation: i64,
    ) -> Result<SpillOwnerInventory, Error> {
        self.with_owner(
            "native_spill_obsolete_owner",
            subscription,
            generation,
            |owner| coordinator.inventory(owner, |_| Ok(())),
        )
    }

    pub fn reconcile(
        &mut self,
        coordinator: &SpillCoordinator,
        subscription: i64,
        generation: i64,
    ) -> Result<usize, Error> {
        self.with_owner(
            "native_spill_obsolete_owner",
            subscription,
            generation,
            |owner| coordinator.reconcile(owner, |_| Ok(())),
        )
    }

    /// Reclaim obsolete spill belonging to this worker's current stream.
    pub fn reconcile_predecessors(
        &mut self,
        coordinator: &SpillCoordinator,
        subscription: i64,
        generation: i64,
    ) -> Result<usize, Error> {
        coordinator.require_managed()?;
        let current = self
            .current_inventory(coordinator, subscription, generation)?
            .owner;
        let observation = coordinator.observe()?;
        let predecessors: BTreeSet<_> = observation
            .generations
            .into_iter()
            .map(|entry| entry.owner)
            .chain(observation.claims.into_iter().map(|entry| entry.owner))
            .filter(|owner| {
                owner.generation < generation
                    && SpillOwner {
                        generation,
                        ..*owner
                    } == current
            })
            .map(|owner| owner.generation)
            .collect();

        let mut count = 0;
        for predecessor in predecessors {
            let expected = SpillOwner {
                generation: predecessor,
                ..current
            };
            count += self.with_owner_lookup(
                "stream_predecessor",
                &format!(
                    "lake_direct_{subscription}.stream_predecessor({generation},{predecessor})"
                ),
                subscription,
                predecessor,
                |owner| {
                    if owner != expected {
                        return Err(std::io::Error::other(
                            "native spill predecessor identity changed",
                        ));
                    }
                    coordinator.reconcile(owner, |_| Ok(()))
                },
            )?;
        }
        Ok(count)
    }

    fn with_owner<T>(
        &mut self,
        lookup: &'static str,
        subscription: i64,
        generation: i64,
        apply: impl FnOnce(SpillOwner) -> std::io::Result<T>,
    ) -> Result<T, Error> {
        self.with_owner_lookup(
            lookup,
            &format!("lake_replication.{lookup}({subscription},{generation})"),
            subscription,
            generation,
            apply,
        )
    }

    fn with_owner_lookup<T>(
        &mut self,
        operation: &'static str,
        lookup: &str,
        subscription: i64,
        generation: i64,
        apply: impl FnOnce(SpillOwner) -> std::io::Result<T>,
    ) -> Result<T, Error> {
        if subscription <= 0 || generation <= 0 {
            return Err(Error::Protocol(
                "invalid native spill generation request".into(),
            ));
        }
        let rows = match self.client.simple_query_named(
            operation,
            &format!(
                "BEGIN ISOLATION LEVEL READ COMMITTED; SELECT system_identifier,database_oid,subscription_id,replace(stream_id::text,'-',''),generation FROM {lookup}"
            ),
        ) {
            Ok(rows) => rows,
            Err(error @ Error::Server(_)) => {
                self.rollback();
                return Err(error);
            }
            Err(error) => {
                self.client.abort();
                return Err(error);
            }
        };
        // The SQL lookup already verified the exact owner. Keep its row locks
        // while the coordinator acquires its lock and changes the filesystem.
        let result = parse_spill_owner(&rows, subscription, generation)
            .and_then(|owner| apply(owner).map_err(Error::from));
        match result {
            Err(error) => {
                self.rollback();
                Err(error)
            }
            Ok(value) => {
                if let Err(error) = self.client.simple_query_named(operation, "COMMIT") {
                    self.client.abort();
                    return Err(error);
                }
                Ok(value)
            }
        }
    }

    fn rollback(&mut self) {
        if self.client.simple_query("ROLLBACK").is_err() {
            self.client.abort();
        }
    }
}

pub fn parse_spill_owner(
    rows: &Rows,
    subscription: i64,
    generation: i64,
) -> Result<SpillOwner, Error> {
    let invalid = || Error::Protocol("invalid native spill owner returned by PostgreSQL".into());
    let [row] = rows.as_slice() else {
        return Err(invalid());
    };
    let [
        Some(system),
        Some(database),
        Some(sub),
        Some(stream),
        Some(actual_generation),
    ] = row.as_slice()
    else {
        return Err(invalid());
    };
    // PostgreSQL exposes the system identifier through a signed bigint.
    let system = system
        .parse::<u64>()
        .or_else(|_| system.parse::<i64>().map(|signed| signed as u64))
        .map_err(|_| invalid())?;
    let owner = SpillOwner {
        system,
        database: database.parse().map_err(|_| invalid())?,
        subscription: sub.parse().map_err(|_| invalid())?,
        stream: u128::from_str_radix(stream, 16).map_err(|_| invalid())?,
        generation: actual_generation.parse().map_err(|_| invalid())?,
    };
    if stream.len() != 32
        || !owner.valid()
        || owner.subscription != subscription
        || owner.generation != generation
    {
        return Err(invalid());
    }
    Ok(owner)
}

/// Only for a single autocommit native control statement. A concurrent
/// launcher or journal worker can briefly pin the same source row. Retry
/// only a confirmed lock refusal, on the same supervisor connection.
pub fn native_control_query(client: &mut Client, sql: &str) -> Result<Rows, Error> {
    control_query_with_delays(client, sql, [25, 50, 100, 200, 400, 800].into_iter())
}

/// Activation holds the registration row exclusively through the Iceberg
/// write and exact comparison. Allow the initializer's 180s statement budget
/// for that fence to clear, including rollback after a lost child.
pub fn native_bootstrap_query(client: &mut Client, sql: &str) -> Result<Rows, Error> {
    control_query_with_delays(
        client,
        sql,
        [25, 50, 100, 200]
            .into_iter()
            .chain(std::iter::repeat_n(500, 360)),
    )
}

fn control_query_with_delays(
    client: &mut Client,
    sql: &str,
    mut delays: impl Iterator<Item = u64>,
) -> Result<Rows, Error> {
    loop {
        match client.simple_query(sql) {
            Err(error @ Error::Server(_))
                if client.idle_after_error() && client.last_query_sqlstate() == Some("55P03") =>
            {
                let Some(ms) = delays.next() else {
                    return Err(error);
                };
                std::thread::sleep(std::time::Duration::from_millis(ms));
            }
            result => return result,
        }
    }
}

pub struct ManagedClient {
    client: Client,
    subscription: i64,
    generation: i64,
    poisoned: bool,
    trace_phases: bool,
}

impl ManagedClient {
    pub fn connect(
        address: &str,
        user: &str,
        database: &str,
        password: Option<&str>,
        tls: Option<&TlsConfig>,
        subscription: i64,
        generation: i64,
    ) -> Result<Self, Error> {
        if subscription <= 0 || generation < 0 {
            return Err(Error::Protocol("invalid managed worker identity".into()));
        }
        let mut client = Client::connect_named_secure(
            address,
            user,
            database,
            false,
            &format!("lake_replication_worker/{subscription}/{generation}"),
            password,
            tls,
        )?;
        // Journal feedback relies on the destination commit being locally
        // durable. Preserve synchronous standby policies selected by the DBA.
        client.simple_query(&format!(
            "SET client_connection_check_interval='100ms';
             SET lake_replication.worker_generation='{generation}';
             SET lake_replication.worker_subscription='{subscription}';
             SELECT pg_catalog.set_config('synchronous_commit','on',false)
             WHERE pg_catalog.current_setting('synchronous_commit')='off'"
        ))?;
        Ok(Self {
            client,
            subscription,
            generation,
            poisoned: false,
            trace_phases: std::env::var("LAKE_TRACE_TRANSACTIONS").as_deref() == Ok("1")
                && std::env::var("LAKE_TRACE_TRANSACTION_PHASES").as_deref() == Ok("1"),
        })
    }

    fn fence(&self) -> String {
        if self.generation == 0 {
            return String::new();
        }
        format!(
            "DO $lake_worker$ BEGIN PERFORM lake_replication.assert_worker({},{}); END $lake_worker$; ",
            self.subscription, self.generation
        )
    }

    fn transaction(
        &mut self,
        operation: &'static str,
        before_fence: &str,
        sql: &str,
    ) -> Result<Rows, Error> {
        if self.poisoned {
            return Err(Error::Protocol(
                "managed connection is unusable; reconnect required".into(),
            ));
        }
        let result = if self.trace_phases {
            self.phased_transaction(operation, before_fence, sql)
        } else {
            self.client.simple_query_named(
                operation,
                &format!("BEGIN; {before_fence}{}{sql}; COMMIT", self.fence()),
            )
        };
        match &result {
            Err(Error::Server(_)) => {
                // Server errors were drained through ReadyForQuery. Only that
                // synchronized connection can safely receive a rollback.
                if self.client.simple_query("ROLLBACK").is_err() {
                    self.poisoned = true;
                    self.client.abort();
                }
            }
            Err(_) => {
                self.poisoned = true;
                self.client.abort();
            }
            Ok(_) => {}
        }
        result
    }

    // Diagnostic only: extra round trips perturb timings. Retain the same
    // transaction and generation/admission fences; publish nothing before COMMIT.
    fn phased_transaction(
        &mut self,
        operation: &'static str,
        before_fence: &str,
        sql: &str,
    ) -> Result<Rows, Error> {
        self.client
            .simple_query_phase(operation, "begin", "BEGIN")?;
        let mut rows = Vec::new();
        if !before_fence.is_empty() {
            rows.extend(
                self.client
                    .simple_query_phase(operation, "admission", before_fence)?,
            );
        }
        let fence = self.fence();
        if !fence.is_empty() {
            rows.extend(self.client.simple_query_phase(operation, "fence", &fence)?);
        }
        rows.extend(
            self.client
                .simple_query_phase(operation, "statement", sql)?,
        );
        rows.extend(
            self.client
                .simple_query_phase(operation, "commit", "COMMIT")?,
        );
        Ok(rows)
    }

    pub fn simple_query(&mut self, sql: &str) -> Result<Rows, Error> {
        self.transaction("managed", "", sql)
    }

    pub fn simple_query_named(
        &mut self,
        operation: &'static str,
        sql: &str,
    ) -> Result<Rows, Error> {
        self.transaction(operation, "", sql)
    }

    pub fn staging_query(&mut self, sql: &str) -> Result<Rows, Error> {
        // Wait for the instance permit before taking the generation fence.
        // Stop can cancel this waiter without waiting for its config-row lock.
        self.transaction(
            "stage",
            "SET LOCAL lock_timeout='10s'; SELECT lake_replication.admit_staging(); ",
            sql,
        )
    }

    pub fn initial_copy_lease(&mut self) -> Result<Rows, Error> {
        // Wait before the generation fence. Session admission survives COMMIT,
        // so a failure after acquisition must close the session, not reuse it.
        let result = self.transaction(
            "initial_copy_lease",
            "SELECT lake_replication.admit_initial_copy(); ",
            "SELECT 1",
        );
        if result.is_err() {
            self.poisoned = true;
            self.client.abort();
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::direct_spill::Spill;
    use crate::direct_spill_reservation::{SpillFilesystem, SpillLimits};
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::os::unix::fs::DirBuilderExt;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::thread;
    use std::time::Duration;

    fn message(stream: &mut TcpStream, tag: u8, body: &[u8]) {
        stream.write_all(&[tag]).unwrap();
        stream
            .write_all(&((body.len() + 4) as u32).to_be_bytes())
            .unwrap();
        stream.write_all(body).unwrap();
    }
    fn packet(stream: &mut TcpStream) -> Vec<u8> {
        let mut length = [0; 4];
        stream.read_exact(&mut length).unwrap();
        let mut body = vec![0; u32::from_be_bytes(length) as usize - 4];
        stream.read_exact(&mut body).unwrap();
        body
    }
    fn query(stream: &mut TcpStream) -> String {
        let mut tag = [0];
        stream.read_exact(&mut tag).unwrap();
        assert_eq!(tag[0], b'Q');
        let mut body = packet(stream);
        assert_eq!(body.pop(), Some(0));
        String::from_utf8(body).unwrap()
    }
    fn authenticate(stream: &mut TcpStream) {
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        packet(stream);
        message(stream, b'R', &0u32.to_be_bytes());
        message(stream, b'Z', b"I");
    }
    fn handshake(stream: &mut TcpStream) {
        authenticate(stream);
        let setup = query(stream);
        assert!(setup.contains("pg_catalog.set_config('synchronous_commit','on',false)"));
        assert!(setup.contains("WHERE pg_catalog.current_setting('synchronous_commit')='off'"));
        message(stream, b'C', b"SET\0");
        message(stream, b'Z', b"I");
    }

    struct SpillRoot(PathBuf);

    impl SpillRoot {
        fn new() -> Self {
            static SERIAL: AtomicU64 = AtomicU64::new(0);
            let path = std::env::temp_dir().join(format!(
                "native-spill-control-{}-{}",
                std::process::id(),
                SERIAL.fetch_add(1, Ordering::Relaxed),
            ));
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(&path)
                .unwrap();
            Self(path)
        }

        fn coordinator(&self) -> SpillCoordinator {
            SpillCoordinator::open(
                &self.0,
                SpillFilesystem::inspect(&self.0).unwrap(),
                Self::limits(),
            )
            .unwrap()
        }

        fn managed_coordinator(&self, registry: &Self) -> SpillCoordinator {
            SpillCoordinator::open_managed(
                &registry.0,
                SpillFilesystem::inspect(&registry.0).unwrap(),
                &self.0,
                SpillFilesystem::inspect(&self.0).unwrap(),
                Self::limits(),
            )
            .unwrap()
        }

        fn limits() -> SpillLimits {
            SpillLimits {
                subscription_bytes: 1 << 20,
                filesystem_bytes: 1 << 20,
                min_free_bytes: 0,
                min_free_inodes: 0,
                max_reservations: 4,
            }
        }
    }

    impl Drop for SpillRoot {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.0).unwrap();
        }
    }

    const STREAM: &str = "10000000000000000000000000000005";
    const PREDECESSOR: SpillOwner = SpillOwner {
        system: u64::MAX,
        database: 4,
        subscription: 8,
        stream: 0x10000000000000000000000000000005,
        generation: 1,
    };

    fn spill_owner_row(stream: &mut TcpStream, generation: &str) {
        spill_owner_row_for_stream(stream, generation, STREAM);
    }

    fn spill_owner_row_for_stream(stream: &mut TcpStream, generation: &str, stream_id: &str) {
        let mut body = 5u16.to_be_bytes().to_vec();
        for value in ["-1", "4", "8", stream_id, generation] {
            body.extend_from_slice(&(value.len() as u32).to_be_bytes());
            body.extend_from_slice(value.as_bytes());
        }
        message(stream, b'D', &body);
        message(stream, b'C', b"SELECT 1\0");
        message(stream, b'Z', b"T");
    }

    #[test]
    fn native_spill_reconciles_empty_predecessors_and_generationless_claims() {
        let root = SpillRoot::new();
        let registry = SpillRoot::new();
        let coordinator = root.managed_coordinator(&registry);
        let observer = root.managed_coordinator(&registry);
        let older = SpillOwner {
            generation: 2,
            ..PREDECESSOR
        };
        let generation = coordinator.enroll(older, |_| Ok(())).unwrap();
        drop(generation.reserve(12, 4096).unwrap());
        drop(generation);
        let owner_directory = |generation| {
            root.0
                .join(format!("owner-{}-4-8-{STREAM}-{generation}", u64::MAX))
        };
        std::fs::remove_dir(owner_directory(2)).unwrap();
        for generation in [1, 3, 4] {
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(owner_directory(generation))
                .unwrap();
        }
        let unrelated = SpillOwner {
            subscription: 9,
            ..PREDECESSOR
        };
        let _unrelated = coordinator.enroll(unrelated, |_| Ok(())).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            authenticate(&mut stream);
            assert!(query(&mut stream).ends_with("lake_replication.native_spill_owner(8,3)"));
            spill_owner_row(&mut stream, "3");
            assert_eq!(query(&mut stream), "COMMIT");
            message(&mut stream, b'Z', b"I");

            for predecessor in [1, 2] {
                let lookup = query(&mut stream);
                assert!(lookup.starts_with("BEGIN ISOLATION LEVEL READ COMMITTED; SELECT "));
                assert!(lookup.ends_with(&format!(
                    "lake_direct_8.stream_predecessor(3,{predecessor})"
                )));
                spill_owner_row(&mut stream, &predecessor.to_string());
                assert_eq!(query(&mut stream), "COMMIT");
                let observation = observer.observe().unwrap();
                assert!(
                    !observation
                        .generations
                        .iter()
                        .any(|entry| entry.owner == PREDECESSOR)
                );
                assert_eq!(observation.claims.len(), usize::from(predecessor == 1));
                message(&mut stream, b'Z', b"I");
            }
        });
        let mut control =
            NativeSpillControl::connect(&address, "worker", "db", None, None).unwrap();
        assert_eq!(
            control.reconcile_predecessors(&coordinator, 8, 3).unwrap(),
            1
        );
        server.join().unwrap();
        assert!(owner_directory(3).is_dir());
        assert!(owner_directory(4).is_dir());
        let observation = coordinator.observe().unwrap();
        assert!(
            observation
                .generations
                .iter()
                .any(|entry| entry.owner == unrelated && entry.locked)
        );
    }

    #[test]
    fn native_spill_predecessor_reconciliation_requires_managed_root_exact_owner_and_lock() {
        let root = SpillRoot::new();
        let registry = SpillRoot::new();
        let unbound = root.coordinator();
        let coordinator = root.managed_coordinator(&registry);
        let live = coordinator.enroll(PREDECESSOR, |_| Ok(())).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            authenticate(&mut stream);
            for stream_id in ["10000000000000000000000000000006", STREAM] {
                assert!(query(&mut stream).ends_with("lake_replication.native_spill_owner(8,2)"));
                spill_owner_row(&mut stream, "2");
                assert_eq!(query(&mut stream), "COMMIT");
                message(&mut stream, b'Z', b"I");
                assert!(query(&mut stream).ends_with("lake_direct_8.stream_predecessor(2,1)"));
                spill_owner_row_for_stream(&mut stream, "1", stream_id);
                assert_eq!(query(&mut stream), "ROLLBACK");
                message(&mut stream, b'Z', b"I");
            }
        });
        let mut control =
            NativeSpillControl::connect(&address, "worker", "db", None, None).unwrap();
        assert!(
            control
                .reconcile_predecessors(&unbound, 8, 2)
                .unwrap_err()
                .to_string()
                .contains("registered coordinator root")
        );
        assert!(
            control
                .reconcile_predecessors(&coordinator, 8, 2)
                .unwrap_err()
                .to_string()
                .contains("predecessor identity changed")
        );
        assert!(matches!(control.reconcile_predecessors(&coordinator, 8, 2),
            Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::WouldBlock));
        server.join().unwrap();
        drop(live);
        assert_eq!(coordinator.observe().unwrap().generations.len(), 1);
    }

    #[test]
    fn native_spill_enrollment_and_reconciliation_hold_the_database_transaction() {
        let root = SpillRoot::new();
        let coordinator = root.coordinator();
        let observer = root.coordinator();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            authenticate(&mut stream);
            let lookup = query(&mut stream);
            assert!(lookup.starts_with("BEGIN ISOLATION LEVEL READ COMMITTED; SELECT "));
            assert!(lookup.ends_with("lake_replication.native_spill_owner(8,1)"));
            spill_owner_row(&mut stream, "1");
            assert_eq!(query(&mut stream), "COMMIT");
            let observation = observer.observe().unwrap();
            assert_eq!(observation.generations.len(), 1);
            assert!(observation.generations[0].locked);
            assert_eq!(observation.generations[0].owner.system, u64::MAX);
            message(&mut stream, b'C', b"COMMIT\0");
            message(&mut stream, b'Z', b"I");

            assert!(query(&mut stream).ends_with("lake_replication.native_spill_owner(8,1)"));
            spill_owner_row(&mut stream, "1");
            assert_eq!(query(&mut stream), "COMMIT");
            assert_eq!(observer.observe().unwrap().claims.len(), 1);
            message(&mut stream, b'C', b"COMMIT\0");
            message(&mut stream, b'Z', b"I");

            let (mut stream, _) = listener.accept().unwrap();
            authenticate(&mut stream);
            let lookup = query(&mut stream);
            assert!(lookup.starts_with("BEGIN ISOLATION LEVEL READ COMMITTED; SELECT "));
            assert!(lookup.ends_with("lake_replication.native_spill_obsolete_owner(8,1)"));
            spill_owner_row(&mut stream, "1");
            assert_eq!(query(&mut stream), "COMMIT");
            assert_eq!(observer.observe().unwrap().claims.len(), 1);
            message(&mut stream, b'C', b"COMMIT\0");
            message(&mut stream, b'Z', b"I");
            assert!(
                query(&mut stream).ends_with("lake_replication.native_spill_obsolete_owner(8,1)")
            );
            spill_owner_row(&mut stream, "1");
            assert_eq!(query(&mut stream), "COMMIT");
            let observation = observer.observe().unwrap();
            assert!(observation.generations.is_empty());
            assert!(observation.claims.is_empty());
            message(&mut stream, b'C', b"COMMIT\0");
            message(&mut stream, b'Z', b"I");
        });

        let mut worker = NativeSpillControl::connect(&address, "worker", "db", None, None).unwrap();
        let generation = worker.enroll(&coordinator, 8, 1).unwrap();
        let mut store = Spill::with_reservations(generation, 4096, 8192, 2, 4096).unwrap();
        store.start(12).unwrap();
        assert!(coordinator.observe().unwrap().claims.is_empty());
        store.append(12, "[1]", 1).unwrap();
        let current = worker.current_inventory(&coordinator, 8, 1).unwrap();
        assert_eq!(current.claims[0].xid, 12);
        assert_eq!(current.live, current.total);
        drop(store);
        let mut admin = NativeSpillControl::connect(&address, "admin", "db", None, None).unwrap();
        let retired = admin.obsolete_inventory(&coordinator, 8, 1).unwrap();
        assert_eq!(retired.owner, current.owner);
        assert_eq!(retired.abandoned, current.total);
        assert_eq!(admin.reconcile(&coordinator, 8, 1).unwrap(), 1);
        server.join().unwrap();
    }

    #[test]
    fn native_spill_refuses_denials_mismatched_owners_and_unconfirmed_commit() {
        let root = SpillRoot::new();
        let coordinator = root.coordinator();
        let observer = root.coordinator();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            authenticate(&mut stream);
            for reply in [None, Some("2")] {
                assert!(query(&mut stream).ends_with("lake_replication.native_spill_owner(8,1)"));
                if let Some(generation) = reply {
                    spill_owner_row(&mut stream, generation);
                } else {
                    message(&mut stream, b'E', b"SERROR\0C42501\0Mdenied\0\0");
                    message(&mut stream, b'Z', b"E");
                }
                assert_eq!(query(&mut stream), "ROLLBACK");
                assert!(observer.observe().unwrap().generations.is_empty());
                message(&mut stream, b'C', b"ROLLBACK\0");
                message(&mut stream, b'Z', b"I");
            }
            assert!(query(&mut stream).ends_with("lake_replication.native_spill_owner(8,1)"));
            spill_owner_row(&mut stream, "1");
            assert_eq!(query(&mut stream), "COMMIT");
        });
        let mut worker = NativeSpillControl::connect(&address, "worker", "db", None, None).unwrap();
        assert!(matches!(
            worker.enroll(&coordinator, 8, 1),
            Err(Error::Server(_))
        ));
        assert!(matches!(
            worker.enroll(&coordinator, 8, 1),
            Err(Error::Protocol(_))
        ));
        assert!(worker.enroll(&coordinator, 8, 1).is_err());
        let observation = coordinator.observe().unwrap();
        assert_eq!(observation.generations.len(), 1);
        assert!(!observation.generations[0].locked);
        assert!(observation.claims.is_empty());
        server.join().unwrap();
    }
    #[test]
    fn native_control_retries_only_an_idle_lock_refusal() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            handshake(&mut stream);
            assert_eq!(query(&mut stream), "SELECT control()");
            message(&mut stream, b'E', b"SERROR\0C55P03\0Mbusy\0\0");
            message(&mut stream, b'Z', b"I");
            assert_eq!(query(&mut stream), "SELECT control()");
            message(&mut stream, b'C', b"SELECT 0\0");
            message(&mut stream, b'Z', b"I");
            assert_eq!(query(&mut stream), "SELECT denied()");
            message(&mut stream, b'E', b"SERROR\0C42501\0Mspoof C=55P03\0\0");
            message(&mut stream, b'Z', b"I");
            assert_eq!(query(&mut stream), "SELECT aborted()");
            message(&mut stream, b'E', b"SERROR\0C55P03\0Mbusy\0\0");
            message(&mut stream, b'Z', b"E");
            let mut byte = [0];
            assert_eq!(stream.read(&mut byte).unwrap(), 0);
        });
        let mut client =
            ManagedClient::connect(&address, "postgres", "analytics", None, None, 1, 1)
                .unwrap()
                .client;
        native_control_query(&mut client, "SELECT control()").unwrap();
        for sql in ["SELECT denied()", "SELECT aborted()"] {
            assert!(matches!(
                native_control_query(&mut client, sql),
                Err(Error::Server(_))
            ));
        }
        client.abort();
        server.join().unwrap();
    }

    #[test]
    fn server_error_rolls_back_before_reusing_a_synchronized_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            handshake(&mut stream);
            query(&mut stream);
            message(&mut stream, b'E', b"SERROR\0C55000\0Mstopped worker\0\0");
            message(&mut stream, b'Z', b"E");
            assert_eq!(query(&mut stream), "ROLLBACK");
            message(&mut stream, b'C', b"ROLLBACK\0");
            message(&mut stream, b'Z', b"I");
            query(&mut stream);
            message(&mut stream, b'D', b"\0\x01\0\0\0\x012");
            message(&mut stream, b'C', b"SELECT 1\0");
            message(&mut stream, b'Z', b"I");
        });
        let mut client =
            ManagedClient::connect(&address, "postgres", "analytics", None, None, 1, 1).unwrap();
        assert!(matches!(
            client.simple_query("SELECT 1"),
            Err(Error::Server(_))
        ));
        assert_eq!(
            client.simple_query("SELECT 2").unwrap()[0][0].as_deref(),
            Some("2")
        );
        server.join().unwrap();
    }
    #[test]
    fn protocol_failure_closes_the_socket_and_forbids_rollback_or_reuse() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            handshake(&mut stream);
            query(&mut stream);
            message(&mut stream, b'?', b"");
            let mut byte = [0];
            assert_eq!(stream.read(&mut byte).unwrap(), 0);
        });
        let mut client =
            ManagedClient::connect(&address, "postgres", "analytics", None, None, 1, 1).unwrap();
        assert!(matches!(
            client.simple_query("SELECT 1"),
            Err(Error::Protocol(_))
        ));
        assert!(
            matches!(client.simple_query("SELECT 2"),Err(Error::Protocol(message)) if message.contains("unusable"))
        );
        server.join().unwrap();
    }

    #[test]
    fn failed_generation_fence_after_session_admission_closes_the_session() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            handshake(&mut stream);
            let request = query(&mut stream);
            assert!(
                request.find("admit_initial_copy()").unwrap()
                    < request.find("assert_worker(").unwrap()
            );
            message(&mut stream, b'E', b"SERROR\0C55000\0Mstopped worker\0\0");
            message(&mut stream, b'Z', b"E");
            assert_eq!(query(&mut stream), "ROLLBACK");
            message(&mut stream, b'C', b"ROLLBACK\0");
            message(&mut stream, b'Z', b"I");
            // ROLLBACK alone would retain an acquired session lease.
            let mut byte = [0];
            assert_eq!(stream.read(&mut byte).unwrap(), 0);
        });
        let mut client =
            ManagedClient::connect(&address, "postgres", "analytics", None, None, 1, 1).unwrap();
        assert!(matches!(client.initial_copy_lease(), Err(Error::Server(_))));
        assert!(matches!(
            client.simple_query("SELECT 1"),
            Err(Error::Protocol(_))
        ));
        server.join().unwrap();
    }

    #[test]
    fn phase_diagnostic_does_not_return_rows_before_commit_succeeds() {
        for failure in ["none", "server", "protocol"] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap().to_string();
            let server = thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                handshake(&mut stream);
                assert_eq!(query(&mut stream), "BEGIN");
                message(&mut stream, b'Z', b"T");
                assert!(query(&mut stream).contains("assert_worker(1,1)"));
                message(&mut stream, b'Z', b"T");
                assert_eq!(query(&mut stream), "SELECT 7");
                message(&mut stream, b'D', b"\0\x01\0\0\0\x017");
                message(&mut stream, b'Z', b"T");
                assert_eq!(query(&mut stream), "COMMIT");
                match failure {
                    "none" => message(&mut stream, b'Z', b"I"),
                    "server" => {
                        message(&mut stream, b'E', b"SERROR\0C55000\0Mcommit failed\0\0");
                        message(&mut stream, b'Z', b"E");
                        assert_eq!(query(&mut stream), "ROLLBACK");
                        message(&mut stream, b'Z', b"I");
                    }
                    _ => {
                        message(&mut stream, b'?', b"");
                        assert_eq!(stream.read(&mut [0]).unwrap(), 0);
                    }
                }
            });
            let mut client =
                ManagedClient::connect(&address, "postgres", "analytics", None, None, 1, 1)
                    .unwrap();
            client.trace_phases = true;
            let result = client.simple_query_named("publish_batch", "SELECT 7");
            match failure {
                "none" => assert_eq!(result.unwrap()[0][0].as_deref(), Some("7")),
                "server" => assert!(matches!(result, Err(Error::Server(_)))),
                _ => {
                    assert!(matches!(result, Err(Error::Protocol(_))));
                    assert!(matches!(
                        client.simple_query("SELECT 8"),
                        Err(Error::Protocol(_))
                    ));
                }
            }
            server.join().unwrap();
        }
    }

    #[test]
    fn phase_diagnostic_closes_a_session_lease_after_fence_failure() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            handshake(&mut stream);
            assert_eq!(query(&mut stream), "BEGIN");
            message(&mut stream, b'Z', b"T");
            assert!(query(&mut stream).contains("admit_initial_copy()"));
            message(&mut stream, b'Z', b"T");
            assert!(query(&mut stream).contains("assert_worker(1,1)"));
            message(&mut stream, b'E', b"SERROR\0C55000\0Mstopped worker\0\0");
            message(&mut stream, b'Z', b"E");
            assert_eq!(query(&mut stream), "ROLLBACK");
            message(&mut stream, b'Z', b"I");
            assert_eq!(stream.read(&mut [0]).unwrap(), 0);
        });
        let mut client =
            ManagedClient::connect(&address, "postgres", "analytics", None, None, 1, 1).unwrap();
        client.trace_phases = true;
        assert!(matches!(client.initial_copy_lease(), Err(Error::Server(_))));
        assert!(matches!(
            client.simple_query("SELECT 1"),
            Err(Error::Protocol(_))
        ));
        server.join().unwrap();
    }
}
