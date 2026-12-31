//! The durable WAL floor owns replay for both streamed spill backends.
use super::{RelationState, Result, direct_writer, feedback, ident, sink_error, source_error};
use lake_replication_worker::{
    direct_spill::Spill,
    direct_spill_reservation::{SpillCoordinator, SpillFilesystem, SpillLimits},
    journal::TransactionAssembler,
    managed::NativeSpillControl,
    pgoutput::{self, Commit, Message, Relation},
    sql::sql_literal,
    staging::{changes_json_slice, format_lsn, parse_lsn, single_value},
    wire::{Client, Error as WireError},
};

use std::{
    collections::HashMap,
    env,
    io::ErrorKind,
    path::PathBuf,
    time::{Duration, Instant},
};
fn setting(name: &str, default: u64, min: u64, max: u64) -> Result<u64> {
    let n = env::var(name).unwrap_or(default.to_string()).parse()?;
    if !(min..=max).contains(&n) {
        return Err(format!("invalid {name}").into());
    }
    Ok(n)
}
trait Publication {
    fn check_relation(&mut self, relation: &Relation, allow_pending: bool)
    -> Result<RelationState>;
    fn publish(
        &mut self,
        input: direct_writer::Input<'_, '_>,
        published: u64,
        floor: u64,
    ) -> Result<direct_writer::Stats>;
    fn persist_floor(&mut self, published: u64) -> Result<()>;
    fn feedback(&mut self, floor: u64) -> Result<()>;
}

struct Live<'a> {
    schema: &'a str,
    sink: &'a mut Client,
    source: &'a mut Client,
}

impl Publication for Live<'_> {
    fn check_relation(&mut self, r: &Relation, allow_pending: bool) -> Result<RelationState> {
        super::check_relation(
            self.sink,
            self.schema,
            self.schema != "lake_direct",
            r,
            allow_pending,
        )
    }

    fn publish(
        &mut self,
        input: direct_writer::Input<'_, '_>,
        mut published: u64,
        floor: u64,
    ) -> Result<direct_writer::Stats> {
        let source = &mut *self.source;
        let stats = direct_writer::publish(
            &mut direct_writer::Native(self.sink, self.schema),
            input,
            &mut published,
            &mut || {
                feedback(source, floor)?;
                Ok(floor)
            },
        )
        .map_err(sink_error)?;
        if env::var("LAKE_DIRECT_EXIT_BEFORE_FEEDBACK").as_deref() == Ok("1") {
            return Err("injected exit after publication before feedback".into());
        }
        Ok(stats)
    }

    fn persist_floor(&mut self, published: u64) -> Result<()> {
        let lsn = sql_literal(&format_lsn(published));
        let sql = if self.schema == "lake_direct" {
            format!(
                "UPDATE lake_direct.stream SET replay_lsn={lsn}::pg_lsn WHERE id=1 AND published_lsn={lsn}::pg_lsn RETURNING true::text"
            )
        } else {
            format!("SELECT {}.stream_advance({lsn}::pg_lsn)::text", self.schema)
        };
        let rows = self
            .sink
            .simple_query(&sql)
            .map_err(|error| sink_error(error.into()))?;
        if single_value(&rows, "confirmed replay floor")? != "true" {
            return Err("unconfirmed streamed replay floor".into());
        }
        Ok(())
    }

    fn feedback(&mut self, floor: u64) -> Result<()> {
        feedback(self.source, floor)
    }
}

#[derive(Clone, Copy)]
struct StreamLimits {
    chunk_bytes: usize,
    chunk_rows: usize,
}

struct PendingAppend {
    xid: u32,
    relation: Relation,
    offset: u64,
    wire_bytes: usize,
}

struct Capture<'coordinator> {
    pending: Vec<PendingAppend>,
    store: Spill<'coordinator>,
    limits: StreamLimits,
    published: u64,
    floor: u64,
    assembler: TransactionAssembler,
    versions: HashMap<u32, i64>,
    streamed: Option<u32>,
    ordinary: Option<u32>,
    committed: u64,
    replay_caught_up: bool,
}

impl<'coordinator> Capture<'coordinator> {
    fn new(
        store: Spill<'coordinator>,
        limits: StreamLimits,
        published: u64,
        floor: u64,
    ) -> Result<Self> {
        if floor > published || limits.chunk_bytes == 0 || limits.chunk_rows == 0 {
            return Err("invalid streaming capture boundary".into());
        }
        let mut assembler = TransactionAssembler::default();
        assembler.begin(0, 1)?;
        Ok(Self {
            pending: Vec::new(),
            store,
            limits,
            published,
            floor,
            assembler,
            versions: HashMap::new(),
            streamed: None,
            ordinary: None,
            committed: 0,
            replay_caught_up: floor == published,
        })
    }

    fn managed(
        control: &mut NativeSpillControl,
        coordinator: &'coordinator SpillCoordinator,
        owner: (i64, i64),
        spill: ManagedSpillLimits,
        limits: StreamLimits,
        published: u64,
        floor: u64,
    ) -> Result<Self> {
        if floor > published || limits.chunk_bytes == 0 || limits.chunk_rows == 0 {
            return Err("invalid streaming capture boundary".into());
        }
        if spill.step_bytes == 0
            || spill.step_bytes > spill.extent
            || spill.extent > spill.bytes
            || spill.active == 0
        {
            return Err("invalid reserved transaction storage limits".into());
        }
        coordinator.require_managed()?;
        let generation = control.enroll(coordinator, owner.0, owner.1)?;
        let store = Spill::with_incremental_reservations(
            generation,
            spill.extent,
            spill.step_bytes,
            spill.bytes,
            spill.active,
            limits.chunk_bytes,
        )?;
        Self::new(store, limits, published, floor)
    }

    fn advance(&mut self, publication: &mut impl Publication) -> Result<()> {
        if self.replay_caught_up
            && self.store.transactions.is_empty()
            && self.floor != self.published
        {
            publication.persist_floor(self.published)?;
            self.floor = self.published;
        }
        publication.feedback(self.floor)
    }

    fn discard_pending(&mut self, xid: u32, offset: u64) {
        self.pending.retain(|entry| {
            if entry.xid == xid && entry.offset >= offset {
                // Require a new relation message before decoding more rows
                // from a descriptor invalidated by a rollback.
                self.versions.remove(&entry.relation.id);
                false
            } else {
                true
            }
        });
    }

    fn apply(
        &mut self,
        publication: &mut impl Publication,
        xid: u32,
        commit: Commit,
    ) -> Result<()> {
        let rows = self
            .store
            .transactions
            .get(&xid)
            .ok_or("unknown commit transaction")?
            .rows;
        // STREAM COMMIT is visible to the sink. No receipt, feedback or
        // target mutation is allowed on the strength of a prefix match.
        for entry in self.pending.iter().filter(|entry| entry.xid == xid) {
            if publication.check_relation(&entry.relation, false)? != RelationState::Approved {
                return Err("unconfirmed streamed append".into());
            }
        }
        self.pending.retain(|entry| entry.xid != xid);
        // On restart a replayed prefix may temporarily have no open XIDs.
        // Do not acknowledge the later receipt until decoding has reached it.
        self.replay_caught_up |= commit.end_lsn >= self.published;
        if commit.end_lsn <= self.published || rows == 0 {
            return self.store.remove(xid);
        }
        let end_lsn = commit.end_lsn;
        let direct_writer::Stats {
            rows: total,
            bytes,
            chunks,
        } = publication.publish(
            direct_writer::Input::Stream {
                store: &mut self.store,
                xid,
                commit,
                chunk_limit: self.limits.chunk_bytes,
                row_limit: self.limits.chunk_rows,
            },
            self.published,
            self.floor,
        )?;
        self.published = end_lsn;
        self.store.remove(xid)?;
        self.committed += 1;
        eprintln!(
            "direct_large_published xid={xid} rows={total} bytes={bytes} chunks={chunks} end_lsn={}",
            format_lsn(self.published)
        );
        Ok(())
    }

    fn consume(&mut self, publication: &mut impl Publication, logical: &[u8]) -> Result<()> {
        if logical.len() > 8388608 {
            return Err("logical message exceeds byte limit".into());
        }
        let message = if let Some(top) = self.streamed {
            if matches!(logical.first(), Some(b'R' | b'I' | b'U' | b'D' | b'T')) {
                let (sub, msg) = pgoutput::decode_streamed(logical)?;
                self.store.observe_sub(top, sub)?;
                msg
            } else {
                pgoutput::decode(logical)?
            }
        } else {
            pgoutput::decode(logical)?
        };
        match message {
            Message::StreamStart(v) => {
                if self.streamed.is_some() || self.ordinary.is_some() {
                    return Err("nested stream segment".into());
                }
                if v.first_segment {
                    self.store.start(v.xid)?
                } else if !self.store.transactions.contains_key(&v.xid) {
                    return Err("unknown stream continuation".into());
                }
                self.streamed = Some(v.xid);
            }
            Message::StreamStop => {
                let xid = self.streamed.take().ok_or("unexpected stream stop")?;
                let tx = &self.store.transactions[&xid];
                eprintln!(
                    "direct_spilled xid={xid} rows={} bytes={}",
                    tx.rows, tx.bytes
                );
            }
            Message::Begin(v) => {
                if self.streamed.is_some() || self.ordinary.is_some() {
                    return Err("nested ordinary transaction".into());
                }
                self.store.start(v.xid)?;
                self.ordinary = Some(v.xid);
            }
            Message::Commit(v) => {
                let xid = self.ordinary.take().ok_or("commit without begin")?;
                self.apply(publication, xid, v)?;
                self.advance(publication)?;
            }
            Message::StreamCommit(v) => {
                if self.streamed.is_some() || self.ordinary.is_some() {
                    return Err("commit inside segment".into());
                }
                self.apply(publication, v.xid, v.commit)?;
                self.advance(publication)?;
            }
            Message::StreamAbort(v) => {
                if self.streamed.is_some() || self.ordinary.is_some() {
                    return Err("abort inside segment".into());
                }
                if v.xid == v.subxid {
                    self.store.remove(v.xid)?;
                    self.discard_pending(v.xid, 0);
                } else {
                    self.store.abort_sub(v.xid, v.subxid)?;
                    self.discard_pending(v.xid, self.store.transactions[&v.xid].bytes);
                }
                self.advance(publication)?;
            }
            Message::Relation(r) => {
                let state = publication.check_relation(&r, self.streamed.is_some())?;
                if state == RelationState::PendingAppend {
                    let xid = self.streamed.ok_or("pending append outside stream")?;
                    if !self.pending.iter().any(|e| e.xid == xid && e.relation == r) {
                        let bytes: usize = self.pending.iter().map(|e| e.wire_bytes).sum();
                        if self.pending.len() >= 64
                            || bytes + logical.len() > self.limits.chunk_bytes
                        {
                            return Err("pending stream descriptor limit exceeded".into());
                        }
                        self.pending.push(PendingAppend {
                            xid,
                            relation: r.clone(),
                            offset: self.store.transactions[&xid].bytes,
                            wire_bytes: logical.len(),
                        });
                    }
                }
                if self.versions.len() >= 64 && !self.versions.contains_key(&r.id) {
                    return Err("relation limit exceeded".into());
                }
                self.versions.insert(r.id, 1);
                self.assembler.relation(r);
            }
            other => {
                let top = self
                    .streamed
                    .or(self.ordinary)
                    .ok_or("change outside transaction")?;
                match other {
                    Message::Insert(v) => self.assembler.insert(v)?,
                    Message::Update(v) => self.assembler.update(v)?,
                    Message::Delete(v) => self.assembler.delete(v)?,
                    Message::Truncate(v) => self.assembler.truncate(v)?,
                    _ => return Err("unexpected streaming message".into()),
                }
                let changes = self.assembler.drain_changes()?;
                // The decoder caches relations across interleaved segments.
                // A provisional shape may only be used by its owning XID.
                if changes.iter().any(|change| {
                    self.pending
                        .iter()
                        .any(|entry| entry.xid != top && entry.relation == change.relation)
                }) {
                    return Err("uncommitted descriptor belongs to another transaction".into());
                }
                if changes.len() > self.limits.chunk_rows {
                    return Err("single message exceeds chunk row bound".into());
                }
                let payload = changes_json_slice(&changes, &self.versions)?;
                if payload.len() + 1 > self.limits.chunk_bytes {
                    return Err("single change exceeds chunk byte bound".into());
                }
                self.store.append(top, &payload, changes.len() as u32)?;
            }
        }
        Ok(())
    }
}

struct ManagedSpillLimits {
    extent: u64,
    step_bytes: u64,
    bytes: u64,
    active: usize,
}

pub(super) fn owner(schema: &str, generation: i64) -> Result<(i64, i64)> {
    let subscription: i64 = schema
        .strip_prefix("lake_direct_")
        .ok_or("missing managed stream scope")?
        .parse()?;
    if subscription <= 0 || generation <= 0 || schema != format!("lake_direct_{subscription}") {
        return Err("invalid managed stream scope".into());
    }
    Ok((subscription, generation))
}

pub(super) struct Managed<'a> {
    pub schema: &'a str,
    pub owner: (i64, i64),
    pub control: NativeSpillControl,
}

pub(super) fn run(
    managed: Option<Managed<'_>>,
    mut sink: Client,
    mut source: Client,
    published: u64,
    slot: &str,
    publication: &str,
    max_commits: Option<u64>,
    max_rows: usize,
    max_bytes: usize,
) -> Result<()> {
    let chunk_limit =
        setting("LAKE_DIRECT_CHUNK_BYTES", 1048576, 256, 8388608)?.min(max_bytes as u64) as usize;
    let limit = setting("LAKE_DIRECT_SPILL_BYTES", 268435456, 1, 1073741824)?;
    let active_limit = setting("LAKE_DIRECT_ACTIVE_TRANSACTIONS", 16, 1, 64)? as usize;
    let limits = StreamLimits {
        chunk_bytes: chunk_limit,
        chunk_rows: max_rows,
    };
    let schema = managed.as_ref().map_or("lake_direct", |m| m.schema);
    let coordinator;
    let mut capture = if let Some(mut config) = managed {
        // Only a fixture owner grants the private writer operations. Check
        // all four before reserving storage or starting logical replication.
        let state = sink.simple_query(&format!(
            "SELECT replay_lsn::text FROM {schema}.stream WHERE id=1 AND published_lsn={}::pg_lsn
             AND has_function_privilege('{schema}.stream_begin(pg_lsn)','EXECUTE')
             AND has_function_privilege('{schema}.stream_apply(jsonb)','EXECUTE')
             AND has_function_privilege('{schema}.stream_finish(pg_lsn,pg_lsn,pg_lsn,bigint,bigint,bigint,text)','EXECUTE')
             AND has_function_privilege('{schema}.stream_advance(pg_lsn)','EXECUTE')",
            sql_literal(&format_lsn(published))
        )).map_err(|error| sink_error(error.into()))?;
        let floor = parse_lsn(single_value(&state, "authorized managed replay floor")?)?;
        let extent = setting("LAKE_DIRECT_EXTENT_BYTES", limit.min(16 << 20), 1, limit)?;
        let step_bytes = setting(
            "LAKE_DIRECT_SPILL_STEP_BYTES",
            extent.min(1 << 20),
            1,
            extent,
        )?;
        let registry = PathBuf::from(env::var("LAKE_DIRECT_SPILL_REGISTRY")?);
        let base = PathBuf::from(env::var("LAKE_DIRECT_SPILL_DIRECTORY")?);
        let data = SpillFilesystem::inspect(&base)?;
        let index = SpillFilesystem::inspect(&registry)?;
        // A supervised child must reopen the exact directories inspected
        // before predecessor cleanup, even if both paths were replaced.
        if let Some(binding) = env::var_os("LAKE_DIRECT_SPILL_BINDING") {
            let expected = format!(
                "{}:{}:{}:{}",
                data.device, data.directory_inode, index.device, index.directory_inode
            );
            if binding.to_str() != Some(expected.as_str()) {
                return Err("managed spill binding changed at dispatch".into());
            }
        }
        coordinator = SpillCoordinator::open_managed(
            &registry,
            index,
            &base,
            data,
            SpillLimits {
                subscription_bytes: limit,
                filesystem_bytes: setting("LAKE_DIRECT_FILESYSTEM_BYTES", 1 << 30, 1, 1 << 40)?,
                min_free_bytes: setting("LAKE_DIRECT_MIN_FREE_BYTES", 64 << 20, 1, 1 << 40)?,
                min_free_inodes: 128,
                max_reservations: 256,
            },
        )?;
        Capture::managed(
            &mut config.control,
            &coordinator,
            config.owner,
            ManagedSpillLimits {
                extent,
                step_bytes,
                bytes: limit,
                active: active_limit,
            },
            limits,
            published,
            floor,
        )?
    } else {
        let base = PathBuf::from(
            env::var("LAKE_DIRECT_SPILL_DIRECTORY").unwrap_or("/tmp/lake-direct-spill".into()),
        );
        let identity=single_value(&sink.simple_query("SELECT system_identifier||':'||database_oid::text||':'||slot_name FROM lake_direct.stream WHERE id=1").map_err(|error| sink_error(error.into()))?,"spill identity")?.to_owned();
        let store = Spill::open(&base, &identity, limit, active_limit, chunk_limit)?;
        let state=sink.simple_query("UPDATE lake_direct.stream SET replay_lsn=coalesce(replay_lsn,published_lsn) WHERE id=1 RETURNING replay_lsn::text").map_err(|error| sink_error(error.into()))?;
        let floor = parse_lsn(single_value(&state, "replay floor")?)?;
        Capture::new(store, limits, published, floor)?
    };
    let floor = capture.floor;
    let valid=sink.simple_query(&format!("SELECT (r.confirmed_flush_lsn<=s.replay_lsn AND r.restart_lsn<=s.replay_lsn AND s.replay_lsn={}::pg_lsn AND s.replay_lsn<=s.published_lsn)::text FROM {schema}.stream s JOIN pg_replication_slots r ON r.slot_name=s.slot_name WHERE s.id=1 AND NOT r.active AND r.invalidation_reason IS NULL",sql_literal(&format_lsn(floor)))).map_err(|error| sink_error(error.into()))?;
    if single_value(&valid, "replay history")? != "true" {
        return Err("slot cannot reconstruct unfinished streamed transactions".into());
    }
    if env::var("LAKE_DIRECT_DEBUG_STREAMING").as_deref() == Ok("1") {
        source
            .simple_query("SET debug_logical_replication_streaming=immediate")
            .map_err(|error| source_error(&source, error))?;
        source
            .simple_query("SET logical_decoding_work_mem='64kB'")
            .map_err(|error| source_error(&source, error))?;
    }
    source.start_replication(&format!("START_REPLICATION SLOT {} LOGICAL {} (proto_version '4', publication_names {}, streaming 'true')",ident(slot),format_lsn(floor),format!("'{}'",ident(publication).replace('\'', "''")))).map_err(|error| source_error(&source, error))?;
    source.set_read_timeout(Some(Duration::from_millis(100)))?;
    eprintln!(
        "direct_started pid={} streaming=1 replay_lsn={}",
        std::process::id(),
        format_lsn(floor)
    );
    if max_commits == Some(0) {
        // An earlier open transaction can still pin the durable floor.
        return feedback(&mut source, floor);
    }
    let result = receive(&mut capture, &mut sink, &mut source, schema, max_commits);
    // On a handled disconnect discard only our own still-locked files. A
    // crash or failed discard leaves durable charges for reconciliation.
    if schema != "lake_direct" {
        for xid in capture
            .store
            .transactions
            .keys()
            .copied()
            .collect::<Vec<_>>()
        {
            capture.store.remove(xid)?;
        }
    }
    result
}

fn receive(
    capture: &mut Capture<'_>,
    sink: &mut Client,
    source: &mut Client,
    schema: &str,
    max_commits: Option<u64>,
) -> Result<()> {
    let mut last_feedback = Instant::now();
    loop {
        if last_feedback.elapsed() >= Duration::from_secs(1) {
            feedback(source, capture.floor)?;
            last_feedback = Instant::now();
        }
        let frame = match source.read_copy_data() {
            Ok(v) => v,
            Err(WireError::Io(e))
                if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) =>
            {
                continue;
            }
            Err(e) => return Err(source_error(source, e)),
        };
        if frame.first() == Some(&b'k') && frame.len() == 18 {
            if frame[17] != 0 {
                feedback(source, capture.floor)?
            }
            continue;
        }
        if frame.first() != Some(&b'w') || frame.len() < 25 {
            return Err("invalid replication frame".into());
        }
        let logical = &frame[25..];
        capture.consume(
            &mut Live {
                schema,
                sink,
                source,
            },
            logical,
        )?;
        if max_commits.is_some_and(|limit| capture.committed >= limit) {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lake_replication_worker::direct_spill_reservation::{
        SpillClaimState, SpillFilesystem, SpillLimits,
    };
    use std::{
        fs,
        io::{Read, Write},
        net::{TcpListener, TcpStream},
        os::unix::fs::DirBuilderExt,
        sync::atomic::{AtomicU64, Ordering},
        thread::{self, JoinHandle},
    };

    struct Root(PathBuf);

    impl Root {
        fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let path = env::temp_dir().join(format!(
                "direct-stream-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
            Self(path)
        }

        fn coordinator(&self, registry: &Self, max_reservations: usize) -> SpillCoordinator {
            SpillCoordinator::open_managed(
                &registry.0,
                SpillFilesystem::inspect(&registry.0).unwrap(),
                &self.0,
                SpillFilesystem::inspect(&self.0).unwrap(),
                SpillLimits {
                    subscription_bytes: 1 << 20,
                    filesystem_bytes: 1 << 20,
                    min_free_bytes: 0,
                    min_free_inodes: 0,
                    max_reservations,
                },
            )
            .unwrap()
        }
    }

    impl Drop for Root {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    fn packet(stream: &mut TcpStream) -> Vec<u8> {
        let mut length = [0; 4];
        stream.read_exact(&mut length).unwrap();
        let mut body = vec![0; u32::from_be_bytes(length) as usize - 4];
        stream.read_exact(&mut body).unwrap();
        body
    }

    fn message(stream: &mut TcpStream, tag: u8, body: &[u8]) {
        stream.write_all(&[tag]).unwrap();
        stream
            .write_all(&(4 + body.len() as u32).to_be_bytes())
            .unwrap();
        stream.write_all(body).unwrap();
    }

    fn query(stream: &mut TcpStream) -> String {
        let mut tag = [0];
        stream.read_exact(&mut tag).unwrap();
        assert_eq!(tag[0], b'Q');
        let mut query = packet(stream);
        assert_eq!(query.pop(), Some(0));
        String::from_utf8(query).unwrap()
    }

    fn control(
        expected: Vec<(&'static str, &'static str)>,
    ) -> (NativeSpillControl, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            packet(&mut stream);
            message(&mut stream, b'R', &0u32.to_be_bytes());
            message(&mut stream, b'Z', b"I");
            for (function, generation) in expected {
                let lookup = query(&mut stream);
                assert!(lookup.starts_with("BEGIN ISOLATION LEVEL READ COMMITTED; SELECT "));
                assert!(lookup.ends_with(&format!("lake_replication.{function}(8,{generation})")));
                let mut row = 5u16.to_be_bytes().to_vec();
                for value in [
                    "1",
                    "4",
                    "8",
                    "10000000000000000000000000000005",
                    generation,
                ] {
                    row.extend_from_slice(&(value.len() as u32).to_be_bytes());
                    row.extend_from_slice(value.as_bytes());
                }
                message(&mut stream, b'D', &row);
                message(&mut stream, b'C', b"SELECT 1\0");
                message(&mut stream, b'Z', b"T");
                assert_eq!(query(&mut stream), "COMMIT");
                message(&mut stream, b'C', b"COMMIT\0");
                message(&mut stream, b'Z', b"I");
            }
        });
        let control = NativeSpillControl::connect(&address, "worker", "db", None, None).unwrap();
        (control, server)
    }

    #[derive(Debug, PartialEq, Eq)]
    enum Event {
        Published(u64),
        Floor(u64),
        Feedback(u64),
    }

    struct Sink {
        published: u64,
        floor: u64,
        defer: bool,
        payloads: Vec<String>,
        events: Vec<Event>,
    }

    impl Sink {
        fn new() -> Self {
            Self {
                published: 10,
                floor: 10,
                defer: false,
                payloads: Vec::new(),
                events: Vec::new(),
            }
        }
    }

    impl Publication for Sink {
        fn check_relation(
            &mut self,
            relation: &Relation,
            allow_pending: bool,
        ) -> Result<RelationState> {
            assert_eq!(relation.id, 42);
            assert_eq!(relation.name, "items");
            if self.defer {
                if allow_pending {
                    return Ok(RelationState::PendingAppend);
                }
                return Err("unconfirmed relation".into());
            }
            Ok(RelationState::Approved)
        }

        fn publish(
            &mut self,
            input: direct_writer::Input<'_, '_>,
            published: u64,
            floor: u64,
        ) -> Result<direct_writer::Stats> {
            let direct_writer::Input::Stream {
                store, xid, commit, ..
            } = input
            else {
                unreachable!();
            };
            assert_eq!(published, self.published);
            assert_eq!(floor, self.floor);
            let mut rows = 0;
            let mut bytes = 0;
            let mut chunks = 0;
            let mut replay = store.replay(xid)?;
            while let Some((payload, count)) = replay.next()? {
                rows += u64::from(count);
                bytes += payload.len() as u64;
                chunks += 1;
                self.payloads.push(payload);
            }
            self.published = commit.end_lsn;
            self.events.push(Event::Published(commit.end_lsn));
            Ok(direct_writer::Stats {
                rows,
                bytes,
                chunks,
            })
        }

        fn persist_floor(&mut self, published: u64) -> Result<()> {
            assert_eq!(published, self.published);
            self.floor = published;
            self.events.push(Event::Floor(published));
            Ok(())
        }

        fn feedback(&mut self, floor: u64) -> Result<()> {
            assert_eq!(floor, self.floor);
            self.events.push(Event::Feedback(floor));
            Ok(())
        }
    }

    fn start(xid: u32, first: bool) -> Vec<u8> {
        let mut frame = vec![b'S'];
        frame.extend(xid.to_be_bytes());
        frame.push(u8::from(first));
        frame
    }

    fn relation(xid: u32) -> Vec<u8> {
        let mut frame = vec![b'R'];
        frame.extend(xid.to_be_bytes());
        frame.extend(42u32.to_be_bytes());
        frame.extend(b"public\0items\0d");
        frame.extend(1u16.to_be_bytes());
        frame.extend(b"\x01id\0");
        frame.extend(23u32.to_be_bytes());
        frame.extend((-1i32).to_be_bytes());
        frame
    }

    fn insert(xid: u32, value: &[u8]) -> Vec<u8> {
        let mut frame = vec![b'I'];
        frame.extend(xid.to_be_bytes());
        frame.extend(42u32.to_be_bytes());
        frame.extend(b"N\0\x01t");
        frame.extend((value.len() as u32).to_be_bytes());
        frame.extend(value);
        frame
    }

    fn abort(xid: u32, subxid: u32) -> Vec<u8> {
        let mut frame = vec![b'A'];
        frame.extend(xid.to_be_bytes());
        frame.extend(subxid.to_be_bytes());
        frame
    }

    fn commit(xid: u32, end: u64) -> Vec<u8> {
        let mut frame = vec![b'c'];
        frame.extend(xid.to_be_bytes());
        frame.push(0);
        frame.extend((end - 1).to_be_bytes());
        frame.extend(end.to_be_bytes());
        frame.extend(0i64.to_be_bytes());
        frame
    }

    fn capture<'a>(
        coordinator: &'a SpillCoordinator,
        control: &mut NativeSpillControl,
        generation: i64,
        sink: &Sink,
    ) -> Capture<'a> {
        Capture::managed(
            control,
            coordinator,
            (8, generation),
            ManagedSpillLimits {
                extent: 4096,
                step_bytes: 64,
                bytes: 8192,
                active: 3,
            },
            StreamLimits {
                chunk_bytes: 4096,
                chunk_rows: 2,
            },
            sink.published,
            sink.floor,
        )
        .unwrap()
    }

    #[test]
    fn scoped_owner_requires_canonical_positive_identity() {
        assert_eq!(owner("lake_direct_12", 3).unwrap(), (12, 3));
        for schema in [
            "lake_direct",
            "lake_direct_0",
            "lake_direct_01",
            "lake_direct_-1",
            "lake_direct_1.other",
        ] {
            assert!(owner(schema, 3).is_err());
        }
        assert!(owner("lake_direct_12", 0).is_err());
    }

    #[test]
    fn pending_append_requires_commit_approval_before_any_publication() {
        for approved in [false, true] {
            let root = Root::new();
            let registry = Root::new();
            let coordinator = root.coordinator(&registry, 2);
            let (mut control, server) = control(vec![("native_spill_owner", "1")]);
            let mut sink = Sink::new();
            let mut stream = capture(&coordinator, &mut control, 1, &sink);
            sink.defer = true;
            for frame in [start(11, true), relation(11), insert(11, b"1"), vec![b'E']] {
                stream.consume(&mut sink, &frame).unwrap();
            }
            assert!(sink.events.is_empty());
            sink.defer = !approved;
            let result = stream.consume(&mut sink, &commit(11, 20));
            if approved {
                result.unwrap();
                assert_eq!(sink.published, 20);
                assert_eq!(sink.payloads.len(), 1);
                assert!(stream.pending.is_empty());
            } else {
                assert_eq!(result.unwrap_err().to_string(), "unconfirmed relation");
                assert!(sink.payloads.is_empty() && sink.events.is_empty());
                assert_eq!((sink.published, sink.floor), (10, 10));
            }
            drop(control);
            server.join().unwrap();
        }
    }

    #[test]
    fn pending_append_cannot_leak_across_streams_or_rollback() {
        for rollback in [None, Some(11), Some(12)] {
            let root = Root::new();
            let registry = Root::new();
            let coordinator = root.coordinator(&registry, 2);
            let (mut control, server) = control(vec![("native_spill_owner", "1")]);
            let mut sink = Sink::new();
            sink.defer = true;
            let mut stream = capture(&coordinator, &mut control, 1, &sink);
            for frame in [start(11, true), relation(12), insert(12, b"1"), vec![b'E']] {
                stream.consume(&mut sink, &frame).unwrap();
            }
            if let Some(sub) = rollback {
                stream.consume(&mut sink, &abort(11, sub)).unwrap();
                assert!(stream.pending.is_empty());
                assert!(!stream.versions.contains_key(&42));
            }
            stream.consume(&mut sink, &start(21, true)).unwrap();
            assert!(stream.consume(&mut sink, &insert(21, b"2")).is_err());
            assert_eq!((sink.published, sink.floor), (10, 10));
            assert!(sink.payloads.is_empty());
            drop(control);
            server.join().unwrap();
        }
    }

    #[test]
    fn replay_prefix_cannot_acknowledge_a_later_receipt() {
        let root = Root::new();
        let registry = Root::new();
        let coordinator = root.coordinator(&registry, 2);
        let (mut control, server) = control(vec![("native_spill_owner", "1")]);
        let mut sink = Sink::new();
        sink.published = 30;
        let mut replay = capture(&coordinator, &mut control, 1, &sink);
        for message in [
            start(11, true),
            relation(11),
            insert(11, b"1"),
            vec![b'E'],
            commit(11, 20),
        ] {
            replay.consume(&mut sink, &message).unwrap();
        }
        assert_eq!(sink.events, [Event::Feedback(10)]);
        for message in [
            start(21, true),
            insert(21, b"2"),
            vec![b'E'],
            commit(21, 30),
        ] {
            replay.consume(&mut sink, &message).unwrap();
        }
        assert_eq!(
            sink.events,
            [Event::Feedback(10), Event::Floor(30), Event::Feedback(30)]
        );
        assert!(sink.payloads.is_empty());
        drop(control);
        server.join().unwrap();
    }

    #[test]
    fn managed_capture_replays_interleaved_transactions_and_skips_durable_commits() {
        let root = Root::new();
        let registry = Root::new();
        let coordinator = root.coordinator(&registry, 2);
        let (mut control, server) = control(vec![
            ("native_spill_owner", "1"),
            ("native_spill_obsolete_owner", "1"),
            ("native_spill_owner", "2"),
        ]);
        let mut sink = Sink::new();
        let messages = [
            start(11, true),
            relation(11),
            insert(11, b"100"),
            insert(12, b"999"),
            vec![b'E'],
            abort(11, 12),
            start(21, true),
            insert(21, b"200"),
            vec![b'E'],
            commit(21, 20),
        ];
        let mut first = capture(&coordinator, &mut control, 1, &sink);
        for message in &messages {
            first.consume(&mut sink, message).unwrap();
        }
        assert_eq!(first.committed, 1);
        assert_eq!(
            sink.events,
            [
                Event::Feedback(10),
                Event::Published(20),
                Event::Feedback(10)
            ]
        );
        assert_eq!(coordinator.observe().unwrap().claims[0].xid, 11);
        drop(first);
        assert_eq!(
            coordinator.observe().unwrap().claims[0].state,
            SpillClaimState::Abandoned
        );
        assert_eq!(control.reconcile(&coordinator, 8, 1).unwrap(), 1);

        let mut restarted = capture(&coordinator, &mut control, 2, &sink);
        for message in messages.iter().cloned().chain([
            start(31, true),
            insert(31, b"888"),
            vec![b'E'],
            abort(31, 31),
            start(11, false),
            insert(11, b"101"),
            vec![b'E'],
            commit(11, 30),
        ]) {
            restarted.consume(&mut sink, &message).unwrap();
        }
        assert_eq!(restarted.committed, 1);
        assert_eq!(
            sink.events,
            [
                Event::Feedback(10),
                Event::Published(20),
                Event::Feedback(10),
                Event::Feedback(10),
                Event::Feedback(10),
                Event::Feedback(10),
                Event::Published(30),
                Event::Floor(30),
                Event::Feedback(30),
            ]
        );
        assert_eq!(sink.payloads.len(), 3);
        for (payload, value) in sink.payloads.iter().zip(["200", "100", "101"]) {
            assert!(
                payload.contains(&format!(r#""new_tuple":{{"id":"{value}"}}"#)),
                "{payload}"
            );
        }
        assert!(coordinator.observe().unwrap().claims.is_empty());
        server.join().unwrap();
    }

    #[test]
    fn managed_capture_stops_at_shared_quota_with_feedback_at_durable_floor() {
        let root = Root::new();
        let registry = Root::new();
        let coordinator = root.coordinator(&registry, 1);
        let (mut control, server) = control(vec![("native_spill_owner", "1")]);
        let mut sink = Sink::new();
        let mut capture = capture(&coordinator, &mut control, 1, &sink);
        for message in [
            start(11, true),
            relation(11),
            insert(11, b"100"),
            vec![b'E'],
            abort(11, 12),
        ] {
            capture.consume(&mut sink, &message).unwrap();
        }
        // A filtered segment stays in the active set and pins feedback,
        // but it must not contend for a disk reservation.
        for message in [start(21, true), vec![b'E'], commit(21, 20), start(31, true)] {
            capture.consume(&mut sink, &message).unwrap();
        }
        assert_eq!(coordinator.observe().unwrap().claims.len(), 1);
        let error = capture.consume(&mut sink, &insert(31, b"200")).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("spill reservation limit exceeded"),
            "{error}"
        );
        assert_eq!(sink.events, [Event::Feedback(10), Event::Feedback(10)]);
        assert_eq!(sink.published, 10);
        assert!(sink.payloads.is_empty());
        drop(capture);
        let observation = coordinator.observe().unwrap();
        assert_eq!(observation.claims.len(), 1);
        assert_eq!(observation.claims[0].xid, 11);
        assert_eq!(observation.claims[0].state, SpillClaimState::Abandoned);
        server.join().unwrap();
    }
}
