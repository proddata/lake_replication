//! Same-database direct publication. Managed streaming requires private grants.
mod direct_retry;
mod direct_stream;
mod direct_writer;
use lake_replication_worker::credentials::DirectPasswords;
use lake_replication_worker::journal::TransactionAssembler;
use lake_replication_worker::pgoutput::{self, Message};
use lake_replication_worker::sql::sql_literal;
use lake_replication_worker::staging::{
    changes_json, format_lsn, relation_columns_json, single_value,
};
use lake_replication_worker::wire::Error as WireError;
use lake_replication_worker::wire::{Client, address_is_loopback};
use std::{
    collections::HashMap,
    env,
    io::ErrorKind,
    time::{Duration, Instant},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum RelationState {
    Approved,
    PendingAppend,
}

fn check_relation(
    sink: &mut Client,
    schema: &str,
    managed: bool,
    relation: &lake_replication_worker::pgoutput::Relation,
    allow_pending: bool,
) -> Result<RelationState> {
    // Older transactions may still be queued when a nullable append commits.
    // Accept only exact descriptors recorded by the subscription's DDL guard.
    let descriptors = if managed {
        "accepted_descriptors"
    } else {
        "mapping"
    };
    // pgoutput can stream a new descriptor before the source DDL commits.
    // Only an append to the current mapping can enter provisional storage.
    // The history branch is always exact-match only.
    let candidate = if managed && allow_pending {
        "append_base AND descriptor-'columns'=incoming-'columns'
         AND jsonb_array_length(incoming->'columns') > jsonb_array_length(descriptor->'columns')
         AND NOT EXISTS (
             SELECT FROM jsonb_array_elements(descriptor->'columns') WITH ORDINALITY old(col,pos)
             WHERE old.col IS DISTINCT FROM incoming->'columns'->(old.pos::int-1))"
    } else {
        "false"
    };
    let sql = format!(
        "SELECT CASE WHEN bool_or(descriptor=incoming) THEN 'approved'
                     WHEN bool_or({candidate}) THEN 'pending' ELSE 'rejected' END
         FROM {schema}.{descriptors}
         CROSS JOIN (SELECT jsonb_build_object('namespace',{},'name',{},'replica_identity',{},'columns',{}::jsonb) AS incoming) r
         WHERE source_relation={}::oid",
        sql_literal(&relation.namespace),
        sql_literal(&relation.name),
        sql_literal(&(relation.replica_identity as char).to_string()),
        sql_literal(&relation_columns_json(relation)),
        relation.id,
    );
    let valid = sink
        .simple_query(&sql)
        .map_err(|error| sink_error(error.into()))?;
    match single_value(&valid, "frozen relation descriptor")? {
        "approved" => Ok(RelationState::Approved),
        "pending" if managed && allow_pending => Ok(RelationState::PendingAppend),
        _ => Err("frozen relation descriptor changed".into()),
    }
}

fn required(name: &str) -> Result<String> {
    let value = env::var(name)?;
    if value.is_empty() {
        return Err(format!("{name} must be nonempty").into());
    }
    Ok(value)
}
fn ident(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}

#[derive(Debug)]
struct BufferLimit(&'static str);

impl std::fmt::Display for BufferLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for BufferLimit {}

fn main() {
    let outcome = run();
    // Lifetime diagnostics also capture short apply bursts between samples.
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } == 0 {
        let usage = unsafe { usage.assume_init() };
        let peak_kib = if cfg!(target_os = "macos") {
            usage.ru_maxrss / 1024
        } else {
            usage.ru_maxrss
        };
        let cpu = usage.ru_utime.tv_sec as f64
            + usage.ru_stime.tv_sec as f64
            + (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) as f64 / 1_000_000.0;
        eprintln!(
            "direct_resources lifetime_peak_rss_kib={peak_kib} lifetime_cpu_seconds={cpu:.6}"
        );
    }
    if let Err(error) = outcome {
        eprintln!("direct publication failed (unpublished WAL remains unacknowledged): {error}");
        if error.is::<BufferLimit>() && env::var("LAKE_PUBLICATION_MODE").as_deref() == Ok("native")
        {
            std::process::exit(lake_replication_worker::managed::NATIVE_BUFFER_LIMIT_EXIT);
        }
        std::process::exit(1);
    }
}

#[derive(Default)]
struct PendingBatch {
    parts: Vec<String>,
    rows: usize,
    charged_bytes: usize,
    commit_lsn: u64,
    end_lsn: u64,
    started: Option<Instant>,
}
impl PendingBatch {
    fn len(&self) -> usize {
        self.parts.len()
    }
    fn encoded_bytes(&self) -> usize {
        let nonempty = self.parts.iter().filter(|p| p.len() > 2).count();
        2 + self.parts.iter().map(|p| p.len() - 2).sum::<usize>() + nonempty.saturating_sub(1)
    }
    fn fits(
        &self,
        payload: &str,
        rows: usize,
        charged: usize,
        max_rows: usize,
        max_bytes: usize,
    ) -> bool {
        self.rows + rows <= max_rows
            && self.charged_bytes + charged <= max_bytes
            && self.encoded_bytes() + payload.len() - 2
                + usize::from(payload.len() > 2 && self.parts.iter().any(|p| p.len() > 2))
                <= max_bytes
    }
    fn payload(&self) -> String {
        let mut out = String::with_capacity(self.encoded_bytes());
        out.push('[');
        for part in self.parts.iter().filter(|p| p.len() > 2) {
            if out.len() > 1 {
                out.push(',');
            }
            out.push_str(&part[1..part.len() - 1]);
        }
        out.push(']');
        out
    }
    fn expired(&self, interval: Duration) -> bool {
        self.started
            .is_some_and(|start| start.elapsed() >= interval)
    }
}
fn flush(
    schema: &str,
    sink: &mut Client,
    source: &mut Client,
    batch: &mut PendingBatch,
    published: &mut u64,
    reason: &str,
) -> Result<()> {
    if batch.len() == 0 {
        return Ok(());
    }
    let safe = *published;
    let bytes = direct_writer::publish(
        &mut direct_writer::Native(sink, schema),
        direct_writer::Input::Batch(batch),
        published,
        &mut || {
            feedback(source, safe)?;
            Ok(safe)
        },
    )
    .map_err(sink_error)?
    .bytes;

    if env::var("LAKE_DIRECT_EXIT_BEFORE_FEEDBACK").as_deref() == Ok("1") {
        return Err("injected exit after publication before feedback".into());
    }
    feedback(source, *published)?;
    eprintln!(
        "direct_published end_lsn={} transactions={} rows={} bytes={} reason={reason}",
        format_lsn(*published),
        batch.len(),
        batch.rows,
        bytes
    );
    *batch = PendingBatch::default();
    Ok(())
}

#[derive(Debug)]
struct SourceDisconnected(WireError);

impl std::fmt::Display for SourceDisconnected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "replication connection lost: {}", self.0)
    }
}
impl std::error::Error for SourceDisconnected {}

#[derive(Debug)]
struct SinkDisconnected(Box<dyn std::error::Error>);

impl std::fmt::Display for SinkDisconnected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "publication connection lost: {}", self.0)
    }
}
impl std::error::Error for SinkDisconnected {}

#[derive(Debug)]
struct StartupDisconnected(WireError);

impl std::fmt::Display for StartupDisconnected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "connection setup temporarily unavailable: {}", self.0)
    }
}
impl std::error::Error for StartupDisconnected {}

fn startup_error(error: WireError) -> Box<dyn std::error::Error> {
    if matches!(error, WireError::ServerStarting(_))
        || connection_lost(&error)
        || matches!(&error, WireError::Io(e) if matches!(e.kind(), ErrorKind::ConnectionRefused |
            ErrorKind::TimedOut | ErrorKind::WouldBlock))
    {
        return Box::new(StartupDisconnected(error));
    }
    error.into()
}

fn sink_error(error: Box<dyn std::error::Error>) -> Box<dyn std::error::Error> {
    if matches!(error.downcast_ref::<WireError>(), Some(wire) if connection_lost(wire)) {
        return Box::new(SinkDisconnected(error));
    }
    error
}

fn connection_lost(error: &WireError) -> bool {
    matches!(error, WireError::Io(e) if matches!(e.kind(), ErrorKind::UnexpectedEof |
        ErrorKind::BrokenPipe | ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted))
}

fn source_error(source: &Client, error: WireError) -> Box<dyn std::error::Error> {
    if connection_lost(&error)
        || matches!(&error, WireError::Server(_) if source.last_query_sqlstate() == Some("57P01"))
    {
        SourceDisconnected(error).into()
    } else {
        error.into()
    }
}

fn feedback(source: &mut Client, position: u64) -> Result<()> {
    source
        .standby_status(position)
        .map_err(|error| source_error(source, error))
}

fn require_primary(sink: &mut Client) -> Result<()> {
    let rows = sink.simple_query("SELECT pg_is_in_recovery()::text")?;
    if single_value(&rows, "direct primary admission")? != "false" {
        return Err("direct publication requires a PostgreSQL primary".into());
    }
    Ok(())
}

fn run() -> Result<()> {
    if required("LAKE_DIRECT_EXPERIMENT")? != "1" {
        return Err("explicit experiment opt-in required".into());
    }
    let passwords = DirectPasswords::from_env()?;
    let mut initial = None;
    let mut observed_commits = None;
    let mut failures = 0u32;
    loop {
        let before = observed_commits;
        match run_session(&passwords, &mut initial, &mut observed_commits) {
            Err(error)
                if error.is::<SourceDisconnected>()
                    || error.is::<SinkDisconnected>()
                    || error.is::<StartupDisconnected>() =>
            {
                if before
                    .zip(observed_commits)
                    .is_some_and(|(old, new)| new > old)
                {
                    failures = 0;
                }
                if failures == 8 {
                    return Err(error);
                }
                eprintln!("direct_reconnect attempt={} cause={error}", failures + 1);
                std::thread::sleep(Duration::from_millis((500u64 << failures).min(5000)));
                failures += 1;
            }
            result => return result,
        }
    }
}

fn run_session(
    passwords: &DirectPasswords,
    initial: &mut Option<direct_writer::Checkpoint>,
    observed_commits: &mut Option<u64>,
) -> Result<()> {
    direct_retry::limit()?;
    let address = required("LAKE_DIRECT_ADDRESS")?;
    if !address_is_loopback(&address) {
        return Err("prototype accepts loopback connections only".into());
    }
    let database = required("LAKE_DIRECT_DATABASE")?;
    let user = required("LAKE_DIRECT_USER")?;
    let DirectPasswords {
        destination: password,
        source: source_password,
    } = passwords;
    let mut max_commits = match env::var("LAKE_DIRECT_MAX_COMMITS") {
        Ok(value) if value == "continuous" => None,
        Ok(value) => Some(value.parse::<u64>()?),
        Err(env::VarError::NotPresent) => Some(1),
        Err(error) => return Err(error.into()),
    };
    let source_user = env::var("LAKE_DIRECT_SOURCE_USER").ok();
    let (replication_user, replication_password) = match source_user.as_deref() {
        Some("") => return Err("source login must be nonempty".into()),
        Some(login) => (login, source_password.as_deref()),
        None if source_password.is_some() => {
            return Err("source password requires a source login".into());
        }
        None => (user.as_str(), password.as_deref()),
    };
    let max_rows: usize = env::var("LAKE_DIRECT_MAX_ROWS")
        .unwrap_or("4096".into())
        .parse()?;
    let max_bytes: usize = env::var("LAKE_DIRECT_MAX_BYTES")
        .unwrap_or("8388608".into())
        .parse()?;
    if max_commits == Some(0)
        || !(1..=4096).contains(&max_rows)
        || !(1..=8388608).contains(&max_bytes)
    {
        return Err("invalid prototype bounds".into());
    }
    let interval_ms: u64 = env::var("LAKE_DIRECT_PUBLISH_INTERVAL_MS")
        .unwrap_or("0".into())
        .parse()?;
    let max_batch_transactions: usize = env::var("LAKE_DIRECT_BATCH_MAX_TRANSACTIONS")
        .unwrap_or("32".into())
        .parse()?;
    if interval_ms > 60000 || !(1..=32).contains(&max_batch_transactions) {
        return Err("invalid coalescing bounds".into());
    }
    let managed = env::var("LAKE_PUBLICATION_MODE").as_deref() == Ok("native");
    let streaming = env::var("LAKE_DIRECT_STREAMING").as_deref() == Ok("1");
    let schema = env::var("LAKE_DIRECT_CONTROL_SCHEMA").unwrap_or_else(|_| "lake_direct".into());
    if schema.is_empty()
        || schema.len() > 63
        || !schema.starts_with("lake_direct")
        || !schema
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        || (schema != "lake_direct" && streaming && !managed)
    {
        return Err("invalid ordinary direct control schema".into());
    }
    let interval = Duration::from_millis(interval_ms);
    let mut sink =
        Client::connect_secure(&address, &user, &database, false, password.as_deref(), None)
            .map_err(startup_error)?;
    if managed {
        let generation: i64 = env::var("LAKE_CONFIG_GENERATION")?.parse()?;
        sink.simple_query(&format!(
            "SELECT set_config('lake_replication.native_generation','{generation}',false)"
        ))?;
    }
    require_primary(&mut sink).map_err(sink_error)?;
    // Every publication and replay-floor commit can authorize WAL feedback.
    // Preserve stronger synchronous standby requirements on this session.
    sink.simple_query("SELECT set_config('synchronous_commit','on',false) WHERE current_setting('synchronous_commit')='off'").map_err(|error| sink_error(error.into()))?;
    // Session ownership survives commits, and is released on process/connection loss.
    let locked = sink
        .simple_query(&format!(
            "SELECT pg_try_advisory_lock(1818321765, {} )::text",
            if schema == "lake_direct" {
                "1".into()
            } else {
                format!(
                    "({}::regnamespace::oid::bigint - 2147483648)::integer",
                    sql_literal(&schema)
                )
            }
        ))
        .map_err(|error| sink_error(error.into()))?;
    if single_value(&locked, "direct stream lock")? != "true" {
        return Err("another direct worker owns this database".into());
    }
    use direct_writer::{Checkpoint, Writer};
    let checkpoint = direct_writer::Native(&mut sink, &schema)
        .recover()
        .map_err(sink_error)?;
    if let Some(previous) = initial.as_ref() {
        if checkpoint.slot != previous.slot
            || checkpoint.publication != previous.publication
            || checkpoint.system != previous.system
            || checkpoint.timeline != previous.timeline
            || checkpoint.published < previous.published
        {
            return Err("direct stream identity or progress changed during reconnect".into());
        }
        let completed = checkpoint
            .commits
            .checked_sub(previous.commits)
            .ok_or("direct commit counter changed during reconnect")?;
        if let Some(limit) = &mut max_commits {
            *limit = limit
                .checked_sub(completed)
                .ok_or("direct commit counter changed during reconnect")?;
        }
    } else {
        *initial = Some(checkpoint.clone());
    }
    *observed_commits = Some(checkpoint.commits);
    let Checkpoint {
        slot,
        publication,
        mut published,
        system,
        timeline,
        ..
    } = checkpoint;
    let mut source = Client::connect_secure(
        &address,
        replication_user,
        &database,
        true,
        replication_password,
        None,
    )
    .map_err(startup_error)?;
    let identity = source
        .simple_query("IDENTIFY_SYSTEM")
        .map_err(|error| source_error(&source, error))?;
    let identity = identity.first().ok_or("missing source identity")?;
    if identity.first().and_then(Option::as_deref) != Some(system.as_str())
        || identity.get(1).and_then(Option::as_deref) != Some(timeline.as_str())
    {
        return Err("replication connection identity differs from sink".into());
    }
    let publication_valid = sink.simple_query(&format!("SELECT (NOT p.puballtables AND p.pubinsert AND p.pubupdate AND p.pubdelete AND p.pubtruncate AND NOT p.pubviaroot AND NOT EXISTS(SELECT FROM pg_publication_namespace WHERE pnpubid=p.oid) AND NOT EXISTS(SELECT FROM pg_publication_rel r WHERE r.prpubid=p.oid AND (r.prqual IS NOT NULL OR r.prattrs IS NOT NULL)) AND NOT EXISTS((SELECT prrelid FROM pg_publication_rel WHERE prpubid=p.oid EXCEPT SELECT source_relation::oid FROM {schema}.mapping) UNION ALL (SELECT source_relation::oid FROM {schema}.mapping EXCEPT SELECT prrelid FROM pg_publication_rel WHERE prpubid=p.oid)) AND EXISTS(SELECT FROM {schema}.mapping))::text FROM pg_publication p JOIN {schema}.stream s ON s.publication=p.pubname")).map_err(|error| sink_error(error.into()))?;
    if single_value(&publication_valid, "explicit unfiltered publication")? != "true" {
        return Err("prototype requires an exact, unfiltered application-table publication".into());
    }
    if let Ok(point) = env::var("LAKE_DIRECT_CRASH_POINT") {
        sink.simple_query(&format!(
            "SET pg_lake_table.lab_crash_point={}",
            sql_literal(&point)
        ))
        .map_err(|error| sink_error(error.into()))?;
    }
    if streaming {
        let managed_stream = if managed {
            let owner =
                direct_stream::owner(&schema, env::var("LAKE_CONFIG_GENERATION")?.parse()?)?;
            Some(direct_stream::Managed {
                schema: &schema,
                owner,
                control: lake_replication_worker::managed::NativeSpillControl::connect(
                    &address,
                    &user,
                    &database,
                    password.as_deref(),
                    None,
                )
                .map_err(startup_error)?,
            })
        } else {
            None
        };
        return direct_stream::run(
            managed_stream,
            sink,
            source,
            published,
            &slot,
            &publication,
            max_commits,
            max_rows,
            max_bytes,
        );
    }
    let replay = sink.simple_query(&format!("SELECT (replay_lsn IS NULL OR replay_lsn=published_lsn)::text FROM {schema}.stream WHERE id=1")).map_err(|error| sink_error(error.into()))?;
    if single_value(&replay, "stream replay boundary")? != "true" {
        return Err("unfinished streamed transaction requires streaming recovery".into());
    }
    let mut versions = HashMap::new();
    let mut relation_sizes = HashMap::new();
    // No streaming into durable staging: oversized committed transactions fail
    // the buffer limits below. pgoutput retains WAL; no spill is acknowledged.
    source.start_replication(&format!("START_REPLICATION SLOT {} LOGICAL {} (proto_version '1', publication_names {}, streaming 'false')",ident(&slot),format_lsn(published),format!("'{}'", ident(&publication).replace('\'', "''")))).map_err(|error| source_error(&source, error))?;
    if max_commits == Some(0) {
        feedback(&mut source, published)?;
        return Ok(());
    }
    if interval_ms > 0 {
        source.set_read_timeout(Some(Duration::from_millis(interval_ms.min(100))))?;
    }
    let mut batch = PendingBatch::default();
    let mut last_feedback = Instant::now();
    eprintln!("direct_started pid={}", std::process::id());
    let mut assembler = TransactionAssembler::default();
    let mut bytes = 0usize;
    let mut rows = 0usize;
    let mut committed = 0u64;
    loop {
        if batch.expired(interval) {
            flush(
                &schema,
                &mut sink,
                &mut source,
                &mut batch,
                &mut published,
                "interval",
            )?;
        }
        let frame = match source.read_copy_data() {
            Ok(frame) => frame,
            Err(WireError::Io(error))
                if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) =>
            {
                if last_feedback.elapsed() >= Duration::from_secs(1) {
                    feedback(&mut source, published)?;
                    last_feedback = Instant::now();
                }
                continue;
            }
            Err(error) => return Err(source_error(&source, error)),
        };
        match frame.first() {
            Some(b'k') if frame.len() == 18 => {
                if frame[17] != 0 {
                    feedback(&mut source, published)?;
                }
            }
            Some(b'w') if frame.len() >= 25 => {
                let logical = &frame[25..];
                if logical.len() > max_bytes {
                    return Err(BufferLimit("logical message exceeds prototype byte limit").into());
                }
                let message = pgoutput::decode(logical)?;
                match message {
                    Message::Begin(begin) => {
                        bytes = 0;
                        rows = 0;
                        assembler.begin(u64::from_be_bytes(frame[1..9].try_into()?), begin.xid)?;
                    }
                    Message::Relation(relation) => {
                        check_relation(&mut sink, &schema, managed, &relation, false)?;
                        if versions.len() >= 64 && !versions.contains_key(&relation.id) {
                            return Err("prototype relation limit exceeded".into());
                        }
                        relation_sizes.insert(relation.id, logical.len());
                        versions.insert(relation.id, 1);
                        assembler.relation(relation);
                    }
                    Message::Commit(commit) => {
                        let transaction = assembler.commit(commit)?;
                        if transaction.end_lsn <= published {
                            feedback(&mut source, published)?;
                            continue;
                        }
                        if batch.len() > 0 && transaction.end_lsn <= batch.end_lsn {
                            return Err("source commit order regressed".into());
                        }
                        let payload = changes_json(&transaction, &versions)?;
                        if payload.len() > max_bytes {
                            return Err(BufferLimit(
                                "serialized transaction exceeds prototype byte limit",
                            )
                            .into());
                        }
                        let charged = bytes.max(payload.len());
                        if !batch.fits(&payload, rows, charged, max_rows, max_bytes) {
                            flush(
                                &schema,
                                &mut sink,
                                &mut source,
                                &mut batch,
                                &mut published,
                                "buffer_pressure",
                            )?;
                        }
                        if !batch.fits(&payload, rows, charged, max_rows, max_bytes) {
                            return Err(
                                BufferLimit("transaction exceeds prototype buffer limits").into()
                            );
                        }
                        if batch.started.is_none() {
                            batch.started = Some(Instant::now());
                        }
                        batch.rows += rows;
                        batch.charged_bytes += charged;
                        batch.commit_lsn = transaction.commit_lsn;
                        batch.end_lsn = transaction.end_lsn;
                        batch.parts.push(payload);
                        eprintln!(
                            "direct_buffered end_lsn={} transactions={}",
                            format_lsn(batch.end_lsn),
                            batch.len()
                        );
                        committed += 1;
                        if interval_ms == 0
                            || batch.len() >= max_batch_transactions
                            || max_commits.is_some_and(|limit| committed >= limit)
                        {
                            let reason = if interval_ms == 0 {
                                "immediate"
                            } else if max_commits.is_some_and(|limit| committed >= limit) {
                                "exit"
                            } else {
                                "transactions"
                            };
                            flush(
                                &schema,
                                &mut sink,
                                &mut source,
                                &mut batch,
                                &mut published,
                                reason,
                            )?;
                            last_feedback = Instant::now();
                        }
                        if max_commits.is_some_and(|limit| committed >= limit) {
                            return Ok(());
                        }
                    }
                    other => {
                        // Include cloned relation metadata in the conservative buffer charge.
                        let (relation_id, count) = match &other {
                            Message::Insert(v) => (v.relation_id, 1),
                            Message::Update(v) => (v.relation_id, 1),
                            Message::Delete(v) => (v.relation_id, 1),
                            Message::Truncate(v) => (0, v.relation_ids.len()),
                            _ => {
                                return Err(
                                    "streamed protocol is unsupported by the direct prototype"
                                        .into(),
                                );
                            }
                        };
                        rows = rows.checked_add(count).ok_or("row count overflow")?;
                        bytes = bytes
                            .checked_add(
                                logical.len()
                                    + relation_sizes.get(&relation_id).copied().unwrap_or(0),
                            )
                            .ok_or("byte count overflow")?;
                        // Flush only previously completed transactions under aggregate
                        // pressure; never include the in-progress transaction in feedback.
                        if batch.rows + rows > max_rows || batch.charged_bytes + bytes > max_bytes {
                            flush(
                                &schema,
                                &mut sink,
                                &mut source,
                                &mut batch,
                                &mut published,
                                "buffer_pressure",
                            )?;
                        }
                        if rows > max_rows || bytes > max_bytes {
                            return Err(BufferLimit(
                                "transaction exceeds prototype buffer limits; WAL not acknowledged",
                            )
                            .into());
                        }
                        match other {
                            Message::Insert(v) => assembler.insert(v)?,
                            Message::Update(v) => assembler.update(v)?,
                            Message::Delete(v) => assembler.delete(v)?,
                            Message::Truncate(v) => assembler.truncate(v)?,
                            _ => unreachable!(),
                        }
                    }
                }
            }
            _ => return Err("invalid replication frame".into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn startup_retries_transport_errors_only() {
        for kind in [
            ErrorKind::ConnectionRefused,
            ErrorKind::TimedOut,
            ErrorKind::UnexpectedEof,
        ] {
            assert!(startup_error(WireError::Io(kind.into())).is::<StartupDisconnected>());
        }
        assert!(
            !startup_error(WireError::Server("authentication failed C=57P03".into()))
                .is::<StartupDisconnected>()
        );
        assert!(
            !startup_error(WireError::Protocol("invalid startup response".into()))
                .is::<StartupDisconnected>()
        );
    }
    #[test]
    fn flattening_keeps_transaction_and_change_order() {
        let batch = PendingBatch {
            parts: vec![
                "[]".into(),
                "[{\"id\":1}]".into(),
                "[{\"id\":2},{\"id\":3}]".into(),
            ],
            ..Default::default()
        };
        assert_eq!(batch.payload(), "[{\"id\":1},{\"id\":2},{\"id\":3}]");
        assert_eq!(batch.payload().len(), batch.encoded_bytes());
        assert_eq!(batch.len(), 3);
    }
    #[test]
    fn bounds_cover_pending_and_next_complete_transaction() {
        let batch = PendingBatch {
            parts: vec!["[{}]".into()],
            rows: 2,
            charged_bytes: 10,
            ..Default::default()
        };
        assert!(batch.fits("[{}]", 2, 10, 4, 20));
        assert!(!batch.fits("[{}]", 3, 10, 4, 20));
        assert!(!batch.fits("[{}]", 2, 11, 4, 20));
        assert!(!PendingBatch::default().fits("[{\"large\":123456789}]", 1, 1, 4, 10));
    }
    #[test]
    fn idle_deadline_starts_at_first_buffered_commit() {
        assert!(!PendingBatch::default().expired(Duration::ZERO));
        let batch = PendingBatch {
            started: Some(Instant::now() - Duration::from_secs(2)),
            ..Default::default()
        };
        assert!(batch.expired(Duration::from_secs(1)));
        assert!(!batch.expired(Duration::from_secs(10)));
    }
}
