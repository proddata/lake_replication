//! Bounded same-instance snapshot bootstrap for the optional direct experiment.
mod native_activation;
mod native_keeper;
use lake_replication_worker::credentials::DirectPasswords;
use lake_replication_worker::sql::sql_literal;
use lake_replication_worker::staging::{parse_lsn, single_value};
use lake_replication_worker::wire::{Client, address_is_loopback};
use std::{env, thread, time::Duration};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
fn required(name: &str) -> Result<String> {
    let value = env::var(name)?;
    if value.is_empty() {
        return Err(format!("{name} must be nonempty").into());
    }
    Ok(value)
}
fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
fn oid_array(oids: &[u32]) -> String {
    let values = oids
        .iter()
        .map(u32::to_string)
        .collect::<Vec<_>>()
        .join(",");
    format!("ARRAY[{values}]::oid[]")
}
fn main() {
    if let Err(error) = run() {
        eprintln!("direct snapshot failed; reconcile committed stream state before retry: {error}");
        std::process::exit(1)
    }
}
fn run() -> Result<()> {
    if required("LAKE_DIRECT_EXPERIMENT")? != "1" {
        return Err("explicit experiment opt-in required".into());
    }
    let address = required("LAKE_DIRECT_ADDRESS")?;
    if !address_is_loopback(&address) {
        return Err("prototype requires loopback".into());
    }
    let database = required("LAKE_DIRECT_DATABASE")?;
    let user = required("LAKE_DIRECT_USER")?;
    let DirectPasswords {
        destination: password,
        source: source_password,
    } = DirectPasswords::from_env()?;
    let source_user = env::var("LAKE_DIRECT_SOURCE_USER").ok();
    let (replication_user, replication_password) = match source_user.as_deref() {
        Some("") => return Err("source login must be nonempty".into()),
        Some(login) => (login, source_password.as_deref()),
        None if source_password.is_some() => {
            return Err("source password requires a source login".into());
        }
        None => (user.as_str(), password.as_deref()),
    };
    let slot = required("LAKE_DIRECT_SLOT")?;
    let require_provisioned_slot = match env::var("LAKE_DIRECT_SLOT_PROVISIONING").as_deref() {
        Ok("create-if-missing") | Err(env::VarError::NotPresent) => false,
        Ok("preprovisioned") => true,
        _ => return Err("invalid direct slot provisioning policy".into()),
    };
    let publication = required("LAKE_DIRECT_PUBLICATION")?;
    let schema = required("LAKE_DIRECT_TARGET_SCHEMA")?;
    if publication.len() > 63 || schema.len() > 63 {
        return Err("publication and schema identifiers must fit PostgreSQL name limits".into());
    }
    if slot.len() > 63
        || !slot
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return Err("invalid logical slot name".into());
    }
    let control = env::var("LAKE_DIRECT_CONTROL_SCHEMA").unwrap_or_else(|_| "lake_direct".into());
    if control.len() > 63
        || !control.starts_with("lake_direct")
        || !control
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return Err("invalid direct control schema".into());
    }
    let lock_key = if control == "lake_direct" {
        "1".into()
    } else {
        format!(
            "({}::regnamespace::oid::bigint - 2147483648)::integer",
            sql_literal(&control)
        )
    };
    // Explicit limits must still constrain the private keeper. Only its
    // defaults differ from ordinary bounded bootstrap.
    let row_limit = env::var("LAKE_DIRECT_SNAPSHOT_MAX_ROWS")
        .ok()
        .map(|v| v.parse::<u64>())
        .transpose()?;
    let byte_limit = env::var("LAKE_DIRECT_SNAPSHOT_MAX_BYTES")
        .ok()
        .map(|v| v.parse::<u64>())
        .transpose()?;
    let rows = row_limit.unwrap_or(100000);
    let bytes = byte_limit.unwrap_or(67108864);
    let pause: u64 = env::var("LAKE_DIRECT_SNAPSHOT_PAUSE_MS")
        .unwrap_or("0".into())
        .parse()?;
    let table_pause: u64 = env::var("LAKE_DIRECT_SNAPSHOT_TABLE_PAUSE_MS")
        .unwrap_or("0".into())
        .parse()?;
    if !(1..=100000).contains(&rows)
        || !(1..=67108864).contains(&bytes)
        || pause > 60000
        || table_pause > 60000
    {
        return Err("invalid snapshot bounds".into());
    }
    let mut sink = Client::connect_named_secure(
        &address,
        &user,
        &database,
        false,
        "lake_direct_snapshot_control",
        password.as_deref(),
        None,
    )?;
    let managed = if env::var("LAKE_PUBLICATION_MODE").as_deref() == Ok("native") {
        let subscription: i64 = env::var("LAKE_SUBSCRIPTION_ID")?.parse()?;
        let generation: i64 = env::var("LAKE_CONFIG_GENERATION")?.parse()?;
        sink.simple_query(&format!(
            "SELECT set_config('lake_replication.native_generation','{generation}',false)"
        ))?;
        Some((subscription, generation))
    } else {
        None
    };
    let recovery = sink.simple_query("SELECT pg_is_in_recovery()::text")?;
    if single_value(&recovery, "snapshot primary admission")? != "false" {
        return Err("direct bootstrap requires a PostgreSQL primary".into());
    }
    sink.simple_query("SET client_connection_check_interval='100ms'")?;
    // The initial checkpoint must survive a crash before streaming starts.
    sink.simple_query("SELECT set_config('synchronous_commit','on',false) WHERE current_setting('synchronous_commit')='off'")?;
    let locked = sink.simple_query(&format!(
        "SELECT pg_try_advisory_lock(1818321765,{lock_key})::text"
    ))?;
    if single_value(&locked, "snapshot ownership")? != "true" {
        return Err("another direct worker owns this database".into());
    }
    // Reconcile an ambiguous activation using one catalog snapshot. A regclass
    // survives a DROP as an OID, so every captured mapping needs a live match.
    let ready = sink.simple_query(&format!(
        "SELECT s.published_lsn::text, (
            s.slot_name={slot}::name AND s.publication={publication}::name
            AND s.system_identifier=(pg_control_system()).system_identifier::text
            AND s.timeline=(pg_control_checkpoint()).timeline_id
            AND s.database_oid=(SELECT oid FROM pg_database WHERE datname=current_database())
            AND EXISTS (SELECT FROM pg_replication_slots r WHERE r.slot_name=s.slot_name
                AND r.plugin='pgoutput' AND r.database=current_database() AND NOT r.temporary
                AND r.invalidation_reason IS NULL AND coalesce(s.replay_lsn,s.published_lsn)<=s.published_lsn AND r.restart_lsn<=coalesce(s.replay_lsn,s.published_lsn)
                AND r.confirmed_flush_lsn<=coalesce(s.replay_lsn,s.published_lsn))
            AND EXISTS (
                SELECT FROM {control}.snapshot_state a JOIN pg_publication p ON p.pubname=s.publication
                WHERE a.id=s.id AND a.consistent_lsn<=s.published_lsn AND a.table_count BETWEEN 1 AND 64
                AND NOT p.puballtables AND NOT p.pubviaroot
                AND p.pubinsert AND p.pubupdate AND p.pubdelete AND p.pubtruncate
                AND NOT EXISTS (SELECT FROM pg_publication_namespace WHERE pnpubid=p.oid)
                AND a.table_count=(SELECT count(*) FROM pg_publication_rel WHERE prpubid=p.oid)
                AND a.table_count=(SELECT count(*) FROM {control}.snapshot_tables)
                AND a.table_count=(SELECT count(*) FROM {control}.mapping)
                AND a.table_count=(
                    SELECT count(*) FROM {control}.mapping m
                    JOIN {control}.snapshot_tables t ON t.source_relation=m.source_relation
                    JOIN pg_publication_rel pr ON pr.prrelid=m.source_relation AND pr.prpubid=p.oid
                    JOIN pg_class src ON src.oid=m.source_relation
                    JOIN pg_class dst ON dst.oid=m.destination_relation
                    JOIN pg_namespace n ON n.oid=dst.relnamespace
                    WHERE pr.prqual IS NULL AND pr.prattrs IS NULL
                    AND NOT src.relrowsecurity AND NOT src.relforcerowsecurity
                    AND NOT EXISTS (SELECT FROM pg_inherits WHERE inhrelid=src.oid OR inhparent=src.oid)
                    AND n.nspname={schema} AND dst.relname=src.relname
                    AND {control}.descriptor(src.oid)=m.descriptor
                    AND {control}.shape(src.oid)=m.source_shape
                    AND {control}.shape(dst.oid)=m.destination_shape
                )
            )
        )::text, s.timeline::text, (pg_control_checkpoint()).timeline_id::text,
        (SELECT consistent_lsn::text FROM {control}.snapshot_state WHERE id=s.id),
        coalesce(s.replay_lsn,s.published_lsn)::text, r.restart_lsn::text, r.confirmed_flush_lsn::text
        FROM {control}.stream s LEFT JOIN pg_replication_slots r USING(slot_name) WHERE s.id=1",
        slot = sql_literal(&slot),
        publication = sql_literal(&publication),
        schema = sql_literal(&schema),
    ))?;
    if let Some(row) = ready.first() {
        if row.get(1).and_then(Option::as_deref) != Some("true") {
            return Err(
                "existing direct stream differs or lacks required history; refusing replacement"
                    .into(),
            );
        }
        let field = |index: usize| -> Result<&str> {
            row.get(index)
                .and_then(Option::as_deref)
                .ok_or("missing activation receipt field".into())
        };
        native_activation::classify(
            Some(native_activation::Receipt {
                timeline: field(2)?.parse()?,
                snapshot_lsn: parse_lsn(field(4)?)?,
                published_lsn: parse_lsn(field(0)?)?,
                replay_floor: parse_lsn(field(5)?)?,
            }),
            field(3)?.parse()?,
            Some(native_activation::Slot {
                restart_lsn: parse_lsn(field(6)?)?,
                confirmed_flush_lsn: parse_lsn(field(7)?)?,
            }),
        )?;
        eprintln!(
            "direct_snapshot_already_ready lsn={}",
            row[0].as_deref().ok_or("missing checkpoint")?
        );
        return Ok(());
    }
    let existing = sink.simple_query(&format!(
        "SELECT count(*)::text FROM pg_replication_slots WHERE slot_name={}",
        sql_literal(&slot)
    ))?;
    let exists = single_value(&existing, "persistent slot lookup")? != "0";
    if (managed.is_some() || require_provisioned_slot) && !exists {
        return Err("controller-provisioned direct slot is missing".into());
    }
    if exists {
        let valid=sink.simple_query(&format!("SELECT (plugin='pgoutput' AND database=current_database() AND NOT active AND NOT temporary AND invalidation_reason IS NULL AND restart_lsn IS NOT NULL)::text FROM pg_replication_slots WHERE slot_name={}",sql_literal(&slot)))?;
        if single_value(&valid, "retained snapshot slot")? != "true" {
            return Err("existing slot is busy, invalid or belongs to another source".into());
        }
    }
    // Pin source row types before exporting the snapshot. Taking these locks
    // after export leaves a gap for non-MVCC-safe table rewrites.
    let mut schema_guard = Client::connect_named_secure(
        &address,
        &user,
        &database,
        false,
        "lake_direct_snapshot_schema_guard",
        password.as_deref(),
        None,
    )?;
    schema_guard.simple_query("BEGIN READ ONLY; SET LOCAL lock_timeout='10s'; SET LOCAL client_connection_check_interval='100ms'")?;
    let locks=schema_guard.simple_query(&format!("SELECT format('LOCK TABLE ONLY %I.%I IN ACCESS SHARE MODE',n.nspname,c.relname),c.oid::text FROM pg_publication_rel pr JOIN pg_publication p ON p.oid=pr.prpubid JOIN pg_class c ON c.oid=pr.prrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE p.pubname={} ORDER BY c.oid",sql_literal(&publication)))?;
    if locks.is_empty() || locks.len() > 64 {
        return Err("invalid explicit snapshot table set".into());
    }
    for row in &locks {
        schema_guard.simple_query(
            row.first()
                .and_then(Option::as_deref)
                .ok_or("missing source lock")?,
        )?;
    }
    let mut owner = Client::connect_named_secure(
        &address,
        replication_user,
        &database,
        true,
        "lake_direct_snapshot_owner",
        replication_password,
        None,
    )?;
    let identity = owner.simple_query("IDENTIFY_SYSTEM")?;
    let origin = identity.first().ok_or("missing source identity")?;
    let system = origin[0].as_deref().ok_or("missing system identifier")?;
    let timeline = origin[1].as_deref().ok_or("missing timeline")?;
    let export_slot = if let Some((subscription, generation)) = managed {
        let guard = schema_guard.simple_query("SELECT pg_backend_pid()::text")?;
        let guard_pid: i32 = single_value(&guard, "snapshot schema guard PID")?.parse()?;
        let owner_backend = owner.simple_query("SELECT pg_backend_pid()::text")?;
        let owner_pid: i32 = single_value(&owner_backend, "snapshot exporter PID")?.parse()?;
        let guarded_tables = locks
            .iter()
            .map(|row| -> Result<u32> {
                Ok(row
                    .get(1)
                    .and_then(Option::as_deref)
                    .ok_or("missing source OID")?
                    .parse()?)
            })
            .collect::<Result<Vec<_>>>()?;
        if let Some(size) = native_keeper::requested(&mut sink, &control, subscription)? {
            if !require_provisioned_slot || !exists {
                return Err("keeper requires a retained slot".into());
            }
            let keeper = native_keeper::Keeper {
                scope: &control,
                subscription,
                generation,
                sources: &guarded_tables,
                guard_pid,
                exporter_pid: owner_pid,
                max_rows: row_limit.unwrap_or(250_000),
                max_bytes: byte_limit.unwrap_or(128 * 1024 * 1024),
                size,
            };
            keeper
                .run(&mut sink, &mut owner, |label| {
                    Ok(Client::connect_named_secure(
                        &address,
                        &user,
                        &database,
                        false,
                        label,
                        password.as_deref(),
                        None,
                    )?)
                })
                // PostgreSQL errors can include values from staged source rows.
                .map_err(|_| "resumable snapshot keeper failed during copy or activation")?;
            drop(owner);
            schema_guard.simple_query("COMMIT")?;
            return Ok(());
        }
        let guarded_tables = oid_array(&guarded_tables);
        let reserved = sink.simple_query(&format!(
            "SELECT estimated_copy_bytes::text,exporter_slot::text FROM lake_replication.reserve_native_snapshot({subscription},{generation},{guard_pid},{guarded_tables},{owner_pid})"
        ))?;
        let [row] = reserved.as_slice() else {
            return Err("expected one native snapshot reservation".into());
        };
        let [Some(estimated_bytes), Some(export_slot)] = row.as_slice() else {
            return Err("invalid native snapshot reservation".into());
        };
        eprintln!("direct_snapshot_reserved estimated_copy_bytes={estimated_bytes}");
        export_slot.to_owned()
    } else {
        format!("lake_direct_snapshot_{}", std::process::id())
    };
    let create = if exists {
        format!(
            "CREATE_REPLICATION_SLOT {} TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
            ident(&export_slot)
        )
    } else {
        format!(
            "CREATE_REPLICATION_SLOT {} LOGICAL pgoutput (SNAPSHOT 'export')",
            ident(&slot)
        )
    };
    let result = owner.simple_query(&create)?;
    let row = result.first().ok_or("missing exported snapshot")?;
    let lsn = row[1].as_deref().ok_or("missing consistent LSN")?;
    let snapshot = row[2].as_deref().ok_or("missing snapshot name")?;
    sink.simple_query(&format!("BEGIN ISOLATION LEVEL REPEATABLE READ; SET TRANSACTION SNAPSHOT {}; SET LOCAL statement_timeout='180s'",sql_literal(snapshot)))?;
    eprintln!(
        "direct_snapshot_acquired pid={} lsn={lsn} snapshot={snapshot}",
        std::process::id()
    );
    if pause > 0 {
        thread::sleep(Duration::from_millis(pause))
    }
    if let Ok(point) = env::var("LAKE_DIRECT_CRASH_POINT") {
        sink.simple_query(&format!(
            "SET LOCAL pg_lake_table.lab_crash_point={}",
            sql_literal(&point)
        ))?;
    }
    let copied=sink.simple_query(&format!("SELECT {control}.bootstrap({}::name,{}::name,{}::name,{}::pg_lsn,{},{},{}::bigint,{rows},{bytes},{table_pause})::text",sql_literal(&slot),sql_literal(&publication),sql_literal(&schema),sql_literal(lsn),sql_literal(snapshot),sql_literal(system),sql_literal(timeline)))?;
    let copied = single_value(&copied, "copied snapshot rows")?.to_owned();
    // If the pre-export source lock connection was lost before this
    // transaction acquired its own locks, a rewrite could invalidate the
    // imported row view. Never activate after losing that independent guard.
    // After this check our own source locks remain held through COMMIT.
    schema_guard.simple_query("SELECT 1")?;
    sink.simple_query("COMMIT")?;
    if env::var("LAKE_DIRECT_EXIT_AFTER_SNAPSHOT_COMMIT").as_deref() == Ok("1") {
        return Err("injected exit after snapshot COMMIT".into());
    }
    eprintln!("direct_snapshot_ready lsn={lsn} rows={copied}");
    // Closing the independent owner releases the exported snapshot, after COMMIT.
    drop(owner);
    schema_guard.simple_query("COMMIT")?;
    Ok(())
}
