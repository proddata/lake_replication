//! Resumable snapshot controller. Only opted-in subscriptions install the selector and grants.
use super::{Client, Result, ident, oid_array, sql_literal};
use lake_replication_worker::{managed::NATIVE_CONTROL_OWNER, wire::Error};

type Row = Vec<Option<String>>;

fn one(mut rows: Vec<Row>) -> Result<Row> {
    if rows.len() != 1 {
        return Err("expected one current keeper record".into());
    }
    Ok(rows.pop().unwrap())
}

fn field(row: &Row, index: usize) -> Result<&str> {
    row.get(index)
        .and_then(Option::as_deref)
        .ok_or_else(|| "missing keeper field".into())
}

fn value(client: &mut Client, sql: &str) -> Result<String> {
    let row = one(client.simple_query(sql)?)?;
    Ok(field(&row, 0)?.to_owned())
}

fn page_size(size: usize) -> Result<usize> {
    if !(1..=1024).contains(&size) {
        return Err("invalid keeper page size".into());
    }
    Ok(size)
}

pub(super) fn requested(
    client: &mut Client,
    scope: &str,
    subscription: i64,
) -> Result<Option<usize>> {
    if scope != format!("lake_direct_{subscription}") || subscription <= 0 {
        return Err("invalid managed snapshot scope".into());
    }
    let enabled = value(
        client,
        &format!(
            "SELECT EXISTS (SELECT FROM pg_catalog.pg_proc p
         JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace
         WHERE n.nspowner={NATIVE_CONTROL_OWNER} AND n.nspname={} AND p.proowner=n.nspowner AND p.proname='keeper_page_size'
           AND p.pronargs=0 AND p.prokind='f' AND NOT p.proretset
           AND p.prorettype='pg_catalog.int4'::regtype)::text",
            sql_literal(scope)
        ),
    )?;
    match enabled.as_str() {
        "false" => Ok(None),
        "true" => Ok(Some(page_size(
            value(client, &format!("SELECT {scope}.keeper_page_size()"))?.parse()?,
        )?)),
        _ => Err("invalid keeper selection".into()),
    }
}

pub(super) struct Keeper<'a> {
    pub scope: &'a str,
    pub subscription: i64,
    pub generation: i64,
    pub sources: &'a [u32],
    pub guard_pid: i32,
    pub exporter_pid: i32,
    pub max_rows: u64,
    pub max_bytes: u64,
    pub size: usize,
}

struct Attempt<'a> {
    scope: &'a str,
    args: String,
    sources: &'a [u32],
    snapshot: &'a str,
    size: usize,
}

impl Keeper<'_> {
    fn admission(&self, registration: &str) -> Result<(u32, String)> {
        let (first_source, function, sources) = match self.sources {
            [] => return Err("keeper requires a source table".into()),
            [source] => (*source, "admit_native_snapshot_keeper", source.to_string()),
            [first, ..] => (
                *first,
                "admit_native_snapshot_keepers",
                oid_array(self.sources),
            ),
        };
        let statement = format!(
            "SELECT attempt_id,exporter_slot FROM {}.{function}({registration},{},{sources},{},{},{})",
            self.scope, self.guard_pid, self.exporter_pid, self.max_rows, self.max_bytes
        );
        Ok((first_source, statement))
    }

    pub fn run(
        &self,
        control: &mut Client,
        exporter: &mut Client,
        connect: impl Fn(&str) -> Result<Client>,
    ) -> Result<()> {
        let scope = self.scope;
        let registration = format!("{},{}", self.subscription, self.generation);
        let (first_source, admission) = self.admission(&registration)?;
        control.simple_query("SET synchronous_commit=on; SET statement_timeout='180s'")?;
        let reservation = one(control.simple_query(&admission)?)?;
        let id: i64 = field(&reservation, 0)?.parse()?;
        let slot = field(&reservation, 1)?;
        let exported = one(exporter.simple_query(&format!(
            "CREATE_REPLICATION_SLOT {} TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
            ident(slot)
        ))?)?;
        let lsn = field(&exported, 1)?;
        let snapshot = field(&exported, 2)?;
        if id <= 0
            || field(&exported, 0)? != slot
            || snapshot.is_empty()
            || field(&exported, 3)? != "pgoutput"
        {
            return Err("invalid keeper export".into());
        }
        let args = format!("{registration},{id}");
        if value(
            control,
            &format!(
                "SELECT {scope}.check_native_snapshot_keeper({args},{},{},NULL)::text",
                sql_literal(snapshot),
                sql_literal(lsn)
            ),
        )? != "true"
        {
            return Err("keeper lost export".into());
        }
        let attempt = Attempt {
            scope,
            args,
            sources: self.sources,
            snapshot,
            size: self.size,
        };
        for previous in 0..=2 {
            let mut copier = connect("lake_direct_snapshot_copier")?;
            let identity = one(copier.simple_query(
                "SET synchronous_commit=on; SET statement_timeout='180s';
                SET client_connection_check_interval='100ms';
                SELECT pid,backend_start FROM pg_stat_activity WHERE pid=pg_backend_pid()",
            )?)?;
            let pid: i32 = field(&identity, 0)?.parse()?;
            let epoch: i64 = value(
                control,
                &format!(
                    "SELECT {scope}.attach_native_snapshot_copier(
                {},{previous},{pid},{})",
                    attempt.args,
                    sql_literal(field(&identity, 1)?)
                ),
            )?
            .parse()?;
            if epoch != previous + 1 {
                return Err("unexpected snapshot attachment epoch".into());
            }
            let mut reader = connect("lake_direct_snapshot_reader")?;
            match attempt.pages(&mut copier, &mut reader, Some(epoch)) {
                Ok(()) => break,
                Err(error) if previous < 2 && disconnected(error.as_ref()) => {
                    // Never replay a failed write. A replacement attachment
                    // discovers the last committed boundary from PostgreSQL.
                    eprintln!("direct_snapshot_replace_copier epoch={epoch}");
                }
                Err(error) => return Err(error),
            }
        }
        // Only the imported reader is replaceable here. The control connection
        // owns the reservation and may have committed a verification receipt.
        // Each replacement imports the same export and asks for current progress.
        verify_with_replacement(|| {
            let mut verifier = connect("lake_direct_snapshot_verifier")?;
            attempt.pages(control, &mut verifier, None)
        })?;
        // A lost activation reply is reconciled by the supervisor on startup.
        let target = value(
            control,
            &format!(
                "SELECT {scope}.activate_native_snapshot({},{first_source})",
                attempt.args
            ),
        )?;
        if target.parse::<u32>()? == 0 {
            return Err("invalid activated mirror".into());
        }
        Ok(())
    }
}

#[derive(Debug)]
struct ReaderDisconnected;

impl std::fmt::Display for ReaderDisconnected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("snapshot reader disconnected")
    }
}

impl std::error::Error for ReaderDisconnected {}

fn read_snapshot(reader: &mut Client, sql: &str) -> Result<Vec<Row>> {
    match reader.simple_query(sql) {
        Err(Error::Io(_)) => Err(ReaderDisconnected.into()),
        result => Ok(result?),
    }
}

fn disconnected(error: &(dyn std::error::Error + 'static)) -> bool {
    error.is::<ReaderDisconnected>() || matches!(error.downcast_ref::<Error>(), Some(Error::Io(_)))
}

fn verify_with_replacement(mut verify: impl FnMut() -> Result<()>) -> Result<()> {
    for replacement in 1..=2 {
        match verify() {
            Err(error) if error.is::<ReaderDisconnected>() => {
                eprintln!("direct_snapshot_replace_verifier replacement={replacement}");
            }
            result => return result,
        }
    }
    verify()
}

fn lower_bound(after: Option<&str>, key: &str) -> Result<(String, String)> {
    match after {
        Some(value) => {
            let key_value = value.parse::<i64>()?;
            let literal = format!("'{key_value}'::bigint");
            Ok((format!("WHERE {}>{literal}", ident(key)), literal))
        }
        None => Ok((String::new(), "NULL".into())),
    }
}

impl Attempt<'_> {
    fn pages(&self, control: &mut Client, reader: &mut Client, epoch: Option<i64>) -> Result<()> {
        read_snapshot(
            reader,
            &format!(
                "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT {};
            SET LOCAL statement_timeout='180s'; SET LOCAL client_connection_check_interval='100ms';
            SET LOCAL search_path=pg_catalog",
                sql_literal(self.snapshot)
            ),
        )?;
        // The attachment and imported snapshot span every table. On a
        // replacement, each table's durable progress skips completed pages.
        for &source in self.sources {
            self.table_pages(control, reader, epoch, source)?;
        }
        Ok(())
    }

    fn table_pages(
        &self,
        control: &mut Client,
        reader: &mut Client,
        epoch: Option<i64>,
        source: u32,
    ) -> Result<()> {
        let args = &self.args;
        let scope = self.scope;
        let state=match epoch {
            Some(e)=>format!("SELECT key_column,next_chunk,after_key,complete::text,snapshot_name
                FROM {scope}.native_snapshot_copier_progress({args},{e},{source})"),
            None=>format!("SELECT key_column,next_chunk,after_key,verified::text,snapshot_name,row_count,terminal::text
                FROM {scope}.native_snapshot_verifier_progress({args},{source})"),
        };
        let relation = one(read_snapshot(
            reader,
            &format!(
                "SELECT n.nspname,c.relname FROM pg_class c JOIN pg_namespace n
            ON c.relnamespace=n.oid WHERE c.oid={source} AND c.relkind='r'"
            ),
        )?)?;
        let table = format!(
            "{}.{}",
            ident(field(&relation, 0)?),
            ident(field(&relation, 1)?)
        );
        loop {
            let progress = one(control.simple_query(&state)?)?;
            if field(&progress, 4)? != self.snapshot {
                return Err("snapshot changed during copy".into());
            }
            match field(&progress, 3)? {
                "true" => return Ok(()),
                "false" => (),
                _ => return Err("invalid snapshot progress".into()),
            }
            let key = field(&progress, 0)?;
            let chunk: u64 = field(&progress, 1)?.parse()?;
            let (predicate, after) = lower_bound(progress[2].as_deref(), key)?;
            let size = match epoch {
                Some(_) => self.size,
                None => field(&progress, 5)?.parse::<usize>()?,
            };
            if size > self.size {
                return Err("oversized verification receipt".into());
            }
            // Stop encoding at the first overflow. A key-only lookahead
            // distinguishes a full terminal page from one with more rows.
            let page = one(read_snapshot(
                reader,
                &format!(
                    "WITH RECURSIVE page(k,item,bytes,rn) AS (
                    (SELECT t.{key},j.item,octet_length(j.item)::bigint+2,1
                     FROM (SELECT * FROM ONLY {table} {predicate} ORDER BY {key} LIMIT 1) t
                     CROSS JOIN LATERAL (SELECT to_jsonb(t.*)::text AS item OFFSET 0) j)
                    UNION ALL
                    SELECT n.k,n.item,p.bytes+octet_length(n.item)+2,p.rn+1
                    FROM page p CROSS JOIN LATERAL (
                        SELECT t.{key} AS k,to_jsonb(t.*)::text AS item
                        FROM (SELECT * FROM ONLY {table} WHERE {key}>p.k
                              ORDER BY {key} LIMIT 1) t
                    ) n WHERE p.bytes<=1048576 AND p.rn<{size}
                )
                SELECT coalesce('[' || string_agg(item,', ' ORDER BY k)
                    FILTER (WHERE bytes<=1048576) || ']','[]'),
                    count(*) FILTER (WHERE bytes<=1048576),
                    count(*) + CASE WHEN EXISTS (
                        SELECT FROM ONLY {table} t WHERE t.{key}>(SELECT max(k) FROM page)
                    ) THEN 1 ELSE 0 END FROM page",
                    key = ident(key)
                ),
            )?)?;
            let count: usize = field(&page, 1)?.parse()?;
            let available: usize = field(&page, 2)?.parse()?;
            let terminal = count == available;
            if count == 0 && !terminal {
                return Err("snapshot row exceeds staging page limit".into());
            }
            let rows = sql_literal(field(&page, 0)?);
            let statement = match epoch {
                Some(e) => format!(
                    "SELECT {scope}.stage_native_snapshot_chunk({args},{e},{source},{chunk},{after},{rows}::jsonb,{terminal})::text"
                ),
                None => {
                    if count != size || field(&progress, 6)? != terminal.to_string() {
                        return Err("verification page differs from receipt".into());
                    }
                    format!(
                        "SELECT {scope}.verify_native_snapshot_chunk({args},{source},{chunk},{after},{rows}::jsonb)::text"
                    )
                }
            };
            if value(control, &statement)? != "true" {
                return Err("keeper page refused".into());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admission_selects_scalar_or_combined_reservation() {
        let mut keeper = Keeper {
            scope: "lake_direct_123",
            subscription: 123,
            generation: 2,
            sources: &[765],
            guard_pid: 30,
            exporter_pid: 40,
            max_rows: 250_000,
            max_bytes: 134_217_728,
            size: 1024,
        };
        let (first, statement) = keeper.admission("123,2").unwrap();
        assert_eq!(first, 765);
        assert_eq!(
            statement,
            "SELECT attempt_id,exporter_slot FROM lake_direct_123.admit_native_snapshot_keeper(123,2,30,765,40,250000,134217728)"
        );
        keeper.sources = &[765, 766, 767];
        let (first, statement) = keeper.admission("123,2").unwrap();
        assert_eq!(first, 765);
        assert_eq!(
            statement,
            "SELECT attempt_id,exporter_slot FROM lake_direct_123.admit_native_snapshot_keepers(123,2,30,ARRAY[765,766,767]::oid[],40,250000,134217728)"
        );
        keeper.sources = &[];
        assert!(keeper.admission("123,2").is_err());
    }

    #[test]
    fn verification_replaces_only_disconnected_readers_with_a_fixed_budget() {
        for failures in [0, 1, 2, 3] {
            let mut calls = 0;
            let result = verify_with_replacement(|| {
                calls += 1;
                if calls <= failures {
                    Err(ReaderDisconnected.into())
                } else {
                    Ok(())
                }
            });
            assert_eq!(result.is_ok(), failures < 3);
            assert_eq!(calls, (failures + 1).min(3));
        }
        for failure in [
            Error::Io(std::io::Error::from(std::io::ErrorKind::UnexpectedEof)),
            Error::Server("invalid export".into()),
            Error::Protocol("malformed receipt".into()),
        ] {
            let mut failure = Some(failure);
            assert!(verify_with_replacement(|| Err(failure.take().unwrap().into())).is_err());
        }
    }

    #[test]
    fn bounds_and_identifiers() {
        assert!(page_size(0).is_err());
        assert!(page_size(1025).is_err());
        assert_eq!(page_size(1024).unwrap(), 1024);
        assert_eq!(lower_bound(None, "id").unwrap().1, "NULL");
        assert_eq!(
            lower_bound(Some("-9223372036854775808"), "a\"b").unwrap().0,
            "WHERE \"a\"\"b\">'-9223372036854775808'::bigint"
        );
        assert!(lower_bound(Some("0 OR true"), "id").is_err());
    }
}
