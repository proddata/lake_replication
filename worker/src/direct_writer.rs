//! Direct publication. Only the receiver can select a feedback position.
use super::{PendingBatch, Result, direct_retry, direct_spill::Spill};
use lake_replication_worker::{
    pgoutput::Commit,
    sql::sql_literal,
    staging::{format_lsn, parse_lsn},
    wire::Client,
};
use sha2::{Digest, Sha256};
use std::{env, time::Instant};

pub(super) enum Input<'a> {
    Batch(&'a PendingBatch),
    Stream {
        store: &'a mut Spill,
        xid: u32,
        commit: Commit,
        chunk_limit: usize,
        row_limit: usize,
    },
}

pub(super) struct Stats {
    pub rows: u64,
    pub bytes: u64,
    pub chunks: u64,
}

#[derive(Clone)]
pub(super) struct Checkpoint {
    pub slot: String,
    pub publication: String,
    pub published: u64,
    pub system: String,
    pub timeline: String,
    pub commits: u64,
}

pub(super) trait Writer {
    // Only after acquiring ownership on a fresh connection. The streamed
    // receiver separately verifies the replay floor before starting decoding.
    fn recover(&mut self) -> Result<Checkpoint>;

    // Return success only for a confirmed commit. Any unresolved error stops
    // the receiver. Restart re-reads durable progress under the ownership lock.
    fn commit(
        &mut self,
        previous: u64,
        input: Input<'_>,
        tick: &mut dyn FnMut() -> Result<u64>,
    ) -> Result<Stats>;
}

pub(super) fn publish(
    writer: &mut impl Writer,
    input: Input<'_>,
    published: &mut u64,
    tick: &mut dyn FnMut() -> Result<u64>,
) -> Result<Stats> {
    let end = match &input {
        Input::Batch(batch) => batch.end_lsn,
        Input::Stream { commit, .. } => commit.end_lsn,
    };
    if end <= *published {
        return Err("stale direct publication".into());
    }
    let stats = writer.commit(*published, input, tick)?;
    *published = end;
    Ok(stats)
}

pub(super) struct Native<'a>(pub &'a mut Client, pub &'a str);
impl Writer for Native<'_> {
    fn recover(&mut self) -> Result<Checkpoint> {
        let schema = self.1;
        let state = self.0.simple_query(&format!("SELECT s.slot_name::text,s.publication::text,s.published_lsn::text,s.system_identifier,s.timeline::text,s.commits::text FROM {schema}.stream s JOIN pg_replication_slots r ON r.slot_name=s.slot_name WHERE s.id=1 AND r.plugin='pgoutput' AND r.database=current_database() AND NOT r.active AND NOT r.temporary AND r.invalidation_reason IS NULL AND coalesce(s.replay_lsn,s.published_lsn)<=s.published_lsn AND r.restart_lsn<=coalesce(s.replay_lsn,s.published_lsn) AND r.confirmed_flush_lsn<=coalesce(s.replay_lsn,s.published_lsn) AND s.system_identifier=(pg_control_system()).system_identifier::text AND s.timeline=(pg_control_checkpoint()).timeline_id AND s.database_oid=(SELECT oid FROM pg_database WHERE datname=current_database())"))?;
        let row = state
            .first()
            .ok_or("slot/history/identity cannot resume from direct checkpoint")?;
        let field = |n: usize| -> Result<&str> {
            row.get(n)
                .and_then(Option::as_deref)
                .ok_or("missing direct state field".into())
        };
        let slot = field(0)?.to_owned();
        let publication = field(1)?.to_owned();
        let published = parse_lsn(field(2)?)?;
        Ok(Checkpoint {
            slot,
            publication,
            published,
            system: field(3)?.to_owned(),
            timeline: field(4)?.to_owned(),
            commits: field(5)?.parse()?,
        })
    }
    fn commit(
        &mut self,
        previous: u64,
        input: Input<'_>,
        tick: &mut dyn FnMut() -> Result<u64>,
    ) -> Result<Stats> {
        match input {
            Input::Batch(batch) => {
                let payload = batch.payload();
                let query = format!(
                    "SELECT {}.publish({}::pg_lsn,{}::pg_lsn,{}::pg_lsn,{}::jsonb,{})::text",
                    self.1,
                    sql_literal(&format_lsn(previous)),
                    sql_literal(&format_lsn(batch.commit_lsn)),
                    sql_literal(&format_lsn(batch.end_lsn)),
                    sql_literal(&payload),
                    batch.len()
                );
                // Never acknowledge buffered input or an unknown COMMIT outcome.
                direct_retry::transaction(self.0, tick, |sink, _tick| {
                    if env::var("LAKE_DIRECT_TRACE_PHASES").as_deref() == Ok("1") {
                        // Diagnostic mode adds round trips; it is not a throughput benchmark.
                        for (phase, statement) in [
                            ("begin", "BEGIN"),
                            ("apply", query.as_str()),
                            ("commit", "COMMIT"),
                        ] {
                            let started = Instant::now();
                            sink.simple_query(statement)?;
                            eprintln!(
                                "direct_phase end_lsn={} phase={phase} elapsed_us={}",
                                format_lsn(batch.end_lsn),
                                started.elapsed().as_micros()
                            );
                        }
                    } else {
                        sink.simple_query(&format!("BEGIN; {query}; COMMIT"))?;
                    }
                    Ok(())
                })?;

                Ok(Stats {
                    rows: batch.rows as u64,
                    bytes: payload.len() as u64,
                    chunks: 1,
                })
            }
            Input::Stream {
                store,
                xid,
                commit,
                chunk_limit,
                row_limit,
            } => {
                let (total, bytes, chunks) = direct_retry::transaction(
                    self.0,
                    tick,
                    |sink, tick| {
                        sink.simple_query("BEGIN; SET LOCAL statement_timeout='30s'; SELECT id FROM lake_direct.stream WHERE id=1 FOR UPDATE")?;
                        let mut replay = store.replay(xid)?;
                        let mut chunk = String::from("[");
                        let mut rows = 0usize;
                        let mut total = 0u64;
                        let mut bytes = 0u64;
                        let mut chunks = 0u64;
                        let mut digest = Sha256::new();
                        while let Some((payload, count)) = replay.next()? {
                            if chunk.len() > 1
                                && (chunk.len() + payload.len() > chunk_limit
                                    || rows + count as usize > row_limit)
                            {
                                chunk.push(']');
                                sink.simple_query(&format!(
                                    "SELECT lake_direct.apply_payload({}::jsonb)",
                                    sql_literal(&chunk)
                                ))?;
                                tick()?;
                                chunks += 1;
                                chunk = String::from("[");
                                rows = 0;
                            }
                            digest.update((payload.len() as u64).to_be_bytes());
                            digest.update(payload.as_bytes());
                            bytes += payload.len() as u64;
                            total += u64::from(count);
                            if payload.len() > 2 {
                                if chunk.len() > 1 {
                                    chunk.push(',')
                                }
                                chunk.push_str(&payload[1..payload.len() - 1]);
                                rows += count as usize;
                            }
                        }
                        if chunk.len() > 1 {
                            chunk.push(']');
                            sink.simple_query(&format!(
                                "SELECT lake_direct.apply_payload({}::jsonb)",
                                sql_literal(&chunk)
                            ))?;
                            chunks += 1;
                        }
                        let digest = digest
                            .finalize()
                            .iter()
                            .map(|b| format!("{b:02x}"))
                            .collect::<String>();
                        sink.simple_query(&format!(
                            "SELECT lake_direct.finish_large({}::pg_lsn,{}::pg_lsn,{}::pg_lsn,{total},{bytes},{chunks},{}); COMMIT",
                            sql_literal(&format_lsn(previous)),
                            sql_literal(&format_lsn(commit.commit_lsn)),
                            sql_literal(&format_lsn(commit.end_lsn)),
                            sql_literal(&digest),
                        ))?;
                        Ok((total, bytes, chunks))
                    },
                )?;

                Ok(Stats {
                    rows: total,
                    bytes,
                    chunks,
                })
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    enum Outcome {
        Commit,
        Abort,
        LostReply,
    }
    struct Fake {
        durable: u64,
        outcome: Outcome,
        calls: usize,
    }
    impl Writer for Fake {
        fn recover(&mut self) -> Result<Checkpoint> {
            Ok(Checkpoint {
                slot: "test".into(),
                publication: "test".into(),
                published: self.durable,
                system: "1".into(),
                timeline: "1".into(),
                commits: 0,
            })
        }
        fn commit(
            &mut self,
            prior: u64,
            input: Input<'_>,
            _tick: &mut dyn FnMut() -> Result<u64>,
        ) -> Result<Stats> {
            self.calls += 1;
            assert_eq!(prior, self.durable);
            let Input::Batch(batch) = input else {
                panic!("expected ordered batch")
            };
            assert_eq!(batch.parts, ["[1,2]", "[3]"]);
            if matches!(self.outcome, Outcome::Abort) {
                return Err("aborted".into());
            }
            self.durable = batch.end_lsn;
            if matches!(self.outcome, Outcome::LostReply) {
                return Err("unknown commit".into());
            }
            Ok(Stats {
                rows: 3,
                bytes: 7,
                chunks: 1,
            })
        }
    }
    #[test]
    fn publication_progress_requires_success_or_recovery() {
        let batch = PendingBatch {
            parts: vec!["[1,2]".into(), "[3]".into()],
            end_lsn: 20,
            commit_lsn: 19,
            ..Default::default()
        };
        for outcome in [Outcome::Abort, Outcome::LostReply, Outcome::Commit] {
            let mut writer = Fake {
                durable: 10,
                outcome,
                calls: 0,
            };
            let mut published = 10;
            let result = publish(
                &mut writer,
                Input::Batch(&batch),
                &mut published,
                &mut || panic!("unexpected heartbeat"),
            );
            let confirmed = matches!(writer.outcome, Outcome::Commit);
            assert_eq!(result.is_ok(), confirmed);
            assert_eq!(published, if confirmed { 20 } else { 10 });
            published = writer.recover().unwrap().published;
            assert_eq!(
                published,
                if matches!(writer.outcome, Outcome::Abort) {
                    10
                } else {
                    20
                }
            );
            if published == 20 {
                assert!(
                    publish(
                        &mut writer,
                        Input::Batch(&batch),
                        &mut published,
                        &mut || panic!()
                    )
                    .is_err()
                );
                assert_eq!(writer.calls, 1);
            }
        }
    }
}
