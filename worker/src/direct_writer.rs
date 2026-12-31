//! Direct publication. Only the receiver can select a feedback position.
use super::{PendingBatch, Result, direct_retry};
use lake_replication_worker::{
    direct_spill::Spill,
    pgoutput::Commit,
    sql::sql_literal,
    staging::{format_lsn, parse_lsn},
    wire::Client,
};
use sha2::{Digest, Sha256};
use std::{env, time::Instant};

pub(super) enum Input<'a, 'coordinator> {
    Batch(&'a PendingBatch),
    Stream {
        store: &'a mut Spill<'coordinator>,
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
        input: Input<'_, '_>,
        tick: &mut dyn FnMut() -> Result<u64>,
    ) -> Result<Stats>;
}

pub(super) fn publish(
    writer: &mut impl Writer,
    input: Input<'_, '_>,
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

fn managed_stream_step(sink: &mut Client, query: &str, operation: &str) -> Result<()> {
    let rows = sink.simple_query(query)?;
    if rows.len() == 1 && matches!(rows[0].as_slice(), [Some(value)] if value == "true") {
        return Ok(());
    }
    Err(format!("{operation} did not confirm the streamed publication step").into())
}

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
        input: Input<'_, '_>,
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
                let schema = self.1;
                let managed = schema != "lake_direct";
                let previous = sql_literal(&format_lsn(previous));
                let apply_chunk = |sink: &mut Client, chunk: &str| -> Result<()> {
                    let payload = sql_literal(chunk);
                    if managed {
                        managed_stream_step(
                            sink,
                            &format!("SELECT {schema}.stream_apply({payload}::jsonb)::text"),
                            "stream apply",
                        )
                    } else {
                        sink.simple_query(&format!(
                            "SELECT lake_direct.apply_payload({payload}::jsonb)"
                        ))?;
                        Ok(())
                    }
                };
                let (total, bytes, chunks) = direct_retry::transaction(
                    self.0,
                    tick,
                    |sink, tick| {
                        if managed {
                            managed_stream_step(
                                sink,
                                &format!(
                                    "BEGIN; SET LOCAL statement_timeout='30s'; SELECT {schema}.stream_begin({previous}::pg_lsn)::text"
                                ),
                                "stream begin",
                            )?;
                        } else {
                            sink.simple_query("BEGIN; SET LOCAL statement_timeout='30s'; SELECT id FROM lake_direct.stream WHERE id=1 FOR UPDATE")?;
                        }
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
                                apply_chunk(sink, &chunk)?;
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
                            apply_chunk(sink, &chunk)?;
                            chunks += 1;
                        }
                        let digest = digest
                            .finalize()
                            .iter()
                            .map(|b| format!("{b:02x}"))
                            .collect::<String>();
                        let commit_lsn = sql_literal(&format_lsn(commit.commit_lsn));
                        let end_lsn = sql_literal(&format_lsn(commit.end_lsn));
                        let digest = sql_literal(&digest);
                        if managed {
                            managed_stream_step(
                                sink,
                                &format!(
                                    "SELECT {schema}.stream_finish({previous}::pg_lsn,{commit_lsn}::pg_lsn,{end_lsn}::pg_lsn,{total}::bigint,{bytes}::bigint,{chunks}::bigint,{digest}::text)::text"
                                ),
                                "stream finish",
                            )?;
                            sink.simple_query("COMMIT")?;
                        } else {
                            sink.simple_query(&format!(
                                "SELECT lake_direct.finish_large({previous}::pg_lsn,{commit_lsn}::pg_lsn,{end_lsn}::pg_lsn,{total},{bytes},{chunks},{digest}); COMMIT"
                            ))?;
                        }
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
    use std::{
        fs,
        io::{Read, Write},
        net::{TcpListener, TcpStream},
        sync::atomic::{AtomicU64, Ordering},
        thread,
        time::Duration,
    };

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
            input: Input<'_, '_>,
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

    #[derive(Clone, Copy)]
    enum Reply {
        Confirm,
        Refuse,
        Commit,
        Disconnect,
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

    fn stream_sink(steps: Vec<(&'static str, Reply)>) -> (Client, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            packet(&mut stream);
            message(&mut stream, b'R', &0u32.to_be_bytes());
            message(&mut stream, b'Z', b"I");
            for (sql, reply) in steps {
                let mut tag = [0];
                stream.read_exact(&mut tag).unwrap();
                assert_eq!(tag, [b'Q']);
                let mut body = packet(&mut stream);
                assert_eq!(body.pop(), Some(0));
                assert_eq!(body, sql.as_bytes());
                match reply {
                    Reply::Confirm | Reply::Refuse => {
                        let value = if matches!(reply, Reply::Confirm) {
                            "true"
                        } else {
                            "false"
                        };
                        let mut row = 1u16.to_be_bytes().to_vec();
                        row.extend_from_slice(&(value.len() as u32).to_be_bytes());
                        row.extend_from_slice(value.as_bytes());
                        message(&mut stream, b'D', &row);
                        message(&mut stream, b'C', b"SELECT 1\0");
                        message(&mut stream, b'Z', b"T");
                    }
                    Reply::Commit => {
                        message(&mut stream, b'C', b"COMMIT\0");
                        message(&mut stream, b'Z', b"I");
                    }
                    Reply::Disconnect => return,
                }
            }
            assert_eq!(stream.read(&mut [0]).unwrap(), 0, "unexpected extra query");
        });
        (
            Client::connect(address, "worker", "db", false).unwrap(),
            server,
        )
    }

    #[test]
    fn managed_stream_confirms_scoped_steps_before_advancing() {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let root = env::temp_dir().join(format!(
            "direct-writer-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let mut store = Spill::open(&root, "writer", 1024, 1, 128).unwrap();
        store.start(42).unwrap();
        store.append(42, "[1]", 1).unwrap();
        store.append(42, "[2]", 1).unwrap();
        for outcome in [Reply::Commit, Reply::Refuse, Reply::Disconnect] {
            let mut steps = vec![
                (
                    "BEGIN; SET LOCAL statement_timeout='30s'; SELECT lake_direct_42.stream_begin(E'0/A'::pg_lsn)::text",
                    Reply::Confirm,
                ),
                (
                    "SELECT lake_direct_42.stream_apply(E'[1]'::jsonb)::text",
                    Reply::Confirm,
                ),
                (
                    "SELECT lake_direct_42.stream_apply(E'[2]'::jsonb)::text",
                    Reply::Confirm,
                ),
                (
                    "SELECT lake_direct_42.stream_finish(E'0/A'::pg_lsn,E'0/13'::pg_lsn,E'0/14'::pg_lsn,2::bigint,6::bigint,2::bigint,E'1f6f51f38e0b4c65e1f19204da4192a0b028943a9a1c33b7ca879eb4dc1b5f9e'::text)::text",
                    if matches!(outcome, Reply::Refuse) {
                        Reply::Refuse
                    } else {
                        Reply::Confirm
                    },
                ),
            ];
            if !matches!(outcome, Reply::Refuse) {
                steps.push(("COMMIT", outcome));
            }
            let (mut sink, server) = stream_sink(steps);
            let mut published = 10;
            let mut ticks = 0;
            let result = publish(
                &mut Native(&mut sink, "lake_direct_42"),
                Input::Stream {
                    store: &mut store,
                    xid: 42,
                    commit: Commit {
                        flags: 0,
                        commit_lsn: 19,
                        end_lsn: 20,
                        commit_time_micros: 0,
                    },
                    chunk_limit: 128,
                    row_limit: 1,
                },
                &mut published,
                &mut || {
                    ticks += 1;
                    Ok(5)
                },
            );
            drop(sink);
            server.join().unwrap();
            assert_eq!(ticks, 1);
            if matches!(outcome, Reply::Commit) {
                let stats = result.unwrap();
                assert_eq!((stats.rows, stats.bytes, stats.chunks), (2, 6, 2));
                assert_eq!(published, 20);
            } else {
                assert!(result.is_err());
                assert_eq!(published, 10);
            }
        }
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }
}
