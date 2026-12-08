use crate::errors::Error;
use crate::identity::utf8_client;
use bytes::{BufMut, BytesMut};
use std::collections::VecDeque;
use std::mem;
use std::time::Instant;

use crate::codec::TEXT_OID;
use crate::config::Address;
use crate::messages::*;
use crate::plugins::diagnostics::withhold_server_text;
use crate::pool::{ConnectionPool, PooledConnection};
use crate::query_router::QueryRouter;
use crate::scatter::{placeholders, Gather, Plan, Rows};
use crate::server::Server;
use crate::sql::{self, Statement};
use crate::two_phase;

use super::{
    Client, COPY_DATA, NEEDS_EVERY_ROW, NOT_AN_INTEGER, NOT_ONE_EXECUTE, NOT_ROWS_WITH_KEYS,
    NOT_SIMPLE_COPY, NOT_WITH_LISTS, SHARD_FAILED, SYNC_BYTES,
};

/// A statement for several shards: what each is sent, and what merges their
/// replies.
pub(super) struct Scatter {
    pub(super) gather: Gather,
    pub(super) parts: Vec<(usize, Part)>,
    /// The data the client sends next, if the statement is a COPY of it.
    pub(super) copy: Option<Copied>,
}

/// Where the data of a COPY goes.
pub(super) enum Copied {
    /// Each row to the shard of its sharding key.
    Rows(Rows),
    /// All of it to every shard.
    Whole,
}

/// What a shard is sent of a statement for several: the statement, or
/// what the shard runs of it, as an INSERT's rows that are its own.
pub(super) enum Part {
    Query(BytesMut),
    Batch(VecDeque<ExtendedProtocolData>),
}

/// A `batch` as a shard runs `part` in place of its statement: parsed
/// first, as the unnamed statement, and bound in place of the client's.
/// The parameters that `part` leaves out, as an INSERT's rows of other
/// shards, keep their numbers, as NULLs.
fn part_batch(
    batch: &VecDeque<ExtendedProtocolData>,
    part: &Statement,
    bind: &Bind,
    parse: &Parse,
) -> Option<VecDeque<ExtendedProtocolData>> {
    let used = placeholders(part);
    let mut params = bind.params();
    let mut types = parse.param_types().to_vec();
    types.resize(params.len(), 0);
    for (index, param_type) in types.iter_mut().enumerate() {
        if !used.contains(&(index as i64 + 1)) {
            params.set(index, params.format(index), None);
            // The server has nothing to infer its type from.
            if *param_type == 0 {
                *param_type = TEXT_OID;
            }
        }
    }

    let query = sql::to_sql(std::slice::from_ref(part)).ok()?;
    let parse = Parse::clone(parse)
        .named(String::new())
        .with_query(query)
        .with_appended_params(0, &types);
    let mut bind = bind.clone().with_params(params);
    bind.prepared_statement = String::new();
    let bind = BytesMut::try_from(bind).ok()?;

    let parse = ExtendedProtocolData::create_new_parse(parse.try_into().ok()?, None);
    let rest = batch.iter().map(|data| match data {
        ExtendedProtocolData::Parse { .. } => ExtendedProtocolData::Local {
            response: parse_complete(),
        },
        ExtendedProtocolData::Bind { .. } => {
            ExtendedProtocolData::create_new_bind(bind.clone(), None, None, None)
        }
        other => other.clone(),
    });
    Some(std::iter::once(parse).chain(rest).collect())
}

impl<S, T> Client<S, T>
where
    S: tokio::io::AsyncRead + std::marker::Unpin,
    T: tokio::io::AsyncWrite + std::marker::Unpin,
{
    /// Run a statement on several shards, and send the client the one reply
    /// made of theirs. Shards that write commit once all have written: an
    /// error before that rolls all of them back, and so does one of a
    /// commit, with `two_phase_commit`.
    pub(super) async fn scatter(
        &mut self,
        Scatter {
            mut gather,
            mut parts,
            copy,
        }: Scatter,
        query_router: &mut QueryRouter,
        pool: &ConnectionPool,
        replanned: bool,
    ) -> Result<(), Error> {
        // The servers that write, each in a transaction.
        let mut writers = Vec::new();
        // The name that all but the last prepare theirs under, with
        // `two_phase_commit`.
        let mut prepared = None;
        // Whether a shard had no server: the client was told.
        let mut refused = false;

        loop {
            // One server of each shard, and each part with its shard's.
            let mut servers: Vec<(PooledConnection, Address)> = Vec::new();
            let mut asked = Vec::new();
            for (shard, part) in mem::take(&mut parts) {
                let held = servers
                    .iter()
                    .position(|(_, address)| address.shard == shard);
                if held.is_none() {
                    let code = match part {
                        Part::Query(_) => b'Q',
                        Part::Batch(_) => b'S',
                    };
                    let beside = !servers.is_empty() || !writers.is_empty();
                    let Some(server) = self
                        .take(query_router, pool, Some(shard), code, replanned, beside)
                        .await?
                    else {
                        refused = true;
                        break;
                    };
                    servers.push(server);
                }
                asked.push((held.unwrap_or(servers.len() - 1), part));
            }
            // No shard is sent its part if one of them has no server.
            if refused {
                gather.fail();
                for server in servers {
                    self.give_back(server).await?;
                }
                break;
            }

            let mut ask_prepared = None;
            let mut pending = vec![0usize; servers.len()];
            let replied = self
                .ask(
                    &mut gather,
                    asked,
                    &mut servers,
                    pool,
                    copy.is_some(),
                    &mut ask_prepared,
                    &mut pending,
                )
                .await;
            if let Err(Error::StatementTimeout) = &replied {
                if let Some(name) = ask_prepared.as_deref() {
                    two_phase::abort(&mut servers, name, &pending).await;
                }
            }
            if replied.is_err() {
                // A reply left unread would be the next client's.
                for (server, _) in &mut servers {
                    server.mark_bad("a shard's reply was not read");
                }
            }
            replied?;
            prepared = ask_prepared;
            for server in servers {
                match gather.writes() {
                    true => writers.push(server),
                    false => self.give_back(server).await?,
                }
            }

            // An answer made in pgcat may take more of the shards' rows.
            let asked = gather.ask().await.into_iter();
            parts.extend(asked.map(|(shard, query)| (shard, Part::Query(query))));
            if parts.is_empty() {
                break;
            }
        }

        // What follows ends the transactions of the shards that write,
        // unless they are the client's, which stay open. A shard's COMMIT
        // can fail too, as a deferred constraint does: so the error, if one
        // did.
        let mut copy_pending = Vec::new();
        let ended: Result<Option<BytesMut>, Error> = async {
            // Every shard waits for its data of the COPY.
            if let Some(copy) = copy {
                let end = match gather.failed() {
                    true => copy_fail(SHARD_FAILED),
                    false => {
                        self.copy_in(copy, query_router, &mut gather, &mut writers, pool)
                            .await?
                    }
                };
                // A shard that failed doesn't wait any more.
                for (server, address) in &mut writers {
                    if server.in_copy_mode() {
                        self.send_server_message(server, &end, address, pool)
                            .await?;
                    }
                }
                if let Some(name) = &prepared {
                    copy_pending = writers
                        .iter()
                        .map(|(server, _)| usize::from(server.in_copy_mode()))
                        .collect();
                    let last = writers.len().saturating_sub(1);
                    for (writer, pending) in copy_pending.iter_mut().enumerate() {
                        two_phase::prepare(&mut writers, writer, name).await?;
                        if writer < last {
                            *pending += 1;
                        }
                    }
                }
                for (i, (server, address)) in writers.iter_mut().enumerate() {
                    if server.in_copy_mode() {
                        self.gather_reply(&mut gather, server, address, pool)
                            .await?;
                        if let Some(count) = copy_pending.get_mut(i) {
                            *count = count.saturating_sub(1);
                        }
                    }
                }
            }

            match self.distributed {
                Some(_) => Ok(None),
                None => {
                    self.end(&mut writers, prepared.as_deref(), gather.failed(), pool)
                        .await
                }
            }
        }
        .await;
        if let Err(Error::StatementTimeout) = &ended {
            if let (Some(name), false) = (prepared.as_deref(), copy_pending.is_empty()) {
                two_phase::abort(&mut writers, name, &copy_pending).await;
            }
        }
        for mut writer in writers {
            // A transaction left open would be the next client's.
            if ended.is_err() {
                writer.0.mark_bad("a shard's transaction was not ended");
            }
            self.give_back(writer).await?;
        }
        let error = ended?;
        if refused {
            return Ok(());
        }

        // The answer pgcat makes of the shards' rows, or why it has none.
        while let Some(mut rows) = gather.rows().await {
            if self.withhold_server_text {
                withhold_server_text(&mut rows);
            }
            write_all_flush(&mut self.write, &rows).await?;
        }

        self.stats.query();
        if self.distributed.is_none() {
            self.stats.transaction();
        }
        let mut end = error.unwrap_or_else(|| gather.end());
        end.put(ready_for_query(false));
        write_all_flush(&mut self.write, &end).await
    }

    /// Sends each part of a statement to its shard's server, one of
    /// `servers`, and reads the replies, in the order of the parts.
    ///
    /// Shards that read are all sent their parts before any reply is read,
    /// so they run them at once, and so are the shards of a `copy`, which
    /// then wait for its rows. Shards that write rows take turns, in the
    /// order of the shards: at once, two statements could each wait on one
    /// shard for a row the other wrote on another, and no shard would know.
    ///
    /// A shard that writes begins a transaction first, unless it's in the
    /// client's. With `two_phase_commit`, all but the last prepare theirs
    /// under the name returned: right after their parts, or for a `copy`
    /// when the caller tells them to.
    #[allow(clippy::too_many_arguments)] // The state of one scatter, borrowed piecewise.
    async fn ask(
        &mut self,
        gather: &mut Gather,
        parts: Vec<(usize, Part)>,
        servers: &mut [(PooledConnection, Address)],
        pool: &ConnectionPool,
        copy: bool,
        prepared: &mut Option<String>,
        pending: &mut [usize],
    ) -> Result<(), Error> {
        // What each part sends its server, and the replies pgcat gives itself
        // to it, for when the shard's reply is read. A batch may have its
        // server prepare a statement first, and waits for that: so before
        // the server is sent anything that it replies to later.
        let mut sends = Vec::new();
        for (server, part) in parts {
            let (reference, address) = &mut servers[server];
            let query = match part {
                Part::Query(query) => Some(query),
                Part::Batch(batch) => {
                    self.extended_protocol_data_buffer = batch;
                    self.process_extended_protocol_buffer(reference, pool, address)
                        .await?;
                    self.buffer.put(&SYNC_BYTES[..]);
                    None
                }
            };
            if let Some(observer) = self.observer.as_deref_mut() {
                match query {
                    Some(_) => observer.send_query(),
                    None => observer.send_batch(),
                }
            }
            self.sending_statements(reference);
            let message = query.unwrap_or_else(|| mem::take(&mut self.buffer));
            let ahead = mem::take(&mut self.response_message_queue_buffer);
            sends.push((server, message, ahead, mem::take(&mut self.held_replies)));
        }
        // The shards' replies are read without observe_deallocate_in_reply, so
        // a DEALLOCATE ALL sent along with a scattered statement doesn't clear
        // the client's statements. What these batches recorded must not be
        // counted against the client's next reply either.
        self.batch_parses.clear();
        self.batch_answered = 0;
        self.batch_deallocated_at = None;
        self.batch_errored = false;

        let begins = gather.writes() && self.distributed.is_none();
        let two_phase = begins && pool.settings.two_phase_commit && servers.len() > 1;
        if begins {
            for (server, _) in servers.iter_mut() {
                server.send(&simple_query("BEGIN")).await?;
            }
        }
        if two_phase {
            two_phase::decide(servers).await?;
        }

        // How many parts are sent before their replies are read.
        let at_once = match gather.writes() && !copy {
            true => 1,
            false => sends.len().max(1),
        };
        let last = servers.len().saturating_sub(1);
        for (turn, parts) in sends.chunks_mut(at_once).enumerate() {
            let sent = Instant::now();
            for (server, message, ..) in parts.iter() {
                let (reference, address) = &mut servers[*server];
                self.send_server_message(reference, message, address, pool)
                    .await?;
                pending[*server] += 1;
            }
            // The replies to what came ahead of the first parts.
            if turn == 0 && begins {
                for (server, _) in servers.iter_mut() {
                    server.reply().await?;
                }
                // Without a decision, the client has its error ahead of
                // the first shard's reply, and the write fails.
                if two_phase {
                    match two_phase::decided(servers).await? {
                        Ok(name) => *prepared = Some(name),
                        Err(error) => parts[0].2.put(error),
                    }
                }
            }
            if let (Some(name), false) = (prepared.as_deref(), copy) {
                for (server, ..) in parts.iter() {
                    two_phase::prepare(servers, *server, name).await?;
                    if *server < last {
                        pending[*server] += 1;
                    }
                }
            }

            // Replies that merge are read together: more of the one whose
            // rows the client's next row waits for.
            while let Some(part) = gather.waits(parts.len()) {
                let (server, _, ahead, held) = &mut parts[part];
                let (reference, address) = &mut servers[*server];
                self.response_message_queue_buffer = mem::take(ahead);
                mem::swap(&mut self.held_replies, held);
                self.gather_chunk(gather, reference, address, pool).await?;
                mem::swap(&mut self.held_replies, held);
            }
            for (part, (server, _, ahead, held)) in parts.iter_mut().enumerate() {
                let (reference, address) = &mut servers[*server];
                // Closed, with the rest of a read that failed.
                if reference.is_bad() && gather.failed() && !gather.writes() {
                    continue;
                }
                if !gather.ended(part) {
                    self.response_message_queue_buffer = mem::take(ahead);
                    self.held_replies = mem::take(held);
                    self.gather_reply(gather, reference, address, pool).await?;
                }
                pending[*server] = pending[*server].saturating_sub(1);

                let application_name = self.server_parameters.get_application_name();
                let elapsed = sent.elapsed().as_millis() as u64;
                reference.stats().query(elapsed, application_name);
                reference.stats().transaction(application_name);
            }
        }
        Ok(())
    }

    /// Reads a shard's reply to what it was sent, to its end, and sends the
    /// client what it gets of it.
    async fn gather_reply(
        &mut self,
        gather: &mut Gather,
        server: &mut Server,
        address: &Address,
        pool: &ConnectionPool,
    ) -> Result<(), Error> {
        while self.gather_chunk(gather, server, address, pool).await? {}
        Ok(())
    }

    /// Reads as much of a shard's reply as it has sent, and sends the
    /// client what it gets of it. Returns whether to read on: the reply
    /// hasn't ended.
    async fn gather_chunk(
        &mut self,
        gather: &mut Gather,
        server: &mut Server,
        address: &Address,
        pool: &ConnectionPool,
    ) -> Result<bool, Error> {
        // The replies pgcat gives itself come ahead of the shard's.
        let mut response = mem::take(&mut self.response_message_queue_buffer);
        let chunk = self
            .receive_server_message(server, address, pool, &self.stats.clone())
            .await?;
        response.put(self.splice_held_replies(chunk, server)?);
        let reply = match gather.reply(&response) {
            Ok(reply) => write_all_flush(&mut self.write, &reply).await,
            Err(err) => Err(err),
        };
        // The rest of the shard's reply is still to come.
        if let Err(err) = reply {
            server.mark_bad(&err.to_string());
            return Err(err);
        }
        // The rest of a read that failed isn't read: closing the server
        // stops the shard. Not one of the client's transaction, which
        // may roll back to a savepoint and go on.
        let closes = !gather.writes() && self.distributed.is_none();
        let stopped = server.is_data_available() && gather.failed() && closes;
        if stopped {
            server.mark_bad("a reply that failed was not read to its end");
        }
        Ok(server.is_data_available() && !stopped)
    }

    /// Asks the client for the data of a COPY, and sends each shard, in the
    /// order of `writers`, the rows of its sharding keys, or all of it.
    /// Returns what ends the data for every shard: the client's CopyDone or
    /// CopyFail, or a CopyFail for data pgcat can't split, which the client
    /// is told.
    async fn copy_in(
        &mut self,
        mut copy: Copied,
        query_router: &QueryRouter,
        gather: &mut Gather,
        writers: &mut [(PooledConnection, Address)],
        pool: &ConnectionPool,
    ) -> Result<BytesMut, Error> {
        write_all_flush(&mut self.write, &gather.copy_in()).await?;

        let shard_of = |key: &[u8]| query_router.shard_of_text(key);
        let mut shards = vec![BytesMut::new(); writers.len()];
        let mut failure = None;
        let end = loop {
            let message = read_message(&mut self.read).await?;
            let last = match message[0] {
                b'd' => false,
                b'c' => true,
                b'f' => break message,
                // Flush and Sync say nothing in a COPY.
                b'H' | b'S' => continue,
                code => {
                    let code = char::from(code);
                    let unexpected = format!("message {code} in the data of a COPY");
                    return Err(Error::ProtocolSyncError(unexpected));
                }
            };
            // The client sends the rest of its data all the same.
            if failure.is_none() {
                let data = &message[5..];
                failure = match &mut copy {
                    Copied::Whole => {
                        shards.iter_mut().for_each(|shard| shard.put(data));
                        None
                    }
                    Copied::Rows(rows) if last => rows.end(shard_of, &mut shards).err(),
                    Copied::Rows(rows) => rows.read(data, shard_of, &mut shards).err(),
                };
                for ((server, address), data) in writers.iter_mut().zip(&mut shards) {
                    if data.len() >= COPY_DATA || last && !data.is_empty() {
                        let data = copy_data(&data.split());
                        self.send_server_message(server, &data, address, pool)
                            .await?;
                    }
                }
            }
            if last {
                break message;
            }
        };

        let Some((code, why)) = failure else {
            return Ok(end);
        };
        let error = error_message(&with_sqlstate(code, why));
        write_all_flush(&mut self.write, &error).await?;
        gather.fail();
        Ok(copy_fail(why))
    }

    /// How the buffered batch runs on several shards, if a Bind of it has to.
    /// `Err` is why it can't: each shard's server is taken in turn, so only
    /// one statement, bound once, executed once at the end and `alone`
    /// (ended by Sync, with no server held) can.
    pub(super) fn scatter_batch(
        &mut self,
        alone: bool,
        query_router: &QueryRouter,
    ) -> Result<Option<Scatter>, &'static str> {
        let Some(plan) = self.scatter.take() else {
            return Ok(None);
        };
        let plan = plan?;
        // The client's data would come after the batch.
        if matches!(plan, Plan::Copy(_) | Plan::Replicate { copy: true }) {
            return Err(NOT_SIMPLE_COPY);
        }

        let (mut binds, mut fetches, mut described) = (vec![], vec![], false);
        for (index, data) in self.extended_protocol_data_buffer.iter().enumerate() {
            match data {
                // The client would get the reply to what follows the Execute
                // before the end of the Execute's.
                _ if !fetches.is_empty() => return Err(NOT_ONE_EXECUTE),
                ExtendedProtocolData::Parse { .. } | ExtendedProtocolData::Close { .. } => (),
                ExtendedProtocolData::Bind {
                    data,
                    metadata: Some(statement),
                    plan: None,
                    lists,
                } => binds.push((index, data, statement, lists.is_some())),
                // Of the portal.
                ExtendedProtocolData::Describe {
                    data, plan: None, ..
                } if data.get(5) == Some(&b'P') => described = true,
                // Its row limit ends it.
                ExtendedProtocolData::Execute { data } => {
                    fetches.extend(data.last_chunk().map(|rows| i32::from_be_bytes(*rows)))
                }
                _ => return Err(NOT_ONE_EXECUTE),
            }
        }
        let (&[(index, bound, statement, listed)], &[fetch], true) =
            (&binds[..], &fetches[..], alone && self.transaction_mode)
        else {
            return Err(NOT_ONE_EXECUTE);
        };
        let (statement, parse) = (statement.clone(), statement.1.clone());
        let mut bind = Bind::try_from(bound).map_err(|_| NOT_ONE_EXECUTE)?;
        let shards = query_router
            .parts(&plan, Some((bound, parse.param_types())))
            .ok_or(NOT_ROWS_WITH_KEYS)?;

        let combines = matches!(plan, Plan::Combine(_) | Plan::Sorted(_));
        let local = matches!(plan, Plan::DataFusion);
        let sorted = match &plan {
            // The client's SQL, which is sorted, or answered in pgcat,
            // isn't the statement's.
            Plan::Sorted(_) | Plan::DataFusion if listed => return Err(NOT_WITH_LISTS),
            Plan::Sorted(sorted) => Some(sorted.clone()),
            _ => None,
        };
        let gather = match plan {
            // Their text is put in order as UTF-8, which only such a
            // client's is.
            Plan::DataFusion | Plan::Sorted(_) if !utf8_client(&self.server_parameters) => None,
            Plan::DataFusion => {
                let local =
                    query_router.local(parse.query(), self.server_parameters.get("TimeZone"));
                local.map(|local| Gather::local(local.bind(bind.params(), fetch), described))
            }
            plan => Gather::new(plan, bind.params().result_formats(), described)
                .map(|gather| gather.holding(query_router.pool_settings().scatter_memory_limit)),
        };
        let gather = gather.ok_or(NEEDS_EVERY_ROW)?;
        let gather = (gather.bound(&bind.params(), &statement.1.types())).ok_or(NOT_AN_INTEGER)?;
        let gather = gather.fetching(fetch);
        // The router has read the client's values.
        if let Some(why) = self.pack_in_lists().map_err(|_| NOT_ONE_EXECUTE)? {
            return Err(why);
        }
        let batch = &mut self.extended_protocol_data_buffer;
        if let Some(sorted) = sorted {
            // The shards' rows end with what they sort by. One format, or
            // none, is every column's.
            let mut params = bind.params();
            let mut formats = params.result_formats().to_vec();
            if formats.len() > 1 {
                formats.resize(formats.len() + sorted.keys(), 0);
                params.set_result_formats(formats);
                bind = bind.with_params(params);
            }
            // The rows the client fetches may be any shard's.
            for data in batch.iter_mut() {
                if let ExtendedProtocolData::Execute { data } = data {
                    if let Some(rows) = data.last_chunk_mut() {
                        *rows = sorted.fetch(fetch).to_be_bytes();
                    }
                }
            }
        }
        // No shard runs a statement that pgcat answers: one says the types
        // of its parameters and of its columns instead.
        if local {
            let describe = Describe::empty_new().rename(&parse.name);
            let describe = BytesMut::try_from(describe).map_err(|_| NOT_ONE_EXECUTE)?;
            for data in batch.iter_mut() {
                if let ExtendedProtocolData::Execute { data: execute } = data {
                    // A shard would say that the portal isn't one.
                    let portal = execute.get(5..execute.len().saturating_sub(5));
                    if portal != Some(bind.portal().as_bytes()) {
                        return Err(NOT_ONE_EXECUTE);
                    }
                    *data = ExtendedProtocolData::create_new_describe(
                        describe.clone(),
                        Some(statement.clone()),
                        None,
                        None,
                    );
                }
            }
        }
        // Each shard says the types of the values to combine, or to merge by.
        if combines && !described {
            let mut describe = Describe::empty_new().rename(bind.portal());
            describe.target = 'P';
            let describe = BytesMut::try_from(describe).map_err(|_| NOT_ONE_EXECUTE)?;
            batch.insert(
                index + 1,
                ExtendedProtocolData::create_new_describe(describe, None, None, None),
            );
        }

        let parts = shards.into_iter().map(|(shard, rows)| {
            let batch = match rows {
                // A shard's rows are sent as the client's SQL, whose
                // parameters aren't the cached statement's.
                Some(_) if listed => return None,
                Some(insert) => part_batch(batch, &insert, &bind, &parse)?,
                None => batch.clone(),
            };
            Some((shard, Part::Batch(batch)))
        });
        let parts = parts.collect::<Option<_>>().ok_or(NOT_ROWS_WITH_KEYS)?;
        Ok(Some(Scatter {
            gather,
            parts,
            copy: None,
        }))
    }
}
