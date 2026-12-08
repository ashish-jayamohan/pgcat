use crate::errors::Error;
use bytes::{BufMut, BytesMut};

use crate::config::Address;
use crate::distributed::{Control, Distributed};
use crate::messages::*;
use crate::plugins::diagnostics::withhold_server_text;
use crate::plugins::UNSUPPORTED;
use crate::pool::{ConnectionPool, PooledConnection};
use crate::query_router::QueryRouter;
use crate::two_phase;

use super::{
    Client, ABORTED, COMMIT_LOST, IN_FAILED_TRANSACTION, NOT_ON_EVERY_SHARD, NO_SAVEPOINT,
    PARTLY_COMMITTED, POOL_CHANGED, ROLLED_BACK, SHARD_LOST,
};

impl<S, T> Client<S, T>
where
    S: tokio::io::AsyncRead + std::marker::Unpin,
    T: tokio::io::AsyncWrite + std::marker::Unpin,
{
    /// A transaction pgcat keeps is on the shards of the pool it began on,
    /// and is routed as that pool routes: its session can't follow a reload
    /// that changes the pool, and ends with it.
    pub(super) async fn same_pool(&mut self, pool: &ConnectionPool) -> Result<(), Error> {
        match &self.distributed {
            Some(transaction) if transaction.pool != pool.config_hash => {
                self.end_session_refused(&with_sqlstate(UNSUPPORTED, POOL_CHANGED))
                    .await?;
                Err(Error::ClientError(POOL_CHANGED.into()))
            }
            _ => Ok(()),
        }
    }

    /// Whether what the client says about its transaction is pgcat's to run:
    /// in a transaction pgcat keeps, or to begin one, where a statement may
    /// be for any shard. Not where plugins have hooks to run on a server.
    pub(super) fn keeps(&self, control: &Control, query_router: &QueryRouter) -> bool {
        let begins = matches!(control, Control::Begin(_))
            && self.transaction_mode
            && query_router.scatters()
            && !query_router.plugins_enabled();
        self.distributed.is_some() || begins
    }

    /// Runs what the client's `message` says about the transaction pgcat
    /// keeps for it, on every shard the transaction has reached, and answers
    /// it: with ReadyForQuery if `sync`, as a Sync or a simple query is.
    pub(super) async fn control(
        &mut self,
        control: Control,
        sql: String,
        sync: bool,
        pool: &ConnectionPool,
    ) -> Result<(), Error> {
        // `keeps`: with none, this is its BEGIN.
        let begin = || Distributed::new(&sql, pool.config_hash);
        let transaction = self.distributed.get_or_insert_with(begin);
        let failed = *self.write.transaction.get_or_insert(b'T') == b'E';

        let no_savepoint = |name: &str| {
            let error = format!("savepoint \"{name}\" does not exist");
            Err(with_sqlstate(NO_SAVEPOINT, &error))
        };
        let done = match control {
            Control::Commit => return self.end_transaction(!failed, pool).await,
            Control::Rollback => return self.end_transaction(false, pool).await,
            Control::RollbackTo(name) => match transaction.rollback_to(&name) {
                true if transaction.lost() => Err(with_sqlstate(IN_FAILED_TRANSACTION, SHARD_LOST)),
                // What failed is rolled back.
                true => {
                    self.write.transaction = Some(b'T');
                    Ok("ROLLBACK")
                }
                false => no_savepoint(&name),
            },
            _ if failed => Err(with_sqlstate(IN_FAILED_TRANSACTION, ABORTED)),
            // No shard has anything to run: of one already begun, Postgres
            // only warns.
            Control::Begin(tag) if !sync => {
                return write_all_flush(&mut self.write, &command_complete(tag)).await
            }
            Control::Begin(tag) => return custom_protocol_response_ok(&mut self.write, tag).await,
            Control::Savepoint(name) => {
                transaction.log(Some(name), &sql);
                Ok("SAVEPOINT")
            }
            Control::Release(name) => match transaction.release(&name) {
                true => Ok("RELEASE"),
                false => no_savepoint(&name),
            },
            Control::Set { tag, session } => {
                transaction.log(None, &sql);
                transaction.session |= session;
                Ok(tag)
            }
            Control::Other => Err(with_sqlstate(UNSUPPORTED, NOT_ON_EVERY_SHARD)),
        };
        let tag = match done {
            Ok(tag) => tag,
            Err(error) => return self.refuse_query(&error, None).await,
        };

        for (server, _) in &mut transaction.held {
            if let Some(mut error) = server.run_statement(&sql).await? {
                if self.withhold_server_text {
                    withhold_server_text(&mut error);
                }
                error.put(ready_for_query(true));
                return write_all_flush(&mut self.write, &error).await;
            }
        }
        custom_protocol_response_ok(&mut self.write, tag).await
    }

    /// Ends the transaction pgcat keeps for the client on every shard it has
    /// reached, and tells the client how. It's committed, on all of them or
    /// none with `two_phase_commit`. If a shard's part isn't there to
    /// `commit`, all are rolled back, and the client is told so.
    async fn end_transaction(&mut self, commit: bool, pool: &ConnectionPool) -> Result<(), Error> {
        let Some(Distributed {
            mut held, session, ..
        }) = self.distributed.take()
        else {
            return Ok(());
        };
        self.write.transaction = None;
        // `give_back` fails the transaction when a shard's part does, so
        // this isn't expected: it keeps a COMMIT from committing a part.
        let part_lost =
            |(server, _): &(PooledConnection, Address)| server.transaction_status() != b'T';
        let lost = commit && held.iter().any(part_lost);
        let commit = commit && !lost;

        let ended = async {
            let mut prepared = None;
            if commit
                && held.len() > 1
                && pool.settings.two_phase_commit
                && two_phase::several_wrote(&mut held).await?
            {
                two_phase::decide(&mut held).await?;
                match two_phase::decided(&mut held).await? {
                    Ok(name) => prepared = Some(name),
                    // No shard has prepared: all roll back.
                    Err(error) => {
                        return self
                            .end(&mut held, None, true, pool)
                            .await
                            .map(|_| Some(error))
                    }
                }
            }
            if let Some(name) = &prepared {
                for shard in 0..held.len() {
                    two_phase::prepare(&mut held, shard, name).await?;
                }
            }
            self.end(&mut held, prepared.as_deref(), !commit, pool)
                .await
        }
        .await;
        for (mut server, _) in held {
            // A transaction left open would be the next client's.
            if ended.is_err() {
                server.mark_bad("a shard's transaction was not ended");
            }
            if session {
                server.mark_session_set();
            }
            self.check_in(&mut server).await?;
        }

        self.stats.transaction();
        let mut reply = match ended? {
            Some(error) => error,
            None if lost => error_message(&with_sqlstate(ROLLED_BACK, COMMIT_LOST)),
            None => command_complete(if commit { "COMMIT" } else { "ROLLBACK" }),
        };
        reply.put(ready_for_query(false));
        write_all_flush(&mut self.write, &reply).await
    }

    /// Ends the transactions of `writers`: commits them, or rolls them back
    /// if a write `failed`. With the name they `prepared` theirs under, all
    /// commit or none does. Returns the client's error, if a shard couldn't
    /// commit.
    pub(super) async fn end(
        &self,
        writers: &mut [(PooledConnection, Address)],
        prepared: Option<&str>,
        failed: bool,
        pool: &ConnectionPool,
    ) -> Result<Option<BytesMut>, Error> {
        let mut error = None;
        let mut committed = 0;
        if let Some(name) = prepared {
            let timeout = match pool.settings.user.statement_timeout {
                0 => None,
                ms => Some(std::time::Duration::from_millis(ms)),
            };
            error = two_phase::commit(writers, name, failed, timeout).await?;
        }
        for (server, _) in writers.iter_mut() {
            // The two phases have ended every shard's. One that's closed
            // rolls back with its connection.
            let rolls_back = failed || error.is_some();
            if !server.in_transaction() || (rolls_back && server.is_bad()) {
                continue;
            }
            if rolls_back {
                server.query("ROLLBACK").await?;
            } else {
                error = server.run_statement("COMMIT").await?;
                committed += usize::from(error.is_none());
            }
        }
        Ok(error.map(|mut error| match committed {
            // Nothing is committed: the client gets the shard's error.
            0 => {
                if self.withhold_server_text {
                    withhold_server_text(&mut error);
                }
                error
            }
            _ => {
                let partly = format!(
                    "{committed} shards committed their rows before another failed to: its rows and the rows of the shards after it are not there"
                );
                error_message(&with_sqlstate(PARTLY_COMMITTED, &partly))
            }
        }))
    }

    /// Whether the buffered batch only parses what ends a failed transaction,
    /// which Postgres parses in one too.
    pub(super) fn parses_ends(&self, query_router: &QueryRouter) -> bool {
        let ends = |data: &ExtendedProtocolData| {
            let ExtendedProtocolData::Parse { data, .. } = data else {
                return false;
            };
            let control = query_router
                .parse(data)
                .ok()
                .and_then(|ast| Control::of(&ast));
            matches!(
                control,
                Some(Control::Commit | Control::Rollback | Control::RollbackTo(_))
            )
        };
        let batch = &self.extended_protocol_data_buffer;
        !batch.is_empty() && batch.iter().all(ends)
    }

    /// The SQL of the buffered batch if it's one statement, bound once and
    /// executed once, as a client sends a statement pgcat may keep
    /// (`batch_control`).
    pub(super) fn batch_statement(&self) -> Option<String> {
        let (mut sql, mut executes) = (None, 0);
        for data in &self.extended_protocol_data_buffer {
            match data {
                ExtendedProtocolData::Parse { .. } | ExtendedProtocolData::Describe { .. } => (),
                ExtendedProtocolData::Bind {
                    metadata: Some((_, parse, _)),
                    ..
                } if sql.is_none() => sql = Some(parse.query().to_string()),
                ExtendedProtocolData::Execute { .. } => executes += 1,
                _ => return None,
            }
        }
        sql.filter(|_| executes == 1)
    }

    /// Runs the buffered batch, one statement about the transaction pgcat
    /// keeps, as a simple query of its `sql` is run: pgcat answers the
    /// batch's other messages first.
    pub(super) async fn control_batch(
        &mut self,
        control: Control,
        sql: String,
        sync: bool,
        pool: &ConnectionPool,
    ) -> Result<(), Error> {
        for data in self.extended_protocol_data_buffer.iter_mut() {
            let response = match data {
                ExtendedProtocolData::Parse { .. } => parse_complete(),
                ExtendedProtocolData::Bind { .. } => bind_complete(),
                // Of the statement: it has no parameters.
                ExtendedProtocolData::Describe { data, .. } if data.get(5) == Some(&b'S') => {
                    let mut response = parameter_description(&[]);
                    response.put(no_data());
                    response
                }
                ExtendedProtocolData::Describe { .. } => no_data(),
                // Its reply is the statement's.
                _ => BytesMut::new(),
            };
            *data = ExtendedProtocolData::create_new_local(response);
        }
        self.batch_begins = false;
        self.finish_batch_without_server(false, None).await?;
        self.control(control, sql, sync, pool).await
    }

    /// The shard the batch executes a cursor on: where the first portal it
    /// executes without binding it was bound, earlier in the transaction
    /// pgcat keeps.
    pub(super) fn portal_shard(&self) -> Result<Option<usize>, Error> {
        let Some(transaction) = &self.distributed else {
            return Ok(None);
        };
        let carried = self.carried_executes()?;
        let portal = carried.first().map(|(_, portal)| portal);
        Ok(portal.and_then(|portal| transaction.portals.get(portal).copied()))
    }

    /// The portals the batch binds are on `shard`, for the batches of the
    /// transaction pgcat keeps that execute them later.
    pub(super) fn portals_bound(&mut self, shard: usize) -> Result<(), Error> {
        let Some(transaction) = &mut self.distributed else {
            return Ok(());
        };
        for data in &self.extended_protocol_data_buffer {
            if let ExtendedProtocolData::Bind { data, .. } = data {
                transaction.portals.insert(Bind::get_portal(data)?, shard);
            }
        }
        Ok(())
    }
}
