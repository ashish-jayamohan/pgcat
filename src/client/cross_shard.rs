//! Transactions that pgcat keeps on several shards for a client: running
//! the client's transaction control statements (BEGIN, SAVEPOINT, COMMIT
//! and so on) on every shard the transaction has reached, and ending the
//! transaction, with two-phase commit when the pool has it.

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
    /// Ends the session if a reload changed the pool since a transaction
    /// pgcat keeps began. The transaction is on the shards of the pool it
    /// began on and is routed as that pool routes, so it can't follow the
    /// change.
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

    /// Whether pgcat runs the client's transaction `control` statement
    /// itself. It does in a transaction pgcat keeps, and for a BEGIN that
    /// starts one: in transaction mode, where a statement that no one shard
    /// is found for runs on every shard. It doesn't when plugins are enabled, because their hooks run on
    /// a server.
    pub(super) fn keeps(&self, control: &Control, query_router: &QueryRouter) -> bool {
        let begins = matches!(control, Control::Begin(_))
            && self.transaction_mode
            && query_router.scatters()
            && !query_router.plugins_enabled();
        self.distributed.is_some() || begins
    }

    /// Runs the client's transaction `control` statement, whose text is `sql`,
    /// for the transaction pgcat keeps for it, on every shard the transaction
    /// has reached, and answers the client. The answer ends with
    /// ReadyForQuery if `sync`, as the answer to a Sync or a simple query
    /// does.
    pub(super) async fn control(
        &mut self,
        control: Control,
        sql: String,
        sync: bool,
        pool: &ConnectionPool,
    ) -> Result<(), Error> {
        // `keeps` said yes, so with no transaction yet, this is its BEGIN.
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
                // What failed is rolled back, so the transaction is healthy
                // again.
                true => {
                    self.write.transaction = Some(b'T');
                    Ok("ROLLBACK")
                }
                false => no_savepoint(&name),
            },
            _ if failed => Err(with_sqlstate(IN_FAILED_TRANSACTION, ABORTED)),
            // No shard runs a BEGIN: shards join the transaction when it
            // first reaches them. For a BEGIN inside a transaction, Postgres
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
    /// reached, and tells the client how it ended. With `commit` it is
    /// committed; with `two_phase_commit`, and more than one shard that wrote,
    /// on all shards or none (see `two_phase`). If a shard's part of the
    /// transaction is no longer open, all shards roll back and the client is
    /// told so.
    async fn end_transaction(&mut self, commit: bool, pool: &ConnectionPool) -> Result<(), Error> {
        let Some(Distributed {
            mut held, session, ..
        }) = self.distributed.take()
        else {
            return Ok(());
        };
        self.write.transaction = None;
        // `give_back` already fails the transaction when a shard's part
        // fails, so this isn't expected. It keeps a COMMIT from committing
        // only part of the transaction.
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
                    // The decider couldn't record the decision, and no shard
                    // has prepared: all roll back.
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
            // A transaction left open would become the next client's, so a
            // server whose transaction wasn't ended is closed.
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
    /// if a write `failed`. If they were told to prepare under the decision
    /// `prepared`, `two_phase::commit` ends them, so all commit or none does.
    /// Otherwise they commit one after the other, and after a failed COMMIT
    /// the rest roll back. Returns the error for the client, if a shard
    /// couldn't commit.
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
            // After two-phase commit no shard is in a transaction any more.
            // A bad server isn't sent a ROLLBACK: it is closed, which rolls
            // its transaction back.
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
            // Nothing was committed, so the client gets the shard's error.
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

    /// Whether every message of the buffered batch is a Parse of COMMIT,
    /// ROLLBACK or ROLLBACK TO, which Postgres accepts in a failed
    /// transaction.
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

    /// The SQL of the buffered batch if it runs one statement, bound once and
    /// executed once, which is how clients send a transaction control
    /// statement with the extended protocol (`batch_control`).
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

    /// Runs the buffered batch, a transaction `control` statement for the
    /// transaction pgcat keeps, as a simple query of its `sql` would be run.
    /// pgcat first answers the batch's other messages itself.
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
                // A Describe of the statement: it has no parameters and
                // returns no rows.
                ExtendedProtocolData::Describe { data, .. } if data.get(5) == Some(&b'S') => {
                    let mut response = parameter_description(&[]);
                    response.put(no_data());
                    response
                }
                ExtendedProtocolData::Describe { .. } => no_data(),
                // The Execute: its reply is the statement's command tag.
                _ => BytesMut::new(),
            };
            *data = ExtendedProtocolData::create_new_local(response);
        }
        self.batch_begins = false;
        self.finish_batch_without_server(false, None).await?;
        self.control(control, sql, sync, pool).await
    }

    /// The shard of a portal that the batch executes without binding it, as
    /// when a client fetches from a cursor: the shard where the first such
    /// portal was bound, earlier in the transaction pgcat keeps.
    pub(super) fn portal_shard(&self) -> Result<Option<usize>, Error> {
        let Some(transaction) = &self.distributed else {
            return Ok(None);
        };
        let carried = self.carried_executes()?;
        let portal = carried.first().map(|(_, portal)| portal);
        Ok(portal.and_then(|portal| transaction.portals.get(portal).copied()))
    }

    /// Records that the portals the batch binds are on `shard`, for later
    /// batches of the transaction pgcat keeps that execute them.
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
