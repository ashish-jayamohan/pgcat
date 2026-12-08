//! Finishing an extended-protocol batch at its Sync or Flush: answering it
//! in pgcat when no server is needed, or preparing what is sent to the
//! server and placing pgcat's own replies among the server's.

use crate::errors::Error;
use crate::pool::BanReason;
use bytes::{BufMut, BytesMut};
use log::debug;
use std::sync::Arc;

use crate::config::Address;
use crate::messages::*;
use crate::plugins::response::PortalPlan;
use crate::plugins::UNSUPPORTED;
use crate::pool::ConnectionPool;
use crate::server::Server;
use crate::trace_context;

use super::{drops_statements, Client, NOT_ONE_EXECUTE};

impl<S, T> Client<S, T>
where
    S: tokio::io::AsyncRead + std::marker::Unpin,
    T: tokio::io::AsyncWrite + std::marker::Unpin,
{
    /// Finishes, at a Sync or Flush, an extended-protocol batch that doesn't
    /// need the server: a rejected batch, one being discarded after an error,
    /// or one made only of messages pgcat answers itself. Returns true if the
    /// client has been answered. `server` is the server the client holds, if
    /// any.
    pub(super) async fn finish_batch_without_server(
        &mut self,
        sync: bool,
        server: Option<&mut Server>,
    ) -> Result<bool, Error> {
        // A batch for several shards checks out each shard's server in turn,
        // so it can't run while the client holds a server.
        if let Some(plan) = self.scatter.take_if(|_| server.is_some()) {
            let why = with_sqlstate(UNSUPPORTED, plan.err().unwrap_or(NOT_ONE_EXECUTE));
            self.extended_protocol_error.get_or_insert(why);
        }
        if let Some(error) = self.extended_protocol_error.take() {
            self.reject_batch(&error, sync, server).await?;
            return Ok(true);
        }

        let status = server
            .as_ref()
            .map_or(b'I', |server| server.transaction_status());

        if self.discard_until_sync {
            if sync {
                self.discard_until_sync = false;
                self.reset_buffered_state();
                write_all_flush(&mut self.write, &ready_for_query_status(status)).await?;
            }
            return Ok(true);
        }

        if !self
            .extended_protocol_data_buffer
            .iter()
            .any(ExtendedProtocolData::is_local)
        {
            return Ok(false);
        }

        // In a batch that mixes messages pgcat answers with messages for the
        // server, the server would answer its messages after pgcat's
        // replies, so the client would see the replies out of order. Such a
        // batch is refused, as is a Sync that must end a transaction pgcat
        // opened at an earlier Flush.
        if (sync && self.implicit_transaction)
            || !self
                .extended_protocol_data_buffer
                .iter()
                .all(ExtendedProtocolData::is_local)
        {
            self.reject_batch(
                &with_sqlstate(
                    UNSUPPORTED,
                    "statements answered by pgcat must be sent in their own Sync batch",
                ),
                sync,
                server,
            )
            .await?;
            return Ok(true);
        }

        self.statements.commit();
        self.enders_journal.clear();
        if let Some(bound) = self.bound_since_reload.as_mut() {
            bound.answered_locally();
        }
        trace_context::batch_answered(&mut self.traces);
        if let Some(observer) = self.observer.as_deref_mut() {
            observer.accept_local_batch();
        }
        for (index, action, statement) in std::mem::take(&mut self.pending_identity) {
            let reply = statement.encode_rows(self.run_identity_command(action))?;
            if let Some(ExtendedProtocolData::Local { response }) =
                self.extended_protocol_data_buffer.get_mut(index)
            {
                *response = reply;
            }
        }

        let mut response = std::mem::take(&mut self.response_message_queue_buffer);
        for data in self.extended_protocol_data_buffer.drain(..) {
            if let ExtendedProtocolData::Local { response: local } = data {
                response.put(local);
            }
        }

        if sync {
            response.put(ready_for_query_status(status));
        }

        write_all_flush(&mut self.write, &response).await?;

        Ok(true)
    }

    /// Makes sure the checked-out server has the prepared statement, and
    /// sends the server its Parse if it doesn't.
    ///
    /// `statement` is the client's name and the statement it had when the
    /// Bind or Describe was buffered.
    async fn ensure_prepared_statement_is_on_server(
        &mut self,
        statement: (String, Arc<Parse>, u64),
        pool: &ConnectionPool,
        server: &mut Server,
        address: &Address,
    ) -> Result<(), Error> {
        let (client_name, parse, hash) = statement;
        debug!("Prepared statement `{}` found in cache", client_name);
        // The client didn't send this Parse, so pgcat sends it itself to
        // prepare the statement on this server.
        match self
            .register_parse_to_server_cache(true, &hash, &parse, pool, server, address)
            .await
        {
            Ok(_) => (),
            Err(err) => match err {
                Error::PreparedStatementError => {
                    // The statement is dropped from the client's cache,
                    // unless a Parse later in the batch gave the name another
                    // statement.
                    let current = self.statements.cached(&client_name);
                    if current.is_some_and(|cached| Arc::ptr_eq(&cached.parse, &parse)) {
                        debug!("Removed {} from client cache", client_name);
                        self.statements.uncache(&client_name);
                    }
                }

                _ => {
                    return Err(err);
                }
            },
        }

        Ok(())
    }

    /// Registers the statement in the server's cache, and sends the server
    /// its Parse if `should_send_parse_to_server` (when pgcat, not the client,
    /// prepares it). Also marks the statement as recently used in the pool's
    /// LRU cache.
    async fn register_parse_to_server_cache(
        &self,
        should_send_parse_to_server: bool,
        hash: &u64,
        parse: &Arc<Parse>,
        pool: &ConnectionPool,
        server: &mut Server,
        address: &Address,
    ) -> Result<(), Error> {
        pool.promote_prepared_statement_hash(hash);

        debug!("Checking for prepared statement {}", parse.name);

        if let Err(err) = server
            .register_prepared_statement(parse, should_send_parse_to_server)
            .await
        {
            match err {
                // A statement the server couldn't prepare is not the
                // server's fault, so the server isn't banned.
                Error::PreparedStatementError => (),
                _ => {
                    pool.ban(address, BanReason::MessageSendFailed, Some(&self.stats));
                }
            };

            return Err(err);
        }

        Ok(())
    }

    /// Turns the buffered batch into the bytes to send `server`, in
    /// `self.buffer`: renames statements for the prepared statement cache,
    /// prepares on the server statements it doesn't have, follows portals for
    /// the response hooks, and queues the replies pgcat gives itself in
    /// their place among the server's replies.
    pub(super) async fn process_extended_protocol_buffer(
        &mut self,
        server: &mut Server,
        pool: &ConnectionPool,
        address: &Address,
    ) -> Result<(), Error> {
        // The batch goes to the server, so its Parses and Closes now stand,
        // and its Binds count once the server has replied.
        self.statements.commit();
        if let Some(bound) = self.bound_since_reload.as_mut() {
            bound.send();
        }
        self.enders_journal.clear();
        self.ending_binds.clear();
        self.releasing_binds.clear();
        self.pending_identity.clear();
        if std::mem::take(&mut self.pending_session_reset) {
            self.reset_session();
        }

        // Portals and results are followed only if a plugin planned
        // something, or a described statement's IN lists are arrays on the
        // server. That is decided from the batch itself, because a later Parse
        // or Close in it may already have replaced or dropped the plan of a
        // statement bound earlier.
        let track = !self.portal_plans.is_empty()
            || self.extended_protocol_data_buffer.iter().any(|data| {
                matches!(
                    data,
                    ExtendedProtocolData::Bind { plan: Some(_), .. }
                        | ExtendedProtocolData::Describe { plan: Some(_), .. }
                        | ExtendedProtocolData::Describe { lists: Some(_), .. }
                )
            });

        // The number of the batch's messages sent to the server so far.
        let mut sent = 0;
        // Whether a DEALLOCATE ALL or DISCARD ALL was sent. If so, the server
        // won't have the statements that a later Parse in the batch finds in
        // pgcat's record of the server's cache.
        let mut dropped = false;
        self.held_replies.clear();
        self.batch_parses.clear();
        self.batch_answered = 0;
        self.batch_deallocated_at = None;
        self.batch_errored = false;
        while let Some(protocol_data) = self.extended_protocol_data_buffer.pop_front() {
            match protocol_data {
                ExtendedProtocolData::Parse { data, metadata } => {
                    debug!("Have parse in extended buffer");
                    let (client_name, parse, hash) = match metadata {
                        Some(metadata) => metadata,
                        None => {
                            let first_char_in_name = *data.get(5).unwrap_or(&0);
                            if first_char_in_name != 0 {
                                server.mark_dirty();
                            }
                            server.parse_untracked();
                            dropped |= Parse::try_from(&data)
                                .is_ok_and(|parse| drops_statements(parse.query()));
                            self.buffer.put(&data[..]);
                            sent += 1;
                            continue;
                        }
                    };

                    if dropped {
                        server.remove_prepared_statement_from_cache(&parse.name);
                    }
                    dropped |= drops_statements(parse.query());
                    if server.has_prepared_statement(&parse.name) {
                        debug!("Prepared statement `{}` found in server cache", parse.name);
                        self.batch_parses.push((sent, client_name, false));
                        self.reply_in_turn(sent, parse_complete());
                        continue;
                    } else {
                        debug!(
                            "Prepared statement `{}` not found in server cache",
                            parse.name
                        );
                        self.register_parse_to_server_cache(
                            false, &hash, &parse, pool, server, address,
                        )
                        .await?;
                        self.batch_parses.push((sent + 1, client_name, true));
                        self.buffer.put(&data[..]);
                    }
                }
                ExtendedProtocolData::Bind {
                    data,
                    metadata,
                    plan,
                    ..
                } => {
                    let mut describe = None;
                    if track {
                        match plan {
                            Some(plan) => {
                                let bind: Bind = (&data).try_into()?;
                                let portal = Arc::new(PortalPlan::new(
                                    plan,
                                    bind.params().result_formats().to_vec(),
                                    self.authorization,
                                ));
                                if portal.plan.wants_response {
                                    describe = Some(
                                        self.response_rewriter
                                            .describe_for_rows(bind.portal(), portal.clone()),
                                    );
                                }
                                self.portal_plans.insert(bind.portal().to_string(), portal);
                            }
                            None => {
                                if !self.portal_plans.is_empty() {
                                    self.portal_plans.remove(&Bind::get_portal(&data)?);
                                }
                            }
                        }
                    }

                    if let Some(statement) = metadata {
                        // A Bind of a DEALLOCATE ALL parsed in an earlier
                        // batch drops the statements, as a Parse of it would.
                        dropped |= drops_statements(statement.1.query());
                        self.ensure_prepared_statement_is_on_server(
                            statement, pool, server, address,
                        )
                        .await?;
                    }
                    self.buffer.put(&data[..]);
                    if let Some(describe) = describe {
                        self.buffer.put(describe);
                    }
                }
                ExtendedProtocolData::Describe {
                    data,
                    metadata,
                    plan,
                    lists,
                } => {
                    if track {
                        if data.get(5) == Some(&b'P') {
                            let describe: Describe = (&data).try_into()?;
                            self.response_rewriter.describe_portal(
                                self.portal_plans.get(&describe.statement_name).cloned(),
                            );
                        } else {
                            let statement = metadata.as_ref().map(|(_, parse, _)| parse.clone());
                            self.response_rewriter
                                .describe_statement(plan, lists.zip(statement));
                        }
                    }

                    if let Some(statement) = metadata {
                        self.ensure_prepared_statement_is_on_server(
                            statement, pool, server, address,
                        )
                        .await?;
                    }
                    self.buffer.put(&data[..]);
                }
                ExtendedProtocolData::Execute { data } => {
                    if track {
                        self.response_rewriter
                            .execute(self.portal_plans.get(&Execute::get_portal(&data)?).cloned());
                    }
                    self.buffer.put(&data[..])
                }
                ExtendedProtocolData::Close { data, close } => {
                    if close.is_portal() {
                        self.portal_plans.remove(&close.name);
                    }

                    if self.prepared_statements_enabled
                        && close.is_prepared_statement()
                        && !close.anonymous()
                    {
                        // The server keeps the cached statement for other
                        // clients, so pgcat answers the Close itself. The
                        // client's name, with the observer's label, was
                        // dropped when the Close was buffered.
                        self.reply_in_turn(sent, close_complete());
                        continue;
                    } else {
                        self.buffer.put(&data[..]);
                    }
                }
                ExtendedProtocolData::Local { response } => {
                    self.reply_in_turn(sent, response);
                    continue;
                }
            }
            sent += 1;
        }
        Ok(())
    }

    /// Queues a reply pgcat gives itself to a message of the batch, to go
    /// after the server's replies to the `sent` messages before it.
    fn reply_in_turn(&mut self, sent: usize, reply: BytesMut) {
        match sent {
            0 => self.response_message_queue_buffer.put(reply),
            _ => self.held_replies.hold(sent, reply),
        }
    }

    /// Inserts the replies pgcat holds into a chunk of the server's reply, in
    /// their places.
    pub(super) fn splice_held_replies(
        &mut self,
        response: BytesMut,
        server: &mut Server,
    ) -> Result<BytesMut, Error> {
        self.held_replies.splice(response).inspect_err(|err| {
            server.mark_bad(&format!("could not follow the server's reply: {}", err));
        })
    }

    /// Drops the buffered batch without sending it. The plans of the
    /// statements it would have parsed or closed are put back as they were.
    pub(super) fn reset_buffered_state(&mut self) {
        if let Some(bound) = self.bound_since_reload.as_mut() {
            bound.batch.clear();
        }
        self.ending_binds.clear();
        self.releasing_binds.clear();
        self.pending_identity.clear();
        self.pending_session_reset = false;
        self.batch_begins = false;
        self.batch_control = None;
        self.scatter = None;
        self.batch_parses.clear();
        self.batch_answered = 0;
        self.batch_deallocated_at = None;
        self.batch_errored = false;
        self.statements.rollback();
        while let Some((name, was_ender, was_releaser)) = self.enders_journal.pop() {
            match was_ender {
                true => self.transaction_enders.insert(name.clone()),
                false => self.transaction_enders.remove(&name),
            };
            match was_releaser {
                true => self.lock_releasers.insert(name),
                false => self.lock_releasers.remove(&name),
            };
        }

        if let Some(observer) = self.observer.as_deref_mut() {
            observer.reject_batch();
        }
        trace_context::batch_dropped(&mut self.traces);

        self.buffer.clear();
        self.extended_protocol_data_buffer.clear();
        self.response_message_queue_buffer.clear();
        self.response_rewriter.reset();
    }

    /// Packs the IN-list values of the batch's Binds into arrays, for Binds
    /// whose statements the server has with their IN lists rewritten as
    /// arrays (`in_lists`). This runs last, because whatever reads a Bind
    /// before it is sent must read the client's own values. Returns why a
    /// Bind's values can't be packed.
    pub(super) fn pack_in_lists(&mut self) -> Result<Option<&'static str>, Error> {
        for data in self.extended_protocol_data_buffer.iter_mut() {
            let ExtendedProtocolData::Bind {
                data,
                metadata: Some((_, parse, _)),
                lists,
                ..
            } = data
            else {
                continue;
            };
            let Some(lists) = lists.take() else {
                continue;
            };
            let bind: Bind = (&*data).try_into()?;
            match lists.pack(&bind.params(), &parse.types()) {
                Ok(params) => *data = bind.with_params(params).try_into()?,
                Err(why) => return Ok(Some(why)),
            }
        }
        Ok(None)
    }
}
