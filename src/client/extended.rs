//! Buffering the extended-protocol messages (Parse, Bind, Describe, Execute,
//! Close) until the batch's Sync or Flush: renaming statements for the
//! prepared statement cache, and answering in pgcat those for statements
//! pgcat answers itself.

use crate::errors::Error;
use crate::identity::IdentityCommand;
use bytes::{BufMut, BytesMut};
use log::debug;

use crate::messages::*;
use crate::plugins::statement_plans::{Cached, Effects};
use crate::plugins::IDENTITY_REFUSED;
use crate::pool::ConnectionPool;
use crate::query_router::{QueryRouter, Route};
use crate::sql_observer::{self, BindKey, SqlObserver};

use super::identity::{caller_of, identity_show_row, next_id_rows, IdentityAction};
use super::{stale_plan_error, unknown_statement_error, Client, LocalStatement};

impl<S, T> Client<S, T>
where
    S: tokio::io::AsyncRead + std::marker::Unpin,
    T: tokio::io::AsyncWrite + std::marker::Unpin,
{
    /// Whether the current extended-protocol batch is being discarded because
    /// of an error. Postgres ignores every message after an error until the
    /// next Sync.
    pub(super) fn discarding_extended_messages(&self) -> bool {
        self.extended_protocol_error.is_some() || self.discard_until_sync
    }

    /// Buffers a Parse that pgcat answers itself, for example one a plugin
    /// intercepted under the pool's plan generation `planned_with` (0 for
    /// pgcat's own answers, such as identity commands). A plugin's answer is
    /// kept with an empty origin: it can't be planned again, because what the
    /// client was told it returns might change. So once the plugin
    /// configuration has changed, it and its portals are refused until the
    /// client prepares the statement again.
    pub(super) fn buffer_local_parse(
        &mut self,
        message: &BytesMut,
        mut statement: LocalStatement,
        planned_with: u64,
    ) -> Result<(), Error> {
        let name = Parse::get_name(message)?;

        self.statements.cache(name.clone(), None);
        let origin = (planned_with != 0).then(|| (BytesMut::new(), planned_with));
        self.statements.set(
            name.clone(),
            None,
            origin,
            Effects::default(),
            Route::default(),
        );
        statement.planned_with = planned_with;
        self.local_statements.insert(name, statement);
        self.extended_protocol_data_buffer
            .push_back(ExtendedProtocolData::create_new_local(parse_complete()));

        self.stage_parse(message);
        Ok(())
    }

    /// Buffers an Execute, answering it in pgcat if the portal belongs to a
    /// statement pgcat answers itself.
    pub(super) async fn buffer_execute(
        &mut self,
        query_router: &QueryRouter,
        message: BytesMut,
    ) -> Result<(), Error> {
        // A portal bound under the plan from before a reload makes the batch
        // fail at Sync. An identity command's portal is verified again below
        // instead.
        if let Some(bound) = &self.bound_since_reload {
            let portal = Execute::get_portal(&message)?;
            let identity = |statement: &LocalStatement| statement.identity_command.is_some();
            if !bound.bound.contains(&portal)
                && !bound.batch.contains(&portal)
                && !self.local_portals.get(&portal).is_some_and(identity)
            {
                self.extended_protocol_error
                    .get_or_insert_with(stale_plan_error);
                return Ok(());
            }
        }

        let pool_observer = &query_router.pool_settings().sql_observer;
        // The portal's effects on the session are recorded now and take
        // effect when the batch is sent, not if it is rejected.
        if !self.portal_effects.is_empty() {
            if let Some(effects) = self.portal_effects.get(&Execute::get_portal(&message)?) {
                self.pending_session_reset |= effects.resets_session;
                self.tenant_may_change |= effects.may_change_tenant;
                self.batch_begins |= effects.begins_transaction;
            }
        }

        if !self.local_portals.is_empty() {
            let portal = Execute::get_portal(&message)?;

            if let Some(statement) = self.local_portals.get(&portal).cloned() {
                // A plugin answered the statement under the plugin
                // configuration from before a reload, in this batch or an
                // earlier one. The batch is refused at Sync rather than given
                // that answer.
                let planned_with = statement.planned_with;
                if planned_with != 0 && planned_with != query_router.plan_generation() {
                    self.extended_protocol_error
                        .get_or_insert_with(stale_plan_error);
                    return Ok(());
                }

                if let Some(action) = statement.identity_command.clone() {
                    // Checks that the SHOW PGCAT_IDENTITY row can be encoded
                    // in the result formats the client asked for.
                    if let Err(err) = statement.encode_rows(identity_show_row(None)) {
                        self.extended_protocol_error = Some(err.to_string());
                        return Ok(());
                    }

                    // A token verified before a reload changed the plugins is
                    // verified again, as a new SET of it would be.
                    let action = match action {
                        IdentityAction::Set(identity)
                            if statement.verified_with != self.verifier_generation =>
                        {
                            let command = IdentityCommand::Set(identity.token().clone());
                            match self.verify_identity_command(query_router, command).await {
                                Ok(action) => {
                                    // The new verification applies to every
                                    // statement and portal with the same token.
                                    let generation = self.verifier_generation;
                                    for cached in self
                                        .local_statements
                                        .values_mut()
                                        .chain(self.local_portals.values_mut())
                                    {
                                        if matches!(&cached.identity_command,
                                            Some(IdentityAction::Set(old)) if old.token() == identity.token())
                                        {
                                            cached.identity_command = Some(action.clone());
                                            cached.verified_with = generation;
                                        }
                                    }
                                    action
                                }
                                Err(error) => {
                                    self.extended_protocol_error =
                                        Some(or_sqlstate(IDENTITY_REFUSED, &error));
                                    return Ok(());
                                }
                            }
                        }
                        action => action,
                    };

                    // The command runs when the batch is answered, not if it
                    // is rejected.
                    self.pending_identity.push((
                        self.extended_protocol_data_buffer.len(),
                        action,
                        statement,
                    ));
                    self.extended_protocol_data_buffer
                        .push_back(ExtendedProtocolData::create_new_local(BytesMut::new()));
                    return Ok(());
                }

                let rows = match statement.ids {
                    Some(ids) => next_id_rows(ids),
                    None => statement.execute_response.clone(),
                };
                let response = match statement.encode_rows(rows) {
                    Ok(response) => response,
                    Err(err) => {
                        self.extended_protocol_error = Some(err.to_string());
                        return Ok(());
                    }
                };
                self.admit_execute(&message, pool_observer);

                self.extended_protocol_data_buffer
                    .push_back(ExtendedProtocolData::create_new_local(response));
                return Ok(());
            }
        }

        self.admit_execute(&message, pool_observer);
        self.extended_protocol_data_buffer
            .push_back(ExtendedProtocolData::create_new_execute(message));

        Ok(())
    }

    /// Tells the SQL observer that a Parse was buffered, so it learns the
    /// statement under the client's name.
    fn stage_parse(&mut self, message: &BytesMut) {
        if let (Some(observer), Some(name)) = (
            self.observer.as_deref_mut(),
            sql_observer::parse_name(message),
        ) {
            observer.stage_parse(name, self.parse_meta);
        }
    }

    /// Tells the SQL observer that a Bind was buffered. `key` was read from the
    /// client's frame.
    fn stage_bind(&mut self, key: Option<BindKey>) {
        if let (Some(observer), Some(key)) = (self.observer.as_deref_mut(), key) {
            observer.stage_bind_key(&key);
        }
    }

    /// Tells the SQL observer of an Execute being buffered, which it counts, or
    /// reports as a gap if it can't.
    fn admit_execute(&mut self, message: &BytesMut, pool_observer: &SqlObserver) {
        // Built from the fields rather than with `caller()`, because the
        // observer is borrowed mutably at the same time.
        let caller = caller_of(
            &self.identity_lapse,
            self.identity.is_some(),
            &self.server_parameters,
            self.addr,
        );
        if let Some(observer) = self.observer.as_deref_mut() {
            observer.admit_execute(sql_observer::execute_portal(message), caller, pool_observer);
        }
    }

    /// Buffers a Close, answering it in pgcat if it closes a statement or
    /// portal that pgcat answers itself.
    pub(super) fn buffer_close(&mut self, message: BytesMut) -> Result<(), Error> {
        let close: Close = (&message).try_into()?;

        // Nothing below can fail, so the statement can be closed first.
        if close.is_prepared_statement() {
            self.statements.close(close.name.clone());
        }

        let local = if close.is_portal() {
            self.portal_effects.remove(&close.name);
            // A closed portal needs a new Bind before it runs again, even
            // though a Close answered in pgcat leaves the server's portal of
            // that name open.
            if let Some(bound) = self.bound_since_reload.as_mut() {
                bound.bound.remove(&close.name);
                bound.batch.remove(&close.name);
            }
            self.local_portals.remove(&close.name).is_some()
        } else {
            self.local_statements.remove(&close.name).is_some()
        };

        if let (Some(observer), Some((portal, name))) = (
            self.observer.as_deref_mut(),
            sql_observer::close_target(&message),
        ) {
            if self.prepared_statements_enabled {
                observer.stage_cached_close(name, portal, local);
            } else {
                observer.stage_close(name, portal);
            }
        }

        if local {
            self.extended_protocol_data_buffer
                .push_back(ExtendedProtocolData::create_new_local(close_complete()));
        } else {
            self.extended_protocol_data_buffer
                .push_back(ExtendedProtocolData::create_new_close(message, close));
        }

        Ok(())
    }

    /// Buffers a Parse. With the prepared statement cache, the statement is
    /// registered in the pool's cache and the client's, and the Parse is
    /// renamed to the cached statement's name. `text_rewritten` says a plugin
    /// changed the client's SQL text.
    pub(super) fn buffer_parse(
        &mut self,
        message: BytesMut,
        pool: &ConnectionPool,
        text_rewritten: bool,
    ) -> Result<(), Error> {
        // This statement replaces one of the same name that pgcat answered.
        if !self.local_statements.is_empty() {
            self.local_statements.remove(&Parse::get_name(&message)?);
        }

        // Without the prepared statement cache, the message goes as it is.
        if !self.prepared_statements_enabled {
            debug!("Anonymous parse message");
            self.stage_parse(&message);
            self.extended_protocol_data_buffer
                .push_back(ExtendedProtocolData::create_new_parse(message, None));
            return Ok(());
        }

        let client_given_name = Parse::get_name(&message)?;

        // The pool's cache adds the statement, or finds it already there.
        let (new_parse, hash, lists) = match pool.register_parse_to_cache((&message).try_into()?) {
            Some(cached) => cached,
            None => {
                return Err(Error::ClientError(format!(
                    "Could not store Prepared statement `{}`",
                    client_given_name
                )))
            }
        };

        debug!(
            "Renamed prepared statement `{}` to `{}` and saved to cache",
            client_given_name, new_parse.name
        );

        let rewritten: BytesMut = new_parse.as_ref().try_into()?;
        // IN lists rewritten as arrays change the client's SQL text too.
        let text_rewritten = text_rewritten || lists.is_some();

        // The observer gets the client's name, from the client's own frame,
        // not the cache's name. The observer's label is kept with the
        // statement, so a batch that is dropped restores both.
        let label = match (
            self.observer.as_deref_mut(),
            sql_observer::parse_name(&message),
        ) {
            (Some(observer), Some(name)) => observer.stage_cached_parse(
                name,
                self.parse_meta,
                new_parse.observed(),
                text_rewritten,
            ),
            _ => None,
        };
        self.statements.cache(
            client_given_name.clone(),
            Some(Cached {
                parse: new_parse.clone(),
                hash,
                rewritten: text_rewritten,
                label: label.map(Box::new),
                lists,
            }),
        );
        self.extended_protocol_data_buffer
            .push_back(ExtendedProtocolData::create_new_parse(
                rewritten,
                Some((client_given_name, new_parse.clone(), hash)),
            ));

        Ok(())
    }

    /// Buffers a Bind, renamed to the statement name in the prepared statement
    /// cache when the cache is on, or answered in pgcat if it binds a
    /// statement pgcat answers.
    pub(super) async fn buffer_bind(&mut self, message: BytesMut) -> Result<(), Error> {
        // The portal counts as bound since the reload only once the server
        // has bound it: a Bind the server refuses (because the name is in
        // use) or skips after an error leaves the portal as it was.
        if let Some(bound) = self.bound_since_reload.as_mut() {
            let portal = Bind::get_portal(&message)?;
            bound.bound.remove(&portal);
            bound.batch.insert(portal);
        }

        // The key is read before the frame is renamed, and given to the
        // observer where the Bind is buffered.
        let key = match self.observer {
            Some(_) => BindKey::from_frame(&message),
            None => None,
        };

        if !self.default_statements.is_empty()
            && self.default_statements.contains(&Bind::get_name(&message)?)
        {
            self.binds_default = true;
        }

        // Whether the Bind ends the transaction is recorded now, because a
        // later Parse in the batch may reuse the statement's name.
        if !self.transaction_enders.is_empty()
            && self.transaction_enders.contains(&Bind::get_name(&message)?)
        {
            self.ending_binds
                .push(self.extended_protocol_data_buffer.len());
        }
        if !self.lock_releasers.is_empty()
            && self.lock_releasers.contains(&Bind::get_name(&message)?)
        {
            self.releasing_binds
                .push(self.extended_protocol_data_buffer.len());
        }

        if self.statements.has_effects() || !self.portal_effects.is_empty() {
            let portal = Bind::get_portal(&message)?;
            match self.statements.effects(&Bind::get_name(&message)?) {
                Some(effects) => self.portal_effects.insert(portal, effects),
                None => self.portal_effects.remove(&portal),
            };
        }

        if !self.local_statements.is_empty() || !self.local_portals.is_empty() {
            let portal = Bind::get_portal(&message)?;

            match self.local_statements.get(&Bind::get_name(&message)?) {
                Some(statement) => {
                    let bind: Bind = (&message).try_into()?;
                    let statement = statement.bind(bind.params().result_formats());
                    self.local_portals.insert(portal, statement);
                    self.stage_bind(key);
                    self.extended_protocol_data_buffer
                        .push_back(ExtendedProtocolData::create_new_local(bind_complete()));
                    return Ok(());
                }
                None => {
                    self.local_portals.remove(&portal);
                }
            }
        }

        let plan = self.statement_plan(Bind::get_name, &message)?;

        // Without the prepared statement cache, the message goes as it is.
        if !self.prepared_statements_enabled {
            debug!("Anonymous bind message");
            self.stage_bind(key);
            self.extended_protocol_data_buffer
                .push_back(ExtendedProtocolData::create_new_bind(
                    message, None, plan, None,
                ));
            return Ok(());
        }

        let client_given_name = Bind::get_name(&message)?;

        match self.statements.cached(&client_given_name) {
            Some(cached) => {
                let rewritten_parse = &cached.parse;
                let message = Bind::rename(message, &rewritten_parse.name)?;

                debug!(
                    "Rewrote bind `{}` to `{}`",
                    client_given_name, rewritten_parse.name
                );

                if let (Some(observer), Some(key)) = (self.observer.as_deref_mut(), key) {
                    observer.stage_cached_bind(
                        &key,
                        rewritten_parse.observed(),
                        cached.rewritten,
                        cached.label.as_deref().copied(),
                    );
                }
                // The statement as of the Bind, because a Close or Parse
                // later in the batch may change what the name refers to
                // before the batch is sent.
                let statement = (client_given_name, rewritten_parse.clone(), cached.hash);
                let lists = cached.lists.clone();
                self.extended_protocol_data_buffer.push_back(
                    ExtendedProtocolData::create_new_bind(message, Some(statement), plan, lists),
                );

                Ok(())
            }
            None => {
                debug!(
                    "Got bind for unknown prepared statement {:?}",
                    client_given_name
                );

                self.extended_protocol_error = Some(unknown_statement_error(&client_given_name));

                Ok(())
            }
        }
    }

    /// Buffers a Describe, renamed to the statement name in the prepared
    /// statement cache when the cache is on, or answered in pgcat if it
    /// describes a statement or portal pgcat answers.
    pub(super) async fn buffer_describe(&mut self, message: BytesMut) -> Result<(), Error> {
        if !self.local_statements.is_empty() || !self.local_portals.is_empty() {
            let describe: Describe = (&message).try_into()?;

            let local = if describe.target == 'P' {
                self.local_portals.get(&describe.statement_name)
            } else {
                self.local_statements.get(&describe.statement_name)
            };

            if let Some(statement) = local {
                let mut response = BytesMut::new();
                if describe.target != 'P' {
                    response.put(parameter_description(&[]));
                }
                response.put(statement.describe());

                self.extended_protocol_data_buffer
                    .push_back(ExtendedProtocolData::create_new_local(response));
                return Ok(());
            }
        }

        let describe: Describe = (&message).try_into()?;
        let plan = if describe.target == 'P' {
            None
        } else {
            self.statements.plan(&describe.statement_name)
        };

        // Without the prepared statement cache, the message goes as it is.
        if !self.prepared_statements_enabled {
            debug!("Anonymous describe message");
            self.extended_protocol_data_buffer.push_back(
                ExtendedProtocolData::create_new_describe(message, None, plan, None),
            );

            return Ok(());
        }

        if describe.target == 'P' {
            debug!("Portal describe message");
            self.extended_protocol_data_buffer.push_back(
                ExtendedProtocolData::create_new_describe(message, None, None, None),
            );

            return Ok(());
        }

        let client_given_name = describe.statement_name.clone();

        match self.statements.cached(&client_given_name) {
            Some(Cached {
                parse: rewritten_parse,
                hash,
                lists,
                ..
            }) => {
                let describe = describe.rename(&rewritten_parse.name);

                debug!(
                    "Rewrote describe `{}` to `{}`",
                    client_given_name, describe.statement_name
                );

                self.extended_protocol_data_buffer.push_back(
                    ExtendedProtocolData::create_new_describe(
                        describe.try_into()?,
                        Some((client_given_name, rewritten_parse.clone(), *hash)),
                        plan,
                        lists.clone(),
                    ),
                );

                Ok(())
            }

            None => {
                debug!("Got describe for unknown prepared statement {:?}", describe);

                self.extended_protocol_error = Some(unknown_statement_error(&client_given_name));

                Ok(())
            }
        }
    }
}
