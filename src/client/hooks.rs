use crate::errors::Error;
use bytes::{BufMut, BytesMut};
use log::error;
use std::collections::HashSet;
use std::sync::Arc;

use crate::messages::*;
use crate::plugins::diagnostics::withhold_server_text;
use crate::plugins::hook_errors::Hook;
use crate::plugins::{
    run_hook, BindParams, BindPosition, ExecuteContext, StatementPlan, PLUGIN_DENIED,
    PLUGIN_FAILED, PROTOCOL_VIOLATION, UNSUPPORTED,
};
use crate::pool::ConnectionPool;
use crate::server::Server;

use super::{Client, READY_FOR_QUERY_SIZE};

impl<S, T> Client<S, T>
where
    S: tokio::io::AsyncRead + std::marker::Unpin,
    T: tokio::io::AsyncWrite + std::marker::Unpin,
{
    /// Run the plan of a simple Query right before it's sent. Returns the message
    /// to send, or None if the client has been answered with an error.
    pub(super) async fn run_query_hook(
        &mut self,
        plan: &Arc<StatementPlan>,
        message: BytesMut,
        server: &mut Server,
        pool: &ConnectionPool,
    ) -> Result<Option<BytesMut>, Error> {
        let (rewritten, began_transaction, interrupted) = {
            let mut ctx = ExecuteContext::new(&pool.settings, self.identity.as_ref())
                .with_server(server, true);
            let hook = plan.hooks.on_execute_query(&mut ctx, plan);
            let rewritten = run_hook(pool.settings.plugin_hook_timeout, hook).await;
            (rewritten, ctx.began_transaction(), ctx.interrupted())
        };
        self.implicit_transaction |= began_transaction;
        if interrupted {
            server.mark_bad("a plugin hook was cut off while it queried the server");
        }
        // A hook that lost the server, cut off or by an I/O error on its
        // query, may have run something with effects, which sending the
        // client's request again would repeat.
        if interrupted || server.is_bad() {
            self.write.forwarded();
        }

        let message = match rewritten {
            Ok(Some(sql)) => simple_query(&sql),
            Ok(None) => message,
            Err(err) => {
                self.abandon_implicit_transaction(server).await?;
                let message = plan.hook_failed(Hook::Execute, &err);
                self.refuse_query(&message, Some(server)).await?;
                return Ok(None);
            }
        };

        // The plan applies to the results of this query.
        if plan.wants_response {
            self.response_rewriter.query(plan.clone());
        }

        Ok(Some(message))
    }

    /// Run the checkout hook of the simple Query about to be sent, if it has a
    /// plan. Returns an error message if the hook refused it.
    pub(super) async fn run_query_checkout_hook(
        &mut self,
        pool: &ConnectionPool,
    ) -> Result<Option<String>, Error> {
        let plan = match self.query_plan.clone() {
            Some(plan) => plan,
            None => return Ok(None),
        };
        let mut ctx = ExecuteContext::new(&pool.settings, self.identity.as_ref());
        let params = BindParams::default();
        let hook = plan.hooks.before_checkout(&mut ctx, &plan, &params);
        match run_hook(pool.settings.plugin_hook_timeout, hook).await {
            Ok(()) => Ok(None),
            Err(err) => Ok(Some(plan.hook_failed(Hook::Checkout, &err))),
        }
    }

    /// Run the plugin hooks of the batch's Binds that come before a server is
    /// checked out. Returns an error message if a hook rejected the batch.
    pub(super) async fn run_checkout_hooks(
        &mut self,
        pool: &ConnectionPool,
    ) -> Result<Option<String>, Error> {
        for data in self.extended_protocol_data_buffer.iter() {
            let (data, plan) = match data {
                ExtendedProtocolData::Bind {
                    data,
                    plan: Some(plan),
                    ..
                } => (data, plan),
                _ => continue,
            };

            let bind: Bind = data.try_into()?;
            let params = bind.params();
            // A Bind that doesn't fit its statement is refused by `run_bind_hooks`.
            if params.len() != plan.client_params {
                continue;
            }

            let mut ctx = ExecuteContext::new(&pool.settings, self.identity.as_ref());
            let hook = plan.hooks.before_checkout(&mut ctx, plan, &params);
            if let Err(err) = run_hook(pool.settings.plugin_hook_timeout, hook).await {
                return Ok(Some(plan.hook_failed(Hook::Checkout, &err)));
            }
        }

        Ok(None)
    }

    /// Run the plugin hooks for the Binds in the batch, before anything is sent
    /// to the server. Returns an error message if a hook rejected the batch.
    /// `sync`: the batch ends with a Sync, not a Flush.
    pub(super) async fn run_bind_hooks(
        &mut self,
        pool: &ConnectionPool,
        server: &mut Server,
        sync: bool,
    ) -> Result<Option<String>, Error> {
        let rejected = match self.run_bind_hooks_inner(pool, server, sync).await? {
            // The hooks have read the client's values, and added theirs.
            None => self
                .pack_in_lists()?
                .map(|why| with_sqlstate(UNSUPPORTED, why)),
            rejected => rejected,
        };
        if rejected.is_some() {
            self.abandon_implicit_transaction(server).await?;
        }
        Ok(rejected)
    }

    /// Pack the values of the batch's Binds whose statements the server has
    /// with their IN lists as arrays (`in_lists`). Last, as what reads a
    /// Bind before it's sent reads the client's own values. Returns why a
    /// Bind's can't be packed.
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

    async fn run_bind_hooks_inner(
        &mut self,
        pool: &ConnectionPool,
        server: &mut Server,
        sync: bool,
    ) -> Result<Option<String>, Error> {
        self.batch_state.clear();
        if self.executes_stale_portal()? {
            return Ok(Some(with_sqlstate(
                PLUGIN_DENIED,
                "a portal bound before the identity or the plugin configuration changed can't be executed: bind it again",
            )));
        }
        let carried = self.first_carried_execute()?;
        for index in 0..self.extended_protocol_data_buffer.len() {
            let planned = matches!(
                self.extended_protocol_data_buffer[index],
                ExtendedProtocolData::Bind { plan: Some(_), .. }
            );
            if !planned {
                continue;
            }
            let execution = self.execution_of(index)?;
            let overtaken = match execution {
                Some(execution) => self.overtaken(index, execution)?,
                None => false,
            };
            let (data, plan) = match &mut self.extended_protocol_data_buffer[index] {
                ExtendedProtocolData::Bind {
                    data,
                    plan: Some(plan),
                    ..
                } => (data, plan.clone()),
                _ => continue,
            };

            let bind: Bind = (&*data).try_into()?;
            let mut params = bind.params();

            if params.len() != plan.client_params {
                return Ok(Some(with_sqlstate(
                    PROTOCOL_VIOLATION,
                    &format!(
                        "bind message supplies {} parameters, but prepared statement requires {}",
                        params.len(),
                        plan.client_params
                    ),
                )));
            }

            let position = BindPosition {
                locks_released: self.releasing_binds.iter().any(|bind| *bind < index)
                    || carried.is_some_and(|execute| execute < index),
                deferred: execution.is_none(),
                overtaken,
            };
            let (result, began_transaction, interrupted) = {
                let mut ctx = ExecuteContext::new(&pool.settings, self.identity.as_ref())
                    .with_server(&mut *server, sync)
                    .with_batch(&mut self.batch_state, position);
                let hook = plan.hooks.on_bind(&mut ctx, &plan, &mut params);
                let result = run_hook(pool.settings.plugin_hook_timeout, hook).await;
                (result, ctx.began_transaction(), ctx.interrupted())
            };
            self.implicit_transaction |= began_transaction;
            if interrupted {
                server.mark_bad("a plugin hook was cut off while it queried the server");
            }
            // A hook that lost the server, cut off or by an I/O error on its
            // query, may have run something with effects, which sending the
            // client's request again would repeat.
            if interrupted || server.is_bad() {
                self.write.forwarded();
            }

            if let Err(err) = result {
                return Ok(Some(plan.hook_failed(Hook::Bind, &err)));
            }

            if params.len() != plan.client_params + plan.appended_param_types.len() {
                error!(
                    "Plugin bind hook produced {} parameters, expected {}",
                    params.len(),
                    plan.client_params + plan.appended_param_types.len()
                );
                return Ok(Some(with_sqlstate(
                    PLUGIN_FAILED,
                    "plugin produced the wrong number of parameters",
                )));
            }

            if params.modified() {
                *data = bind.with_params(params).try_into()?;
            }
        }

        self.transaction_end_after_rows_hook()
    }

    /// Where the batch executes the portal the Bind at `index` makes, if it
    /// does before binding it again.
    fn execution_of(&self, index: usize) -> Result<Option<usize>, Error> {
        let portal = match &self.extended_protocol_data_buffer[index] {
            ExtendedProtocolData::Bind { data, .. } => Bind::get_portal(data)?,
            _ => return Ok(None),
        };
        for (at, data) in self
            .extended_protocol_data_buffer
            .iter()
            .enumerate()
            .skip(index + 1)
        {
            match data {
                ExtendedProtocolData::Execute { data } if Execute::get_portal(data)? == portal => {
                    return Ok(Some(at))
                }
                ExtendedProtocolData::Bind { data, .. } if Bind::get_portal(data)? == portal => {
                    return Ok(None)
                }
                _ => (),
            }
        }
        Ok(None)
    }

    /// Whether a planned portal bound between `index` and `execution` is
    /// executed before `execution`. See `BindPosition::overtaken`.
    fn overtaken(&self, index: usize, execution: usize) -> Result<bool, Error> {
        let mut later = HashSet::new();
        for data in self
            .extended_protocol_data_buffer
            .range(index + 1..execution)
        {
            match data {
                ExtendedProtocolData::Bind {
                    data,
                    plan: Some(_),
                    ..
                } => {
                    later.insert(Bind::get_portal(data)?);
                }
                ExtendedProtocolData::Execute { data }
                    if later.contains(&Execute::get_portal(data)?) =>
                {
                    return Ok(true)
                }
                _ => (),
            }
        }
        Ok(false)
    }

    /// Where in a batch with plugin plans the first Execute of a portal not
    /// bound earlier in the batch is. Such a portal was bound in an earlier
    /// batch of the transaction, so pgcat can't see here what its statement
    /// does: it may write rows or end the transaction.
    fn first_carried_execute(&self) -> Result<Option<usize>, Error> {
        let buffer = &self.extended_protocol_data_buffer;
        let planned = |data: &ExtendedProtocolData| {
            matches!(data, ExtendedProtocolData::Bind { plan: Some(_), .. })
        };
        if !buffer.iter().any(planned) {
            return Ok(None);
        }
        Ok(self.carried_executes()?.first().map(|(index, _)| *index))
    }

    /// A planned portal bound in an earlier batch is executed after the
    /// identity or what the plugins check changed: its hooks checked the old one, and
    /// a suspended portal returns rows the server read under it.
    fn executes_stale_portal(&self) -> Result<bool, Error> {
        if self.portal_plans.is_empty() {
            return Ok(false);
        }
        Ok(self.carried_executes()?.iter().any(|(_, portal)| {
            self.portal_plans
                .get(portal)
                .is_some_and(|plan| plan.authorization != self.authorization)
        }))
    }

    /// The batch's Executes of portals not bound earlier in it, where they are
    /// and the portal's name.
    pub(super) fn carried_executes(&self) -> Result<Vec<(usize, String)>, Error> {
        let mut bound = HashSet::new();
        let mut carried = Vec::new();
        for (index, data) in self.extended_protocol_data_buffer.iter().enumerate() {
            match data {
                ExtendedProtocolData::Bind { data, .. } => {
                    bound.insert(Bind::get_portal(data)?);
                }
                ExtendedProtocolData::Execute { data } => {
                    let portal = Execute::get_portal(data)?;
                    if !bound.contains(&portal) {
                        carried.push((index, portal));
                    }
                }
                _ => (),
            }
        }
        Ok(carried)
    }

    /// A statement whose rows a plugin rewrites is followed, in the same batch,
    /// by one that ends the transaction: if the hook failed, the server would
    /// have committed what the client is told failed. Refused.
    fn transaction_end_after_rows_hook(&self) -> Result<Option<String>, Error> {
        let mut hooked = false;
        for (index, data) in self.extended_protocol_data_buffer.iter().enumerate() {
            if let ExtendedProtocolData::Bind { plan, .. } = data {
                if hooked && self.ending_binds.contains(&index) {
                    return Ok(Some(with_sqlstate(
                        UNSUPPORTED,
                        "a statement whose results a plugin rewrites can't be followed by COMMIT or ROLLBACK in the same batch",
                    )));
                }
                hooked |= plan.as_ref().is_some_and(|plan| plan.wants_response);
            }
        }
        Ok(None)
    }

    /// A hook had pgcat open a transaction for the batch, and the batch was
    /// rejected before it was sent: roll it back.
    pub(super) async fn abandon_implicit_transaction(
        &mut self,
        server: &mut Server,
    ) -> Result<(), Error> {
        if std::mem::take(&mut self.implicit_transaction) {
            // Cut off mid-exchange, the connection goes, and pgcat's
            // transaction with it.
            if server.is_bad() {
                server.forget_transaction();
            } else {
                server.query_checked("ROLLBACK").await?;
            }
        }
        Ok(())
    }

    /// After a refusal: true if the server must be let go, because a hook was
    /// cut off with it mid-exchange. If the client's transaction (or, in
    /// session mode, its session) went with it, the client can't go on.
    pub(super) fn server_lost(&self, server: &Server) -> Result<bool, Error> {
        if !server.is_bad() {
            return Ok(false);
        }
        if server.in_transaction() || !self.transaction_mode {
            return Err(Error::ServerError);
        }
        Ok(true)
    }

    /// Before a batch or query is sent: if a response hook failing in it could
    /// leave writes behind, run it in a transaction pgcat opens, unless the
    /// client is in one.
    pub(super) async fn begin_implicit_transaction(
        &mut self,
        server: &mut Server,
    ) -> Result<(), Error> {
        // A hook opened one already, to read rows the batch writes.
        if self.implicit_transaction {
            self.response_rewriter.wrapped();
            return Ok(());
        }
        if server.in_transaction() || !self.response_rewriter.needs_transaction() {
            return Ok(());
        }
        server.query_checked("BEGIN").await?;
        self.implicit_transaction = true;
        self.response_rewriter.wrapped();
        Ok(())
    }

    /// What the round trip the server just answered did: whether a response
    /// hook failed, and whether the client began a transaction of its own in
    /// the one pgcat opened for it, which is then the client's. Postgres warns
    /// of a BEGIN inside a transaction (25001) only at client_min_messages
    /// warning or lower: the batch's own BEGIN counts too. Neither outlives the
    /// round trip: a later one may run once that transaction has ended.
    pub(super) fn take_round_outcome(&mut self) -> (bool, bool) {
        let (failed, client_began) = self.response_rewriter.take_outcome();
        (
            failed,
            std::mem::take(&mut self.batch_begins) || client_began,
        )
    }

    /// Once the server's reply to a batch is complete (`response` ends with its
    /// ReadyForQuery): if a response hook failed, the batch mustn't stand, as if
    /// the server had raised the error. A transaction pgcat opened for it is
    /// rolled back, the client's fails. Otherwise pgcat commits its transaction;
    /// the client gets the COMMIT's error, if any, withheld like the server's
    /// other replies: a deferred constraint can quote a protected value.
    pub(super) async fn finish_batch(
        &mut self,
        mut response: BytesMut,
        server: &mut Server,
    ) -> Result<BytesMut, Error> {
        if server.is_data_available() {
            return Ok(response);
        }

        let (failed, client_began) = self.take_round_outcome();
        let implicit = std::mem::take(&mut self.implicit_transaction) && !client_began;
        if !failed && !implicit {
            return Ok(response);
        }

        let status = match response.len().checked_sub(READY_FOR_QUERY_SIZE) {
            Some(at) if response[at] == b'Z' => response[at + READY_FOR_QUERY_SIZE - 1],
            _ => {
                server.mark_bad("expected ReadyForQuery at the end of the batch");
                return Err(Error::ProtocolSyncError(
                    "expected ReadyForQuery at the end of the batch".into(),
                ));
            }
        };
        response.truncate(response.len() - READY_FOR_QUERY_SIZE);

        match (implicit, status) {
            // The batch ended the transaction pgcat opened itself.
            (true, b'I') => (),
            (true, b'T') if !failed => {
                if let Some(mut error) = server.run_statement("COMMIT").await? {
                    if self.withhold_server_text {
                        withhold_server_text(&mut error);
                    }
                    response.put(error);
                }
            }
            (true, _) => server.query_checked("ROLLBACK").await?,
            (false, _) => server.fail_transaction().await?,
        }

        if server.transaction_status() == b'I' {
            if let Some(observer) = self.observer.as_deref_mut() {
                observer.idle();
            }
        }

        response.put(ready_for_query_status(server.transaction_status()));
        Ok(response)
    }

    /// Rewrite a chunk of the server's reply for planned statements.
    pub(super) async fn rewrite_response(
        &mut self,
        response: BytesMut,
        server: &mut Server,
        pool: &ConnectionPool,
    ) -> Result<BytesMut, Error> {
        if !self.response_rewriter.active() {
            return Ok(response);
        }

        // The server is busy sending the response, hooks can't query it now.
        let mut ctx = ExecuteContext::new(&pool.settings, self.identity.as_ref());

        match self.response_rewriter.process(response, &mut ctx).await {
            Ok(response) => Ok(response),
            Err(err) => {
                // We don't know where we are in the server's reply anymore.
                server.mark_bad(&format!("could not rewrite response: {}", err));
                self.response_rewriter.reset();
                error_response_terminal(
                    &mut self.write,
                    "pgcat could not follow the server's response",
                )
                .await?;
                Err(err)
            }
        }
    }
}
