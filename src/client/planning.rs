//! Planning the client's statements: running the query parser and the
//! plugins on Query and Parse messages, routing Binds, keeping each prepared
//! statement's plan, and planning again after a reload changes the plugin
//! configuration.

use crate::errors::{ClientIdentifier, Error};
use crate::identity::{clears_identity, might_concern_identity, utf8_client, IdentityCommand};
use bytes::BytesMut;
use log::{debug, warn};
use std::sync::Arc;

use crate::messages::*;
use crate::next_id;
use crate::plugins::hook_errors::Hook;
use crate::plugins::statement_plans::{Cached, Effects};
use crate::plugins::{
    run_hook, statements_to_sql, PluginOutput, StatementPlan, IDENTITY_REFUSED, LIMIT_EXCEEDED,
    MAX_PARAMS, PLUGIN_DENIED, PLUGIN_FAILED, UNSUPPORTED,
};
use crate::pool::{get_pool, pools_generation, ConnectionPool, PoolSettings};
use crate::query_router::{QueryRouter, Route};
use crate::relations::RelationSnap;
use crate::scatter::{Gather, Plan};
use crate::server::Server;
use crate::sql;
use crate::sql_observer::{self, Gap, QueryAdmission, Snap};
use crate::startup_settings;
use crate::trace_context;

use super::identity::tenant_parameter_error;
use super::scatter::{Copied, Part, Scatter};
use super::{
    is_lock_release, is_transaction_begin, is_transaction_end, stale_plan_error, Client,
    LocalStatement, ANOTHER_SHARD, NEEDS_EVERY_ROW, NOT_ALONE, NOT_COPY_ROWS, NOT_ROWS_WITH_KEYS,
};

/// What pgcat does with a Parse message.
enum ParseOutcome {
    /// Answers it itself.
    Local(LocalStatement),
    /// Rejects it, with this error sent at the next Sync or Flush.
    Rejected(String),
    /// Sends this message to the server, possibly rewritten by plugins, with
    /// the plugins' plan.
    Server {
        message: BytesMut,
        plan: Option<Arc<StatementPlan>>,
        /// Whether the statement ends a transaction, if pgcat could parse it.
        ends_transaction: Option<bool>,
        /// Whether a plugin changed the client's SQL text.
        rewritten: bool,
        /// Whether the statement releases locks (it ends the transaction or
        /// rolls back to a savepoint), if pgcat could parse it.
        releases_locks: Option<bool>,
        /// Whether the statement begins a transaction.
        begins_transaction: bool,
        /// Where the statement's Binds are routed.
        route: Route,
    },
}

impl<S, T> Client<S, T>
where
    S: tokio::io::AsyncRead + std::marker::Unpin,
    T: tokio::io::AsyncWrite + std::marker::Unpin,
{
    /// Runs the query parser and the plugins on a simple Query. Returns the
    /// message to send to the server, possibly rewritten, with how it runs on
    /// several shards if it has to and where it is routed, or `None` if the
    /// client has already been answered. `server` is the server the client
    /// holds, if any.
    pub(super) async fn run_query_plugins(
        &mut self,
        query_router: &mut QueryRouter,
        message: BytesMut,
        infer: bool,
        server: Option<&mut Server>,
        client_identifier: &ClientIdentifier,
    ) -> Result<Option<(BytesMut, Option<Scatter>, Route)>, Error> {
        if infer && self.routes_by_shape() && query_router.route_by_shape(&message) {
            return Ok(Some((message, None, Route::default())));
        }

        let ast = match query_router.parse(&message) {
            Ok(ast) => ast,
            Err(error) => {
                if query_router.rejects_unparsed(&message) {
                    self.observe_gap(query_router, Gap::RefusedUnparsed);
                    warn!(
                        "Rejecting query the parser can't handle: {} (client: {})",
                        error, client_identifier
                    );
                    self.refuse_query(
                        &with_sqlstate(
                            UNSUPPORTED,
                            &format!("query rejected, pgcat could not parse it: {}", error),
                        ),
                        server,
                    )
                    .await?;
                    return Ok(None);
                }

                self.observe_gap(query_router, Gap::UnparsedQuery);
                warn!(
                    "Query parsing error: {} (client: {})",
                    error, client_identifier
                );
                return Ok(Some((message, None, Route::default())));
            }
        };

        // The SQL observer records the statements as the client sent them,
        // before plugins rewrite or refuse them.
        if !self.sql_observed {
            query_router
                .pool_settings()
                .sql_observer
                .attempts(ast.len(), self.caller());
            let pool = &query_router.pool_settings().sql_observer;
            if pool.enabled() {
                // The relations of each statement, from the client's AST.
                for statement in &ast {
                    let relations = match self.observer.as_deref_mut() {
                        Some(observer) => observer.classify(pool, statement),
                        None => RelationSnap::UNKNOWN,
                    };
                    pool.relation_attempt(relations, self.caller());
                }
            }
            if self.traces.is_some() || self.observer.is_some() {
                let invalidate = sql_observer::invalidation(&ast);
                if invalidate == sql_observer::Invalidate::Both {
                    trace_context::statements_discarded(&mut self.traces);
                }
                if let Some(observer) = self.observer.as_deref_mut() {
                    observer.admit_query(QueryAdmission::Parsed(invalidate));
                }
            }
        }

        let (message, ast) = if query_router.plugins_enabled() {
            let timeout = query_router.pool_settings().plugin_hook_timeout;
            let plugins = query_router.execute_query_plugins(&ast, self.identity());
            let result = match run_hook(timeout, plugins).await {
                Ok(result) => result,
                Err(err) => {
                    let message = query_router.chain_failed(Hook::Query, &err);
                    self.refuse_query(&message, server).await?;
                    return Ok(None);
                }
            };

            let rewritten = match result.output {
                PluginOutput::Allow => (message, ast),

                PluginOutput::Overwrite(statements) => {
                    debug!("Plugin rewrote query");
                    match statements_to_sql(&statements) {
                        Ok(sql) => (simple_query(&sql), statements),
                        Err(error) => {
                            self.refuse_query(&error, server).await?;
                            return Ok(None);
                        }
                    }
                }

                PluginOutput::Intercept(result) => {
                    write_all(&mut self.write, result).await?;
                    return Ok(None);
                }

                PluginOutput::Deny(error) => {
                    self.refuse_query(&or_sqlstate(PLUGIN_DENIED, &error), server)
                        .await?;
                    return Ok(None);
                }
            };

            // A response hook that fails couldn't undo what the query
            // committed, so a query with one can't end a transaction.
            if result.plan.as_ref().is_some_and(|plan| plan.wants_response)
                && rewritten.1.iter().any(is_transaction_end)
            {
                let error = "a query whose results a plugin rewrites can't also COMMIT or ROLLBACK";
                self.refuse_query(&with_sqlstate(UNSUPPORTED, error), server)
                    .await?;
                return Ok(None);
            }

            // The plan's hooks run when the query is sent to the server.
            self.query_plan = result.plan.map(Arc::new);

            rewritten
        } else {
            (message, ast)
        };

        let mut scatter = None;
        let mut route = Route::default();
        if query_router.query_parser_enabled() {
            if infer {
                let _ = query_router.infer(&ast);
            }
            route = query_router.route_of(&ast);
            // A statement for several shards checks out each shard's server in
            // turn, so it runs only when the client holds no server, in
            // transaction mode, with no plugin plan whose hooks would run on a
            // server, and alone in its Query.
            let alone = server.is_none()
                && self.transaction_mode
                && self.query_plan.is_none()
                && ast.len() == 1;
            let planned = query_router.every_shard(&route).map(|plan| {
                if !alone {
                    return Err(plan.err().unwrap_or(NOT_ALONE));
                }
                let plan = plan?;
                let shards = query_router.parts(&plan, None).ok_or(NOT_ROWS_WITH_KEYS)?;
                // For a statement pgcat answers itself, a shard only describes
                // it, to give the column types.
                let whole = match plan {
                    Plan::DataFusion => describe_query(query_text(&message)),
                    _ => message.clone(),
                };
                let parts = shards.into_iter().map(|(shard, rows)| {
                    let query = match rows {
                        Some(insert) => simple_query(&sql::to_sql(&[insert]).ok()?),
                        None => whole.clone(),
                    };
                    Some((shard, Part::Query(query)))
                });
                let parts = parts.collect::<Option<_>>().ok_or(NOT_ROWS_WITH_KEYS)?;
                let copy = match &plan {
                    Plan::Copy(copy) => {
                        let rows = query_router.copy_rows(copy);
                        let rows = rows.filter(|_| utf8_client(&self.server_parameters));
                        Some(Copied::Rows(rows.ok_or(NOT_COPY_ROWS)?))
                    }
                    Plan::Replicate { copy: true } => Some(Copied::Whole),
                    _ => None,
                };
                let gather = match plan {
                    // pgcat compares text as UTF-8, which only a UTF-8
                    // client's text is.
                    Plan::DataFusion | Plan::Sorted(_) if !utf8_client(&self.server_parameters) => {
                        None
                    }
                    Plan::DataFusion => {
                        let sql = String::from_utf8_lossy(query_text(&message));
                        let local =
                            query_router.local(&sql, self.server_parameters.get("TimeZone"));
                        local.map(|local| Gather::local(local, true))
                    }
                    plan => Gather::new(plan, &[], true).map(|gather| {
                        gather.holding(query_router.pool_settings().scatter_memory_limit)
                    }),
                };
                let gather = gather.ok_or(NEEDS_EVERY_ROW)?;
                Ok(Scatter {
                    gather,
                    parts,
                    copy,
                })
            });
            scatter = match planned.transpose() {
                Ok(scatter) => scatter,
                Err(why) => {
                    self.query_plan = None;
                    self.refuse_query(&with_sqlstate(UNSUPPORTED, why), server)
                        .await?;
                    return Ok(None);
                }
            };
            // Statements sent together in one Query run on one server, as
            // does whatever the client sends to a server it holds. With a
            // shard inferred from sharding keys, they must all be for that
            // server.
            let on = server.as_ref().map(|server| server.address().shard);
            if (ast.len() > 1 || on.is_some())
                && query_router.infers_shard()
                && !query_router.one_server(&route, on)
            {
                self.query_plan = None;
                self.refuse_query(&with_sqlstate(UNSUPPORTED, ANOTHER_SHARD), server)
                    .await?;
                return Ok(None);
            }
        }

        Ok(Some((message, scatter, route)))
    }

    /// Runs the query parser and the plugins on a Parse message, then buffers
    /// it. A rejected Parse is not buffered, and the error is sent at the next
    /// Sync or Flush.
    pub(super) async fn handle_parse(
        &mut self,
        query_router: &mut QueryRouter,
        message: BytesMut,
        pool: &ConnectionPool,
        infer: bool,
        client_identifier: &ClientIdentifier,
    ) -> Result<(), Error> {
        if self.discarding_extended_messages() {
            return Ok(());
        }

        // Whether the statement may change a startup setting is recorded now,
        // because a later batch may only bind it.
        self.prepared_changes_settings |=
            startup_settings::may_change(&message, &self.startup_settings.other);
        let name = Parse::get_name(&message)?;
        match startup_settings::says_default(&message) {
            true => self.default_statements.insert(name),
            false => self.default_statements.remove(&name),
        };

        self.parse_meta = Snap::Unparsed;

        // `pgcat.next_id()` and identity commands are answered by pgcat and
        // never reach the server.
        let text = query_text(&message);
        if let Some(ids) = next_id::asked(text) {
            self.parse_meta = Snap::Excluded;
            return self.buffer_local_parse(&message, LocalStatement::next_id(ids), 0);
        }

        let guard = pool.settings.tenant_guard.as_ref();
        let mut effects = Effects::default();
        if might_concern_identity(text) || guard.is_some_and(|guard| guard.might_refuse(text)) {
            let query = Parse::get_query(&message)?;

            if let Some(error) = tenant_parameter_error(&query, guard) {
                self.extended_protocol_error = Some(or_sqlstate(PLUGIN_DENIED, &error));
                return Ok(());
            }

            match IdentityCommand::parse(&query) {
                Ok(Some(command)) => {
                    return match self.verify_identity_command(query_router, command).await {
                        Ok(action) => {
                            self.parse_meta = Snap::Excluded;
                            let statement = LocalStatement {
                                verified_with: self.verifier_generation,
                                ..LocalStatement::identity(action)
                            };
                            self.buffer_local_parse(&message, statement, 0)
                        }
                        Err(error) => {
                            self.extended_protocol_error =
                                Some(or_sqlstate(IDENTITY_REFUSED, &error));
                            Ok(())
                        }
                    };
                }
                Ok(None) => (),
                Err(error) => {
                    self.extended_protocol_error = Some(or_sqlstate(UNSUPPORTED, &error));
                    return Ok(());
                }
            }

            effects = Effects {
                resets_session: clears_identity(&query),
                may_change_tenant: guard.is_some_and(|guard| guard.might_set_tenant(text)),
                begins_transaction: false,
            };
        }

        let coverage = query_router.plan_generation();
        let original = message.clone();

        match self
            .plan_parse(query_router, message, infer, client_identifier)
            .await?
        {
            ParseOutcome::Local(statement) => {
                self.buffer_local_parse(&original, statement, coverage)
            }

            ParseOutcome::Rejected(error) => {
                self.extended_protocol_error = Some(error);
                Ok(())
            }

            ParseOutcome::Server {
                message,
                plan,
                ends_transaction,
                rewritten,
                releases_locks,
                begins_transaction,
                route,
            } => {
                let name = Parse::get_name(&message)?;
                effects.begins_transaction = begins_transaction;
                if query_router.plugins_enabled() {
                    let was_ender = match ends_transaction {
                        Some(false) => self.transaction_enders.remove(&name),
                        _ => !self.transaction_enders.insert(name.clone()),
                    };
                    let was_releaser = match releases_locks {
                        Some(false) => self.lock_releasers.remove(&name),
                        _ => !self.lock_releasers.insert(name.clone()),
                    };
                    self.enders_journal
                        .push((name.clone(), was_ender, was_releaser));
                }
                self.remember_statement(&name, plan, effects, route, original, coverage);
                self.buffer_parse(message, pool, rewritten)
            }
        }
    }

    /// Routes a Bind as its statement's route says. With a sharding key, it
    /// goes to the key's shard, which must be the shard of the server the
    /// client holds (`held`) and of the batch's other keys. Without one, it
    /// may go to every shard, and that plan is kept for the batch's Sync. A
    /// transaction control statement for the transaction pgcat keeps is also
    /// kept for the Sync.
    pub(super) fn route_bind(
        &mut self,
        query_router: &mut QueryRouter,
        bind: &BytesMut,
        held: Option<usize>,
    ) -> Result<(), Error> {
        if !query_router.query_parser_enabled() {
            return Ok(());
        }
        if let Some(route) = self.statements.route(&Bind::get_name(bind)?) {
            if let Some(control) = route.control.clone() {
                if held.is_none() && self.keeps(&control, query_router) {
                    self.batch_control = Some(control);
                    return Ok(());
                }
            }
            let first = !self
                .extended_protocol_data_buffer
                .iter()
                .any(|data| matches!(data, ExtendedProtocolData::Bind { .. }));
            let on = held.or(self.batch_shard.filter(|_| !first));
            let shard = query_router
                .infers_shard()
                .then(|| query_router.shard_of_bound(route, bind))
                .flatten();
            if shard.is_some() && on.is_some() && shard != on {
                let error = with_sqlstate(UNSUPPORTED, ANOTHER_SHARD);
                self.extended_protocol_error.get_or_insert(error);
                return Ok(());
            }
            self.batch_shard = on.or(shard);
            let scatter = query_router.bind(route, bind, held.is_some());
            self.scatter = self.scatter.take().or(scatter);
        }
        Ok(())
    }

    /// Keeps a statement's plan, effects and route, and the client's Parse for
    /// planning it again if the plugin configuration changes. A new statement
    /// with the same name replaces them.
    fn remember_statement(
        &mut self,
        name: &str,
        plan: Option<Arc<StatementPlan>>,
        effects: Effects,
        route: Route,
        original: BytesMut,
        coverage: u64,
    ) {
        let origin = (coverage != 0).then_some((original, coverage));
        self.statements
            .set(name.to_string(), plan, origin, effects, route);
    }

    /// Runs the query parser and the plugins on a Parse message.
    async fn plan_parse(
        &mut self,
        query_router: &mut QueryRouter,
        mut message: BytesMut,
        infer: bool,
        client_identifier: &ClientIdentifier,
    ) -> Result<ParseOutcome, Error> {
        let mut plan = None;
        let mut ends_transaction = None;
        let mut rewritten = false;
        let mut releases_locks = None;
        let mut begins_transaction = false;
        let mut route = Route::default();

        if infer && self.routes_by_shape() && query_router.route_by_shape(&message) {
            // `route_by_shape` doesn't route a query that begins or ends a
            // transaction, so this one does neither.
            ends_transaction = Some(false);
            releases_locks = Some(false);
        } else if query_router.query_parser_enabled() || query_router.plugins_enabled() {
            match query_router.parse(&message) {
                Ok(mut ast) => {
                    ends_transaction = Some(ast.iter().any(is_transaction_end));
                    releases_locks = Some(ast.iter().any(is_lock_release));
                    begins_transaction = ast.iter().any(is_transaction_begin);
                    // The SQL observer classifies the statement as the client
                    // sent it, before plugins rewrite it.
                    let relations = match self.observer.as_deref_mut() {
                        Some(observer) => observer
                            .classify_parse(&query_router.pool_settings().sql_observer, &ast),
                        None => RelationSnap::UNKNOWN,
                    };
                    self.parse_meta = Snap::known(&ast, relations);

                    if query_router.plugins_enabled() {
                        let parse: Parse = (&message).try_into()?;

                        let timeout = query_router.pool_settings().plugin_hook_timeout;
                        let plugins = query_router.execute_parse_plugins(
                            &ast,
                            parse.param_types(),
                            self.identity(),
                        );
                        let result = match run_hook(timeout, plugins).await {
                            Ok(result) => result,
                            Err(err) => {
                                return Ok(ParseOutcome::Rejected(
                                    query_router.chain_failed(Hook::Parse, &err),
                                ))
                            }
                        };

                        let rewritten_statements = match result.output {
                            PluginOutput::Allow => None,
                            PluginOutput::Overwrite(statements) => Some(statements),

                            PluginOutput::Intercept(response) => {
                                return Ok(ParseOutcome::Local(
                                    LocalStatement::from_simple_query_response(&response)?,
                                ));
                            }

                            PluginOutput::Deny(error) => {
                                return Ok(ParseOutcome::Rejected(or_sqlstate(
                                    PLUGIN_DENIED,
                                    &error,
                                )))
                            }
                        };

                        let parse = match result.plan {
                            Some(statement_plan) => {
                                if statement_plan
                                    .client_params
                                    .saturating_add(statement_plan.appended_param_types.len())
                                    > MAX_PARAMS
                                {
                                    return Ok(ParseOutcome::Rejected(with_sqlstate(
                                        LIMIT_EXCEEDED,
                                        &format!(
                                            "statements can have at most {} parameters",
                                            MAX_PARAMS
                                        ),
                                    )));
                                }

                                if parse.param_types().len() > statement_plan.client_params {
                                    return Ok(ParseOutcome::Rejected(with_sqlstate(
                                        PLUGIN_FAILED,
                                        "plugin planned fewer parameters than the statement declares",
                                    )));
                                }

                                let parse = parse.with_appended_params(
                                    statement_plan.client_params,
                                    &statement_plan.appended_param_types,
                                );
                                plan = Some(Arc::new(statement_plan));
                                parse
                            }
                            None => parse,
                        };

                        let parse = match rewritten_statements {
                            Some(statements) => {
                                debug!("Plugin rewrote prepared statement");
                                let sql = match statements_to_sql(&statements) {
                                    Ok(sql) => sql,
                                    Err(error) => return Ok(ParseOutcome::Rejected(error)),
                                };
                                let parse = parse.with_query(sql);
                                ast = statements;
                                rewritten = true;
                                parse
                            }
                            None => parse,
                        };

                        message = parse.try_into()?;
                    }

                    if query_router.query_parser_enabled() {
                        if infer {
                            let _ = query_router.infer(&ast);
                        }
                        route = query_router.route_of(&ast);
                        // The parameter types the Parse declares, so a
                        // sharding key of another type is converted.
                        let parse: Parse = (&message).try_into()?;
                        route.types = parse.param_types().to_vec();
                    }
                }

                Err(error) => {
                    if query_router.rejects_unparsed(&message) {
                        warn!(
                            "Rejecting prepared statement the parser can't handle: {} (client: {})",
                            error, client_identifier
                        );
                        return Ok(ParseOutcome::Rejected(with_sqlstate(
                            UNSUPPORTED,
                            &format!("query rejected, pgcat could not parse it: {}", error),
                        )));
                    }

                    warn!(
                        "Query parsing error: {} (client: {})",
                        error, client_identifier
                    );
                }
            }
        }

        Ok(ParseOutcome::Server {
            message,
            plan,
            ends_transaction,
            rewritten,
            releases_locks,
            begins_transaction,
            route,
        })
    }

    /// Plans with `settings` from now on. A batch being buffered was partly
    /// planned with the previous plugin configuration or sharding, so if
    /// either changed, the batch is refused at its Sync. Returns whether
    /// either changed.
    pub(super) fn plan_with(
        &mut self,
        query_router: &mut QueryRouter,
        settings: &PoolSettings,
    ) -> bool {
        let verifier = (settings.plugins != query_router.pool_settings().plugins)
            .then(|| query_router.verifier_key());
        let before = query_router.plan_generation();
        // A change in the number of shards or the sharding function makes
        // routes stale too.
        let moved = (settings.shards, &settings.sharding_function) != {
            let settings = query_router.pool_settings();
            (settings.shards, &settings.sharding_function)
        };
        query_router.update_pool_settings(settings);
        if verifier.is_some_and(|verifier| verifier != query_router.verifier_key()) {
            self.verifier_generation += 1;
            self.identity_recheck = self.identity.is_some();
            // A SET PGCAT_IDENTITY in the batch was verified with the old
            // verifier.
            if !self.pending_identity.is_empty() {
                self.extended_protocol_error
                    .get_or_insert_with(stale_plan_error);
            }
        }
        self.withhold_server_text = query_router.withholds_server_text();
        let changed = query_router.plan_generation() != before;
        if changed {
            self.authorization += 1;
        }
        if (changed || moved) && !self.extended_protocol_data_buffer.is_empty() {
            self.extended_protocol_error
                .get_or_insert_with(stale_plan_error);
        }
        changed || moved
    }

    /// Plans with the plugins of the client's pool as reloaded since the client
    /// last looked, keeping the server the client holds, which is still the
    /// same database. Costs an atomic load unless there was a reload. Returns
    /// whether the plugin configuration or the sharding changed.
    pub(super) fn follow_reload(&mut self, query_router: &mut QueryRouter) -> bool {
        let generation = pools_generation();
        if generation == self.pools_generation {
            return false;
        }
        self.pools_generation = generation;
        match get_pool(&self.pool_name, &self.username) {
            Some(current) if current.settings.plugins != query_router.pool_settings().plugins => {
                self.plan_with(query_router, &current.settings)
            }
            _ => false,
        }
    }

    /// Refuses the client's Query, FunctionCall or batch, planned before a
    /// reload changed the plugin configuration, rather than run a plan made
    /// for another configuration. Returns whether the client was answered.
    pub(super) async fn refuse_stale_plan(&mut self, code: u8) -> Result<bool, Error> {
        match code {
            // A FunctionCall was checked against the previous plugins.
            b'Q' | b'F' => {
                self.query_plan = None;
                self.refuse_query(&stale_plan_error(), None).await?;
                Ok(true)
            }
            b'S' | b'H' => match self.extended_protocol_error.take() {
                Some(error) => {
                    self.reject_batch(&error, code == b'S', None).await?;
                    Ok(true)
                }
                None => Ok(false),
            },
            _ => Ok(false),
        }
    }

    /// Plans again, from the client's Parse, a statement prepared before the
    /// plugin configuration changed (for example, a plugin checks another
    /// table after a reload), before it is bound. Returns an error message if
    /// the statement can no longer be used.
    pub(super) async fn replan_stale_statement(
        &mut self,
        query_router: &mut QueryRouter,
        bind: &BytesMut,
        pool: &ConnectionPool,
        client_identifier: &ClientIdentifier,
    ) -> Result<Option<String>, Error> {
        let coverage = query_router.plan_generation();
        if coverage == 0 && !self.statements.has_origins() {
            return Ok(None);
        }

        // Statements pgcat answers itself, such as identity commands, stay
        // valid. One a plugin answered has an origin, and is refused below
        // once the plan generation changed.
        let name = Bind::get_name(bind)?;
        if self.local_statements.contains_key(&name) && self.statements.origin(&name).is_none() {
            return Ok(None);
        }

        let stale = || {
            Some(format!(
                "prepared statement \"{}\" was prepared before the plugin configuration changed, prepare it again",
                name
            ))
        };

        let original = match self.statements.origin(&name) {
            Some((_, planned_with)) if *planned_with == coverage => return Ok(None),
            // A plugin's answer, from a configuration that has changed since.
            // The Bind fails with an error, and the session goes on, so the
            // client can prepare the statement again on this connection.
            Some(_) if self.local_statements.contains_key(&name) => {
                return Ok(stale().map(|message| with_sqlstate(PLUGIN_FAILED, &message)));
            }
            Some((original, _)) => original.clone(),
            None if coverage == 0 => return Ok(None),
            // Prepared before any plugin that plans statements was enabled, so
            // no plugin rewrote it.
            None => match self.statements.cached(&name) {
                // Unless its IN lists were packed as arrays: then the client's
                // own SQL isn't kept.
                Some(Cached { lists: Some(_), .. }) => return Ok(stale()),
                Some(Cached { parse, .. }) => {
                    parse.as_ref().clone().named(name.clone()).try_into()?
                }
                None if self.prepared_statements_enabled => return Ok(None),
                None => BytesMut::new(),
            },
        };

        // Without the prepared statement cache, the server has the statement
        // under the client's name, so it can't be replaced behind the
        // client's back.
        if !self.prepared_statements_enabled || original.is_empty() {
            return Ok(stale());
        }

        // The statement's name isn't logged: the client chose it, and it may
        // contain anything.
        debug!("Planning prepared statement again after a reload");

        match self
            .plan_parse(query_router, original.clone(), false, client_identifier)
            .await?
        {
            ParseOutcome::Server {
                message,
                plan,
                rewritten,
                route,
                ..
            } => {
                let effects = self.statements.effects(&name).unwrap_or_default();
                self.remember_statement(&name, plan, effects, route, original, coverage);

                match pool.register_parse_to_cache((&message).try_into()?) {
                    Some((parse, hash, lists)) => {
                        let cached = Cached::replanned(
                            self.statements.cached(&name),
                            parse,
                            hash,
                            rewritten,
                            lists,
                        );
                        self.statements.cache(name, Some(cached));
                        Ok(None)
                    }
                    None => Ok(stale()),
                }
            }
            ParseOutcome::Rejected(error) => Ok(Some(error)),
            ParseOutcome::Local(_) => Ok(stale()),
        }
    }

    /// The plan for the statement a Bind or Describe message refers to.
    pub(super) fn statement_plan(
        &self,
        statement_name: fn(&BytesMut) -> Result<String, Error>,
        message: &BytesMut,
    ) -> Result<Option<Arc<StatementPlan>>, Error> {
        if self.statements.is_empty() {
            return Ok(None);
        }

        Ok(self.statements.plan(&statement_name(message)?))
    }
}
