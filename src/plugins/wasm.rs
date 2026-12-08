//! `[plugins.wasm]`: a pool's statements go through a `.wasm` module, which
//! allows, refuses or rewrites each, and can ask for its Binds and rows
//! (`wit/pgcat.wit`).
//!
//! The module reads and writes SQL text, never a parse tree: pgcat parses
//! what it returns. A statement keeps the module that planned it, so a
//! reload that changes the module takes effect when the statement is planned
//! again, and never between a statement's hooks.

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;

use super::registry::ConfiguredPlugin;
use super::{
    BindParams, DataRow, ExecuteContext, PluginContext, PluginOutput, PluginResult, RowsContext,
    StatementHooks, StatementPlan, PLUGIN_DENIED,
};
use crate::errors::Error;
use crate::identity::Identity;
use crate::messages::with_sqlstate;
use crate::pool::PoolSettings;
use crate::sql::{self, Statement};
use crate::wasm::plugin::pgcat::plugin::types as wit;
use crate::wasm::Plugin;

/// The plugin of `[plugins.wasm]`. The section is the module's
/// [`Source`](crate::wasm::Source), and turns it on.
pub struct Wasm;

/// The largest `plan.state` a module may attach to a statement. Prepared
/// statements retain their plan until closed, so capping the state bounds the
/// memory a module can pin per statement.
const MAX_PLAN_STATE_BYTES: usize = 64 << 10;

/// The module failed: its statement fails (`XX000`).
fn failed(why: impl Into<String>) -> Error {
    Error::PluginError(why.into())
}

/// The module refused a Bind or rows, and says why.
fn refused(why: String) -> Error {
    Error::PluginError(with_sqlstate(PLUGIN_DENIED, &why))
}

fn session(settings: &PoolSettings, identity: Option<&Identity>) -> wit::Session {
    wit::Session {
        database: settings.db.clone(),
        user: settings.user.username.clone(),
        tenant: identity.and_then(Identity::tenant).map(str::to_string),
    }
}

fn build_plan(
    module: &Plugin,
    plan: wit::Plan,
    client_params: usize,
) -> Result<StatementPlan, Error> {
    if plan.state.len() > MAX_PLAN_STATE_BYTES {
        return Err(failed(format!(
            "the wasm module's plan state exceeds {MAX_PLAN_STATE_BYTES} bytes"
        )));
    }
    let hooks = Hooks {
        module: module.clone(),
        wanted: plan.hooks,
    };
    let appended = plan.appended_param_types.iter().map(|oid| *oid as i32);
    let mut planned = StatementPlan::new(Arc::new(hooks), Box::new(plan.state))
        .with_client_params(client_params)
        .with_appended_params(appended.collect());
    planned.wants_response = plan.hooks.contains(wit::Hooks::ROWS);
    Ok(planned)
}

async fn decide(
    module: &Plugin,
    context: &PluginContext<'_>,
    statements: &[Statement],
    parse: bool,
) -> Result<PluginResult, Error> {
    let client_params = context.client_param_count(statements);
    let statement = wit::Statement {
        sql: sql::to_sql(statements).map_err(|_| failed("the statement can't be printed"))?,
        param_types: context
            .declared_param_types
            .iter()
            .map(|oid| *oid as u32)
            .collect(),
        client_params: client_params as u32,
    };
    // A prepared statement outlives the identity it's prepared under.
    let identity = context.identity().filter(|_| !parse);
    let session = session(context.pool_settings(), identity);

    let verdict = module
        .call_async(move |plugin, store| {
            let plugin = plugin.instantiate(&mut *store)?;
            match parse {
                true => plugin.call_on_parse(store, &session, &statement),
                false => plugin.call_on_query(store, &session, &statement),
            }
        })
        .await
        .map_err(failed)?;

    let output = match verdict.decision {
        wit::Decision::Allow => PluginOutput::Allow,
        wit::Decision::Deny(why) => PluginOutput::Deny(with_sqlstate(PLUGIN_DENIED, &why)),
        wit::Decision::Rewrite(sql) => PluginOutput::Overwrite(
            sql::parse(&sql).map_err(|_| failed("the wasm module's rewrite is not SQL"))?,
        ),
    };
    let plan = verdict
        .plan
        .map(|plan| build_plan(module, plan, client_params))
        .transpose()?;
    Ok(PluginResult { output, plan })
}

#[async_trait]
impl ConfiguredPlugin for Wasm {
    type Config = Plugin;

    fn enabled(&self, _: &Plugin) -> bool {
        true
    }

    async fn on_query(
        &self,
        module: &Plugin,
        context: &PluginContext<'_>,
        statements: &[Statement],
    ) -> Result<PluginResult, Error> {
        decide(module, context, statements, false).await
    }

    async fn on_parse(
        &self,
        module: &Plugin,
        context: &PluginContext<'_>,
        statements: &[Statement],
    ) -> Result<PluginResult, Error> {
        decide(module, context, statements, true).await
    }
}

/// The hooks of a statement: the module that planned it, and the calls it
/// asked for.
struct Hooks {
    module: Plugin,
    wanted: wit::Hooks,
}

impl Hooks {
    fn state(plan: &StatementPlan) -> &[u8] {
        plan.state::<Vec<u8>>().map_or(&[], Vec::as_slice)
    }

    fn params(params: &BindParams) -> Vec<wit::Param> {
        let param = |index| wit::Param {
            format: params.format(index),
            value: params.value(index).map(<[u8]>::to_vec),
        };
        (0..params.len()).map(param).collect()
    }
}

#[async_trait]
impl StatementHooks for Hooks {
    async fn before_checkout(
        &self,
        ctx: &mut ExecuteContext<'_>,
        plan: &StatementPlan,
        params: &BindParams,
    ) -> Result<(), Error> {
        if !self.wanted.contains(wit::Hooks::BEFORE_CHECKOUT) {
            return Ok(());
        }
        let session = session(ctx.pool_settings, ctx.identity());
        let state = Self::state(plan).to_vec();
        let params = Self::params(params);
        self.module
            .call_async(move |plugin, store| {
                let plugin = plugin.instantiate(&mut *store)?;
                plugin.call_before_checkout(store, &session, &state, &params)
            })
            .await
            .map_err(failed)?
            .map_err(refused)
    }

    async fn on_bind(
        &self,
        ctx: &mut ExecuteContext<'_>,
        plan: &StatementPlan,
        params: &mut BindParams,
    ) -> Result<(), Error> {
        if !self.wanted.contains(wit::Hooks::BIND) {
            return Ok(());
        }
        let session = session(ctx.pool_settings, ctx.identity());
        let state = Self::state(plan).to_vec();
        let sent = Self::params(params);
        let sent_len = sent.len();
        let Some(returned) = self
            .module
            .call_async(move |plugin, store| {
                let plugin = plugin.instantiate(&mut *store)?;
                plugin.call_on_bind(store, &session, &state, &sent)
            })
            .await
            .map_err(failed)?
            .map_err(refused)?
        else {
            return Ok(());
        };

        if returned.len() < sent_len {
            return Err(failed("the wasm module dropped parameters"));
        }
        for (index, param) in returned.into_iter().enumerate() {
            match index < sent_len {
                true => params.set(index, param.format, param.value),
                false => params.push(param.format, param.value),
            }
        }
        Ok(())
    }

    async fn on_rows(
        &self,
        ctx: &mut ExecuteContext<'_>,
        plan: &StatementPlan,
        rows_ctx: &RowsContext<'_>,
        rows: Vec<DataRow>,
    ) -> Result<Vec<DataRow>, Error> {
        if !self.wanted.contains(wit::Hooks::ROWS) {
            return Ok(rows);
        }
        let session = session(ctx.pool_settings, ctx.identity());
        let state = Self::state(plan).to_vec();
        let column = |field: &crate::messages::FieldDescription| wit::Column {
            name: field.name.clone(),
            type_oid: field.type_oid as u32,
        };
        let values = |row: DataRow| row.values.into_iter().map(|value| value.map(Vec::from));
        let batch = wit::Batch {
            formats: rows_ctx.formats.to_vec(),
            columns: rows_ctx
                .description
                .map(|description| description.fields.iter().map(column).collect()),
            rows: rows.into_iter().map(|row| values(row).collect()).collect(),
        };
        let expected_columns = batch.formats.len();
        let returned = self
            .module
            .call_async(move |plugin, store| {
                let plugin = plugin.instantiate(&mut *store)?;
                plugin.call_on_rows(store, &session, &state, &batch)
            })
            .await
            .map_err(failed)?
            .map_err(refused)?;

        // The client was told the columns: a row can't have others.
        if returned.iter().any(|row| row.len() != expected_columns) {
            return Err(failed("the wasm module changed a row's columns"));
        }
        let row = |row: wit::Row| DataRow {
            values: row
                .into_iter()
                .map(|value| value.map(Bytes::from))
                .collect(),
        };
        Ok(returned.into_iter().map(row).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Plugins;
    use crate::identity::{IdentityToken, VerifiedIdentity};
    use crate::messages::sqlstate_of;
    use crate::plugins::hook_errors::{count_of, Hook};
    use crate::plugins::registry::PluginRegistry;
    use crate::plugins::PLUGIN_FAILED;
    use crate::query_router::QueryRouter;
    use crate::wasm::test_source;

    fn registry() -> Arc<PluginRegistry> {
        let mut registry = PluginRegistry::default();
        registry.register_configured("wasm", Wasm).unwrap();
        Arc::new(registry)
    }

    /// A pool whose `[plugins.wasm]` is `build` of the test module, with
    /// `limits` as its other settings.
    fn settings(build: &'static str, limits: &str) -> PoolSettings {
        let section = format!("[wasm]\n{}{limits}", test_source(build));
        let mut plugins: Plugins = toml::from_str(&section).unwrap();
        registry().load_sections(&mut plugins).unwrap();
        PoolSettings {
            query_parser_enabled: true,
            plugins: Some(plugins),
            ..PoolSettings::default()
        }
    }

    fn pool(settings: &PoolSettings) -> QueryRouter {
        let mut router = QueryRouter::with_plugins(registry());
        router.update_pool_settings(settings);
        router
    }

    fn parse(sql: &str) -> Vec<Statement> {
        sql::parse(sql).unwrap()
    }

    async fn query(router: &QueryRouter, sql: &str) -> PluginOutput {
        let result = router.execute_query_plugins(&parse(sql), None).await;
        result.unwrap().output
    }

    /// The plan the module makes for a Parse of `sql`.
    async fn planned(router: &QueryRouter, sql: &str) -> (PluginOutput, StatementPlan) {
        let result = router.execute_parse_plugins(&parse(sql), &[25], None).await;
        let result = result.unwrap();
        (result.output, result.plan.unwrap())
    }

    fn params(values: &[&str]) -> BindParams {
        let mut params = BindParams::default();
        for value in values {
            params.push(0, Some(value.as_bytes().to_vec()));
        }
        params
    }

    #[tokio::test]
    async fn the_module_allows_refuses_and_rewrites_statements() {
        let router = pool(&settings("plugin", ""));
        assert_eq!(query(&router, "SELECT 1").await, PluginOutput::Allow);
        // It gets the statement as pgcat prints it, however it was written.
        assert_eq!(
            query(&router, "select   9001").await,
            PluginOutput::Overwrite(parse("SELECT 9101"))
        );
        assert_eq!(
            query(&router, "SELECT 9002").await,
            PluginOutput::Deny(with_sqlstate(
                PLUGIN_DENIED,
                "wasm guest refused the statement"
            ))
        );
    }

    #[tokio::test]
    async fn a_module_that_fails_fails_its_statement_and_nothing_else() {
        let router = pool(&settings("plugin", "memory_bytes = 8388608"));
        let failures = [
            ("SELECT 9003", "the wasm module ran out of fuel"),
            ("SELECT 9004", "the wasm module crashed"),
            ("SELECT 9005", "the wasm module crashed"),
            ("SELECT 9006", "the wasm module's rewrite is not SQL"),
        ];
        let counted = || count_of("wasm", Hook::Query, PLUGIN_DENIED);
        let before = counted();
        for (sql, why) in failures {
            assert_eq!(
                query(&router, sql).await,
                PluginOutput::Deny(format!("plugin error: {why}")),
                "{sql}"
            );
            assert_eq!(query(&router, "SELECT 1").await, PluginOutput::Allow);
        }
        assert!(counted() >= before + 4);

        // Without the memory to start, every call fails.
        let starved = pool(&settings("plugin", "memory_bytes = 65536"));
        assert_eq!(
            query(&starved, "SELECT 1").await,
            PluginOutput::Deny("plugin error: the wasm module failed".into())
        );
    }

    #[tokio::test]
    async fn a_statement_is_planned_without_the_identity_and_run_with_it() {
        let router = pool(&settings("plugin", ""));
        let verified = VerifiedIdentity {
            tenant: Some("acme".into()),
            ..VerifiedIdentity::default()
        };
        let identity = Identity::new(IdentityToken::new("token".into()), verified);
        let statements = parse("SELECT 9007");

        let queried = router.execute_query_plugins(&statements, Some(&identity));
        assert_eq!(
            queried.await.unwrap().output,
            PluginOutput::Overwrite(parse("SELECT 'acme'"))
        );
        let parsed = router.execute_parse_plugins(&statements, &[], Some(&identity));
        assert_eq!(
            parsed.await.unwrap().output,
            PluginOutput::Overwrite(parse("SELECT 'none'"))
        );
    }

    #[tokio::test]
    async fn the_module_reads_and_replaces_bind_parameters() {
        let settings = settings("plugin", "");
        let router = pool(&settings);
        let mut ctx = ExecuteContext::new(&settings, None);

        let (output, plan) = planned(&router, "SELECT 9010, $1").await;
        assert_eq!(output, PluginOutput::Allow);
        assert_eq!((plan.client_params, plan.wants_response), (1, false));

        let fine = params(&["fine"]);
        let checked = plan.hooks.before_checkout(&mut ctx, &plan, &fine);
        checked.await.unwrap();
        let forbidden = params(&["forbidden"]);
        let refused = plan.hooks.before_checkout(&mut ctx, &plan, &forbidden);
        let refused = refused.await.unwrap_err().to_string();
        assert_eq!(
            sqlstate_of(&refused),
            (Some(PLUGIN_DENIED), "wasm guest refused the parameter")
        );

        let mut kept = params(&["fine"]);
        plan.hooks
            .on_bind(&mut ctx, &plan, &mut kept)
            .await
            .unwrap();
        assert_eq!(kept, fine);
        let mut swapped = params(&["swap"]);
        plan.hooks
            .on_bind(&mut ctx, &plan, &mut swapped)
            .await
            .unwrap();
        assert_eq!(swapped.value(0), Some(&b"swapped"[..]));

        // A rewrite with a parameter of its own, which the module binds.
        let (output, plan) = planned(&router, "SELECT 9011, $1").await;
        assert_eq!(
            output,
            PluginOutput::Overwrite(parse("SELECT 9011, $1, $2"))
        );
        assert_eq!(plan.appended_param_types, [25]);
        let mut bound = params(&["client's"]);
        plan.hooks
            .on_bind(&mut ctx, &plan, &mut bound)
            .await
            .unwrap();
        assert_eq!(bound.len(), 2);
        assert_eq!(bound.value(1), Some(&b"appended"[..]));
    }

    #[tokio::test]
    async fn the_module_rewrites_rows_but_not_their_columns() {
        let settings = settings("plugin", "");
        let router = pool(&settings);
        let mut ctx = ExecuteContext::new(&settings, None);
        let rows_ctx = RowsContext {
            formats: &[0, 0],
            description: None,
        };
        let rows = || {
            vec![DataRow {
                values: vec![Some(Bytes::from("secret")), None],
            }]
        };

        let (_, masks) = planned(&router, "SELECT 9009").await;
        assert!(masks.wants_response);
        let masked = masks.hooks.on_rows(&mut ctx, &masks, &rows_ctx, rows());
        assert_eq!(
            masked.await.unwrap()[0].values,
            [Some(Bytes::from("***")), None]
        );

        let (_, shortens) = planned(&router, "SELECT 9008").await;
        let short = shortens
            .hooks
            .on_rows(&mut ctx, &shortens, &rows_ctx, rows());
        let short = short.await.unwrap_err().to_string();
        assert_eq!(
            sqlstate_of(&short),
            (None, "the wasm module changed a row's columns")
        );
        assert_eq!(
            sqlstate_of(&shortens.hook_failed(Hook::Rows, &failed(short))).0,
            Some(PLUGIN_FAILED)
        );
    }

    #[tokio::test]
    async fn a_reload_swaps_the_module_for_the_statements_planned_after_it() {
        let first = settings("plugin", "");
        let mut router = pool(&first);
        let generation = router.plan_generation();
        assert_eq!(
            query(&router, "SELECT 9001").await,
            PluginOutput::Overwrite(parse("SELECT 9101"))
        );
        let (_, before) = planned(&router, "SELECT 9010, $1").await;

        // The same section read again is the same plugin configuration.
        router.update_pool_settings(&settings("plugin", ""));
        assert_eq!(router.plan_generation(), generation);

        router.update_pool_settings(&settings("v2", ""));
        assert_ne!(router.plan_generation(), generation);
        assert_eq!(
            query(&router, "SELECT 9001").await,
            PluginOutput::Overwrite(parse("SELECT 9102"))
        );

        // A statement planned before keeps its module, and that module's
        // limits: with the new ones, nothing runs.
        let starved = settings("v2", "fuel = 1");
        router.update_pool_settings(&starved);
        assert_eq!(
            query(&router, "SELECT 1").await,
            PluginOutput::Deny("plugin error: the wasm module ran out of fuel".into())
        );
        let mut ctx = ExecuteContext::new(&starved, None);
        let mut swapped = params(&["swap"]);
        let bound = before.hooks.on_bind(&mut ctx, &before, &mut swapped);
        bound.await.unwrap();
        assert_eq!(swapped.value(0), Some(&b"swapped"[..]));
    }

    #[test]
    fn a_module_that_does_not_load_fails_the_config() {
        let section = "[wasm]\npath = 'no/such.wasm'\nsha256 = ''";
        let mut plugins: Plugins = toml::from_str(section).unwrap();
        assert!(registry().load_sections(&mut plugins).is_err());
    }

    #[test]
    fn plan_state_larger_than_the_cap_is_rejected() {
        let module: Plugin = toml::from_str(&test_source("plugin")).unwrap();
        let make_plan = |len: usize| wit::Plan {
            state: vec![0u8; len],
            hooks: wit::Hooks::BIND,
            appended_param_types: Vec::new(),
        };

        let at_limit = build_plan(&module, make_plan(MAX_PLAN_STATE_BYTES), 0).unwrap();
        assert_eq!(Hooks::state(&at_limit).len(), MAX_PLAN_STATE_BYTES);

        let err = build_plan(&module, make_plan(MAX_PLAN_STATE_BYTES + 1), 0)
            .expect_err("oversized plan state must fail");
        assert_eq!(
            err.to_string(),
            format!("the wasm module's plan state exceeds {MAX_PLAN_STATE_BYTES} bytes")
        );
    }

    #[tokio::test]
    async fn a_slow_module_is_stopped_by_plugin_hook_timeout() {
        use crate::plugins::{run_hook, HOOK_TIMED_OUT};
        use std::time::{Duration, Instant};

        // Give the module enough fuel that an infinite loop would not finish
        // before the hook timeout fires.
        let router = pool(&settings("plugin", "fuel = 1000000000000"));
        let timeout = Duration::from_millis(50);
        let started = Instant::now();
        let before = count_of("wasm", Hook::Query, HOOK_TIMED_OUT);

        let err = run_hook(
            timeout,
            router.execute_query_plugins(&parse("SELECT 9003"), None),
        )
        .await
        .unwrap_err();
        assert!(started.elapsed() < Duration::from_millis(500));
        assert_eq!(
            err,
            Error::PluginError(with_sqlstate(HOOK_TIMED_OUT, "a plugin hook took too long"))
        );
        assert_eq!(
            sqlstate_of(&router.chain_failed(Hook::Query, &err)).0,
            Some(HOOK_TIMED_OUT)
        );
        assert!(count_of("wasm", Hook::Query, HOOK_TIMED_OUT) > before);
        assert_eq!(query(&router, "SELECT 1").await, PluginOutput::Allow);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_wasm_hook_does_not_block_a_current_thread_runtime() {
        use crate::plugins::{run_hook, HOOK_TIMED_OUT};
        use std::time::{Duration, Instant};

        let router = pool(&settings("plugin", "fuel = 1000000000000"));
        let started = Instant::now();

        let ((hook_result, hook_done), sibling_done) = tokio::join!(
            async {
                let result = run_hook(
                    Duration::from_millis(150),
                    router.execute_query_plugins(&parse("SELECT 9003"), None),
                )
                .await;
                (result, Instant::now())
            },
            async {
                tokio::time::sleep(Duration::from_millis(20)).await;
                Instant::now()
            }
        );

        assert_eq!(
            hook_result.unwrap_err(),
            Error::PluginError(with_sqlstate(HOOK_TIMED_OUT, "a plugin hook took too long"))
        );
        // The sibling task on the single-threaded runtime must complete while
        // the wasm call is still running on the blocking pool.
        assert!(
            sibling_done < hook_done,
            "sibling task finished at {:?}, after hook at {:?}",
            sibling_done.duration_since(started),
            hook_done.duration_since(started),
        );
    }
}
