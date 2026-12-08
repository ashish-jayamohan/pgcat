//! Test-only plugin used to exercise the plugin hooks end to end.
//!
//! Only compiled for `cargo test` or with the `test-plugins` feature.

use std::sync::{Arc, Once};
use std::time::{Duration, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::{BufMut, BytesMut};
use log::{error, warn};

/// Environment variable that must be set to `"1"` before `[plugins.testing]` is
/// allowed to load. This prevents a binary built with `--features test-plugins`
/// or `--all-features` from activating the test-only plugin in production.
pub const ENABLE_ENV: &str = "PGCAT_TEST_PLUGINS";

/// Whether the process environment explicitly allows the test-only plugin.
pub fn allowed_by_env() -> bool {
    allowed_by_env_value(std::env::var(ENABLE_ENV).ok().as_deref())
}

/// Whether a given `PGCAT_TEST_PLUGINS` value explicitly allows the test-only plugin.
pub fn allowed_by_env_value(value: Option<&str>) -> bool {
    value == Some("1")
}

/// Refuse an enabled `[plugins.testing]` unless `PGCAT_TEST_PLUGINS=1` is set,
/// and log a prominent warning once per process when active.
pub fn validate_config(enabled: bool) -> Result<(), Error> {
    let env_value = std::env::var(ENABLE_ENV).ok();
    validate_config_with_env(enabled, env_value.as_deref())
}

pub(crate) fn validate_config_with_env(
    enabled: bool,
    env_value: Option<&str>,
) -> Result<(), Error> {
    if !enabled {
        return Ok(());
    }

    if !allowed_by_env_value(env_value) {
        error!(
            "plugins.testing is compiled in for tests only and refuses to load unless {}=1 is set in the environment",
            ENABLE_ENV
        );
        return Err(Error::BadConfig);
    }

    // Autoreload re-validates the config periodically, so warn once per process.
    static WARNED: Once = Once::new();
    WARNED.call_once(|| {
        warn!(
            "plugins.testing is enabled via {}=1; this plugin is for tests only and must never be used in production",
            ENABLE_ENV
        );
    });

    Ok(())
}

use crate::{
    config::{Testing as TestingConfig, TestingCopyParam},
    errors::Error,
    identity::{IdentityToken, VerifiedIdentity},
    messages::{command_complete, data_row_nullable, ready_for_query, row_description, DataType},
    plugins::{
        BindParams, DataRow, ExecuteContext, Plugin, PluginContext, PluginOutput, PluginResult,
        RowDescription, RowsContext, StatementHooks, StatementPlan,
    },
    query_router::QueryRouter,
    sql::{self, ast, Statement, Visitor},
};

/// A statement as the configured `delays` and `rewrites` name it: printed by
/// the parser, in lower case.
fn printed(statement: &Statement) -> String {
    sql::to_sql(std::slice::from_ref(statement))
        .unwrap_or_default()
        .to_ascii_lowercase()
}

/// Verify a test identity token, see `config::Testing::verify_identity`.
pub fn verify_identity(token: &IdentityToken) -> Result<VerifiedIdentity, String> {
    let mut rest = token.as_str();
    let mut verified = VerifiedIdentity::default();

    if rest.starts_with("invalid") {
        return Err("invalid identity token".into());
    }

    if let Some(expires) = rest.strip_prefix("expires:") {
        let (seconds, tail) = expires.split_once(':').ok_or("invalid identity token")?;
        let seconds: u64 = seconds.parse().map_err(|_| "invalid identity token")?;
        verified.expires_at = Some(UNIX_EPOCH + Duration::from_secs(seconds));
        rest = tail;
    }

    if let Some(tenant) = rest.strip_prefix("tenant:") {
        // `#...` makes tokens for the same tenant unique.
        let tenant = tenant.split('#').next().unwrap_or_default();
        verified.tenant = Some(tenant.to_string());
    }

    Ok(verified)
}

/// Postgres `text` type OID.
const TEXT_OID: i32 = 25;

pub struct Testing<'a> {
    pub enabled: bool,
    pub config: &'a TestingConfig,
}

#[async_trait]
impl<'a> Plugin for Testing<'a> {
    async fn run(
        &mut self,
        _query_router: &QueryRouter,
        ast: &Vec<Statement>,
    ) -> Result<PluginOutput, Error> {
        if !self.enabled || ast.is_empty() {
            return Ok(PluginOutput::Allow);
        }

        let mut rewritten = false;
        let mut output = Vec::with_capacity(ast.len());

        for statement in ast {
            let printed = printed(statement);
            if let Some(delay) = self.config.delays.get(&printed) {
                tokio::time::sleep(std::time::Duration::from_millis(*delay)).await;
            }

            match self.config.rewrites.get(&printed) {
                Some(replacement) => {
                    let replacement = sql::parse(replacement)
                        .map_err(|err| Error::QueryRouterParserError(err.to_string()))?;
                    output.extend(replacement);
                    rewritten = true;
                }
                None => output.push(statement.clone()),
            }
        }

        if rewritten {
            Ok(PluginOutput::Overwrite(output))
        } else {
            Ok(PluginOutput::Allow)
        }
    }

    async fn on_parse(
        &mut self,
        ctx: &PluginContext<'_>,
        ast: &Vec<Statement>,
    ) -> Result<PluginResult, Error> {
        if self.enabled {
            if let Some(output) = self.whoami(ctx, ast) {
                return Ok(output.into());
            }

            if let Some(result) = self.plan_drop_last_column(ctx, ast) {
                return Ok(result);
            }

            if let Some(ref copy) = self.config.copy_param {
                if let Some(result) = plan_copy_param(ctx, ast, copy) {
                    return Ok(result);
                }
            }
        }

        Ok(self.run(ctx.query_router, ast).await?.into())
    }

    async fn on_query(
        &mut self,
        ctx: &PluginContext<'_>,
        ast: &Vec<Statement>,
    ) -> Result<PluginResult, Error> {
        if self.enabled {
            if let Some(output) = self.whoami(ctx, ast) {
                return Ok(output.into());
            }

            if let Some(result) = self.plan_drop_last_column(ctx, ast) {
                return Ok(result);
            }
        }

        Ok(self.run(ctx.query_router, ast).await?.into())
    }
}

impl<'a> Testing<'a> {
    /// `SELECT 'whoami'` returns the caller identity, without asking the server.
    fn whoami(&self, ctx: &PluginContext<'_>, ast: &[Statement]) -> Option<PluginOutput> {
        if !self.config.whoami || ast.len() != 1 || printed(&ast[0]) != "select 'whoami'" {
            return None;
        }

        let mut response = BytesMut::new();
        response.put(row_description(&vec![("identity", DataType::Text)]));
        response.put(data_row_nullable(&vec![ctx
            .identity()
            .map(|identity| identity.token().as_str().to_string())]));
        response.put(command_complete("SELECT 1"));
        response.put(ready_for_query(false));

        Some(PluginOutput::Intercept(response))
    }

    /// Selects from the configured table lose their last column.
    fn plan_drop_last_column(
        &self,
        ctx: &PluginContext<'_>,
        ast: &[Statement],
    ) -> Option<PluginResult> {
        let table = self.config.drop_last_column.as_ref()?;

        if !matches!(ast, [Statement::SelectStmt(_)]) {
            return None;
        }

        /// Whether a statement names a table.
        struct Names<'a>(&'a str, bool);

        impl Visitor for Names<'_> {
            fn text(&mut self, node: &'static str, field: &'static str, value: &str) {
                self.1 |= (node, field) == ("RangeVar", "relname") && value == self.0;
            }
        }

        let mut names = Names(table, false);
        sql::walk(&ast[0], &mut names);
        if !names.1 {
            return None;
        }

        Some(PluginResult {
            output: PluginOutput::Allow,
            plan: Some(
                StatementPlan::new(Arc::new(DropLastColumn), Box::new(()))
                    .with_client_params(ctx.client_param_count(ast))
                    .with_response_hooks()
                    .read_only(),
            ),
        })
    }
}

/// `INSERT INTO t (.., from, ..) VALUES (.., $k, ..), ...` becomes
/// `INSERT INTO t (.., from, .., to) VALUES (.., $k, .., $n+1), ...`.
fn plan_copy_param(
    ctx: &PluginContext<'_>,
    ast: &[Statement],
    copy: &TestingCopyParam,
) -> Option<PluginResult> {
    let mut insert = match ast {
        [Statement::InsertStmt(insert)] => insert.clone(),
        _ => return None,
    };

    if insert.relation.as_ref()?.relname != copy.table {
        return None;
    }

    let from = insert.cols.iter().position(
        |column| matches!(&column.node, Some(Statement::ResTarget(column)) if column.name == copy.from),
    )?;

    let client_params = ctx.client_param_count(ast);
    let mut sources = Vec::new();

    let Statement::SelectStmt(values) = insert.select_stmt.as_mut()?.node.as_mut()? else {
        return None;
    };
    if values.values_lists.is_empty() {
        return None;
    }

    let placeholder = |number: usize| ast::Node {
        node: Some(Statement::ParamRef(ast::ParamRef {
            number: number as i32,
            location: -1,
        })),
    };

    for row in values.values_lists.iter_mut() {
        let Some(Statement::List(row)) = row.node.as_mut() else {
            return None;
        };
        let source = match row.items.get(from)?.node.as_ref()? {
            Statement::ParamRef(placeholder) => usize::try_from(placeholder.number)
                .unwrap_or(usize::MAX)
                .checked_sub(1)?,
            _ => return None,
        };

        sources.push(source);
        row.items.push(placeholder(client_params + sources.len()));
    }

    insert.cols.push(ast::Node {
        node: Some(Statement::ResTarget(Box::new(ast::ResTarget {
            name: copy.to.clone(),
            ..Default::default()
        }))),
    });

    let appended = vec![TEXT_OID; sources.len()];

    Some(PluginResult {
        output: PluginOutput::Overwrite(vec![Statement::InsertStmt(insert)]),
        plan: Some(
            StatementPlan::new(Arc::new(CopyParam), Box::new(sources))
                .with_client_params(client_params)
                .with_appended_params(appended),
        ),
    })
}

/// Fills the appended parameters with the values of their source parameters.
struct CopyParam;

#[async_trait]
impl StatementHooks for CopyParam {
    async fn before_checkout(
        &self,
        _ctx: &mut ExecuteContext<'_>,
        plan: &StatementPlan,
        params: &BindParams,
    ) -> Result<(), Error> {
        let sources = plan
            .state::<Vec<usize>>()
            .ok_or_else(|| Error::PluginError("bad testing plan".into()))?;
        match sources
            .iter()
            .any(|source| params.value(*source) == Some(b"no-server".as_slice()))
        {
            true => Err(Error::PluginError(
                "testing plugin refused the value before checkout".into(),
            )),
            false => Ok(()),
        }
    }

    async fn on_bind(
        &self,
        ctx: &mut ExecuteContext<'_>,
        plan: &StatementPlan,
        params: &mut BindParams,
    ) -> Result<(), Error> {
        let sources = plan
            .state::<Vec<usize>>()
            .ok_or_else(|| Error::PluginError("bad testing plan".into()))?;

        for source in sources {
            let value = params.value(*source).map(|value| value.to_vec());

            if value.as_deref() == Some(b"fail") {
                return Err(Error::PluginError(
                    "testing plugin refused the value".into(),
                ));
            }

            // Outlives the hook timeout, mid-query.
            if value.as_deref() == Some(b"slow-query") {
                ctx.query("SELECT pg_sleep(1)", &[]).await?;
            }

            params.push(params.format(*source), value);
        }

        Ok(())
    }
}

/// Hides the last column of the results.
struct DropLastColumn;

#[async_trait]
impl StatementHooks for DropLastColumn {
    fn on_row_description(
        &self,
        _plan: &StatementPlan,
        description: &mut RowDescription,
    ) -> Result<(), Error> {
        description.fields.pop();
        Ok(())
    }

    async fn on_rows(
        &self,
        _ctx: &mut ExecuteContext<'_>,
        _plan: &StatementPlan,
        _rows_ctx: &RowsContext<'_>,
        mut rows: Vec<DataRow>,
    ) -> Result<Vec<DataRow>, Error> {
        for row in rows.iter_mut() {
            if row.values.first().and_then(|value| value.as_deref()) == Some(b"slow-row") {
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            }
            if row.values.first().and_then(|value| value.as_deref()) == Some(b"fail") {
                return Err(Error::PluginError("testing plugin refused the row".into()));
            }
            row.values.pop();
        }

        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn testing_plugin_refuses_to_load_without_env_opt_in() {
        assert_eq!(validate_config_with_env(true, None), Err(Error::BadConfig));
        assert_eq!(
            validate_config_with_env(true, Some("0")),
            Err(Error::BadConfig)
        );
        assert_eq!(validate_config_with_env(true, Some("1")), Ok(()));
        assert_eq!(validate_config_with_env(false, None), Ok(()));
        assert_eq!(validate_config_with_env(false, Some("0")), Ok(()));
        assert_eq!(validate_config_with_env(false, Some("1")), Ok(()));
    }
}
