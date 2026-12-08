//! Plugin execution, identity verification, rewrite validation, and unparsed
//! query gating for [`QueryRouter`].

use bytes::BytesMut;
use log::{debug, error};
use once_cell::sync::Lazy;
use regex::Regex;
use std::io::Cursor;

use super::QueryRouter;
use crate::errors::Error;
use crate::identity::{Identity, IdentityToken, VerifiedIdentity};
use crate::messages::{BytesMutReader, CheckedReader};
use crate::plugins::hook_errors::{self, Hook, NO_PLUGIN};
use crate::plugins::registry::{self, Section};
use crate::plugins::{
    Intercept, Plugin, PluginContext, PluginOutput, PluginResult, QueryLogger, TableAccess,
};
use crate::sql::{self, ast, Statement};

/// Matches unparseable statements (specifically `RESET <param>`) that cannot reference any table.
static TABLE_FREE_UNPARSED_REGEX: Lazy<Regex> =
    Lazy::new(|| Regex::new(r"(?is)^\s*RESET\s+[a-z_][a-z0-9_.]*\s*;?\s*$").unwrap());

/// Returns the first SQL word in `query`, skipping leading whitespace,
/// empty statements (`;`), line comments (`--`), and nested block comments (`/* ... */`).
fn first_word(query: &str) -> &str {
    let mut rest = query;
    loop {
        // Postgres ignores empty statements, so the first keyword may follow `;`.
        rest = rest.trim_start_matches(|c: char| c.is_whitespace() || c == ';');
        if let Some(comment) = rest.strip_prefix("--") {
            rest = comment.find(['\n', '\r']).map_or("", |end| &comment[end..]);
        } else if rest.starts_with("/*") {
            // Postgres block comments nest, so track depth until the matching `*/`.
            let bytes = rest.as_bytes();
            let (mut depth, mut i) = (1, 2);
            while depth > 0 {
                match bytes.get(i..i + 2) {
                    Some(b"/*") => (depth, i) = (depth + 1, i + 2),
                    Some(b"*/") => (depth, i) = (depth - 1, i + 2),
                    Some(_) => i += 1,
                    None => return "",
                }
            }
            rest = &rest[i..];
        } else {
            // Postgres identifiers and keywords can contain ASCII letters, digits,
            // `_`, `$`, and non-ASCII characters.
            let end = rest
                .find(|c: char| {
                    c.is_ascii() && !(c.is_ascii_alphanumeric() || c == '_' || c == '$')
                })
                .unwrap_or(rest.len());
            return &rest[..end];
        }
    }
}

/// Returns `true` if `query` contains (or, when lexing fails, might contain) a
/// statement whose body is an opaque string that the SQL parser does not inspect:
/// `DO`, `CREATE [OR REPLACE] FUNCTION`, or `CREATE [OR REPLACE] PROCEDURE`.
fn runs_string_body(query: &str) -> bool {
    use ast::Token;

    // SQL keywords cannot be escaped, so skip lexing when none of the three
    // trigger words appear anywhere in the query text.
    let has = |word: &[u8]| {
        query
            .as_bytes()
            .windows(word.len())
            .any(|window| window.eq_ignore_ascii_case(word))
    };
    if !has(b"do") && !has(b"function") && !has(b"procedure") {
        return false;
    }
    let Ok(tokens) = sql::tokens(query) else {
        return true;
    };
    // Quoted identifiers lex as identifier tokens rather than keyword tokens.
    let words: Vec<Token> = tokens
        .iter()
        .map(|word| word.token())
        .filter(|word| !matches!(word, Token::SqlComment | Token::CComment))
        .collect();
    words
        .split(|word| *word == Token::Ascii59)
        .any(|statement| {
            matches!(
                statement,
                [Token::Do, ..]
                    | [Token::Create, Token::Function | Token::Procedure, ..]
                    | [
                        Token::Create,
                        Token::Or,
                        Token::Replace,
                        Token::Function | Token::Procedure,
                        ..
                    ]
            )
        })
}

/// Refusal message returned if a pool somehow has more than one identity
/// verifier enabled (disallowed by config validation).
const MANY_VERIFIERS: &str = "more than one plugin verifies identities on the pool";

/// Generic refusal message sent to the client when a verifier's error text
/// might echo part of the identity token.
const REDACTED_REFUSAL: &str = "the plugin refused the identity";

/// Returns `true` if `message` contains a run of 20 or more token characters
/// (`A-Z`, `a-z`, `0-9`, `-`, `_`), indicating it may echo a full, unprefixed,
/// or truncated identity token. A single linear scan catches sliced tokens
/// without depending on token syntax, at the cost of also redacting long identifiers.
pub(super) fn might_quote_token(message: &str) -> bool {
    let mut run = 0;
    message.bytes().any(|byte| {
        let in_token = byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_';
        run = if in_token { run + 1 } else { 0 };
        run >= 20
    })
}

/// Context in which an identity token is being verified, determining which
/// SQLSTATE is reported on refusal.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Verifying {
    /// Initial `SET PGCAT_IDENTITY`; a refusal returns SQLSTATE `28000`.
    Set,
    /// Re-verification of an existing client identity after a config reload changed
    /// the pool's verifier; a refusal ends the session with SQLSTATE `0A000` (`Identity::recheck`).
    Again,
}

/// Records metrics for a plugin's identity verification error under the SQLSTATE
/// the client will observe (`PH001`/`PH002` for hook errors, `28000` for `Set`,
/// or `0A000` for `Again`), then returns `verified` unchanged.
fn counted(
    plugin: &'static str,
    verifying: Verifying,
    verified: Result<VerifiedIdentity, String>,
) -> Result<VerifiedIdentity, String> {
    if let Err(error) = &verified {
        let code = match (crate::messages::sqlstate_of(error).0, verifying) {
            (Some(code @ (crate::plugins::HOOK_TIMED_OUT | crate::plugins::HOOK_BUSY)), _) => code,
            (_, Verifying::Again) => crate::plugins::UNSUPPORTED,
            (code, Verifying::Set) => code.unwrap_or(crate::plugins::IDENTITY_REFUSED),
        };
        hook_errors::count_code(plugin, Hook::VerifyIdentity, Some(code));
    }
    verified
}

impl QueryRouter {
    /// Verifies a client's identity token using the pool's configured verifier.
    /// If no verifier is enabled on the pool, returns an empty `VerifiedIdentity`
    /// with no tenant. If multiple verifiers are configured or a plugin section
    /// failed to load, the token is refused (unless the test-only `testing`
    /// verifier is enabled, which takes precedence).
    ///
    /// Configured verifiers run under the pool's `plugin_hook_timeout` and
    /// `general.plugin_hook_concurrency` limits. Returned errors represent
    /// refusals (`28000`) unless tagged with hook SQLSTATE `PH001` (timeout) or
    /// `PH002` (concurrency limit reached).
    pub async fn verify_identity(&self, token: &IdentityToken) -> Result<VerifiedIdentity, String> {
        self.verify_identity_in(&crate::plugins::HOOK_SLOTS, token, Verifying::Set)
            .await
    }

    /// Re-verifies an existing client identity after a config reload changed the
    /// pool's verifier. Refusals are counted under SQLSTATE `0A000` (which ends
    /// the session) rather than `28000`.
    pub async fn verify_identity_again(
        &self,
        token: &IdentityToken,
    ) -> Result<VerifiedIdentity, String> {
        self.verify_identity_in(&crate::plugins::HOOK_SLOTS, token, Verifying::Again)
            .await
    }

    /// Runs identity verification while holding a permit from `slots` for the
    /// duration of a configured verifier call.
    pub(crate) async fn verify_identity_in(
        &self,
        slots: &tokio::sync::Semaphore,
        token: &IdentityToken,
        verifying: Verifying,
    ) -> Result<VerifiedIdentity, String> {
        #[cfg(any(test, feature = "test-plugins"))]
        if let Some(testing) = self
            .pool_settings
            .plugins
            .as_ref()
            .and_then(|plugins| plugins.testing.as_ref())
        {
            if testing.enabled && testing.verify_identity {
                return counted(
                    "testing",
                    verifying,
                    crate::plugins::testing::verify_identity(token),
                );
            }
        }

        let mut verifier = None;
        for (name, section) in self.named_configured_sections() {
            match section {
                Section::On(plugin, config) if plugin.verifies_identity(config) => {
                    if verifier.replace((name, plugin, config)).is_some() {
                        return Err(MANY_VERIFIERS.into());
                    }
                }
                Section::On(..) | Section::Off => {}
                Section::NotLoaded => return Err(registry::NOT_LOADED.into()),
            }
        }

        match verifier {
            Some((name, plugin, config)) => {
                let verify = async { Ok(plugin.verify_identity(config, token).await) };
                let timeout = self.pool_settings.plugin_hook_timeout;
                let verified = match crate::plugins::run_hook_with(slots, timeout, verify).await {
                    // Sanitize plugin refusals so the client always receives SQLSTATE
                    // 28000 (never a plugin-chosen SQLSTATE) and never sees the token echoed.
                    Ok(verified) => verified.map_err(|message| {
                        let (_, message) = crate::messages::sqlstate_of(&message);
                        // Strip embedded NUL bytes so downstream `sqlstate_of` parsing
                        // cannot extract a nested SQLSTATE prefix from the message.
                        let refusal = message.replace('\0', " ");
                        // Also check for the raw token before and after NUL replacement
                        // in case the token contains characters outside the heuristic set
                        // or had NUL bytes inserted to evade detection.
                        if might_quote_token(&refusal)
                            || message.contains(token.as_str())
                            || refusal.contains(token.as_str())
                        {
                            REDACTED_REFUSAL.to_string()
                        } else {
                            refusal
                        }
                    }),
                    // Preserve hook timeout (`PH001`) and concurrency (`PH002`) SQLSTATEs.
                    Err(error) => Err(error.to_string()),
                };
                counted(name, verifying, verified)
            }
            None => Ok(VerifiedIdentity::default()),
        }
    }

    /// Returns a non-zero fingerprint identifying the pool's active identity
    /// verifier configuration, or `0` when no verifier is active. A change in
    /// this key triggers re-verification of existing client identities before
    /// their next statement (see `Identity::recheck`).
    pub fn verifier_key(&self) -> u64 {
        use std::hash::{Hash, Hasher};

        let plugins = match self.pool_settings.plugins.as_ref() {
            Some(plugins) => plugins,
            None => return 0,
        };
        #[cfg(any(test, feature = "test-plugins"))]
        let testing = plugins
            .testing
            .as_ref()
            .is_some_and(|testing| testing.enabled && testing.verify_identity);
        #[cfg(not(any(test, feature = "test-plugins")))]
        let testing = false;
        // Include unloaded sections because they cause `verify_identity` to refuse all tokens.
        let sections: Vec<_> = plugins
            .configured
            .iter()
            .filter(|(name, section)| {
                match Section::resolve(self.registered_plugins.configured_plugin(name), section) {
                    Section::On(plugin, config) => plugin.verifies_identity(config),
                    Section::Off => false,
                    Section::NotLoaded => true,
                }
            })
            .collect();
        if !testing && sections.is_empty() {
            return 0;
        }

        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        testing.hash(&mut hasher);
        sections.hash(&mut hasher);
        hasher.finish() | 1
    }

    /// Runs the plugin chain on a simple `Query` and returns only its [`PluginOutput`].
    pub async fn execute_plugins(&self, ast: &Vec<Statement>) -> Result<PluginOutput, Error> {
        Ok(self.execute_query_plugins(ast, None).await?.output)
    }

    /// Runs the plugin chain on a simple `Query`, returning both the output and
    /// any statement execution plan.
    pub async fn execute_query_plugins(
        &self,
        ast: &Vec<Statement>,
        identity: Option<&Identity>,
    ) -> Result<PluginResult, Error> {
        self.execute_plugin_chain(ast, None, identity).await
    }

    /// Runs the plugin chain on a `Parse` message with the client's declared
    /// parameter type OIDs (`param_types`).
    pub async fn execute_parse_plugins(
        &self,
        ast: &Vec<Statement>,
        param_types: &[i32],
        identity: Option<&Identity>,
    ) -> Result<PluginResult, Error> {
        self.execute_plugin_chain(ast, Some(param_types), identity)
            .await
    }

    /// Add your plugins here and execute them.
    ///
    /// Execution order: process-registered plugins, `query_logger`, `intercept`,
    /// `table_access`, built-in plugins (such as `testing`), and finally the
    /// pool's configured plugins in registration order. Every plugin receives the
    /// original AST. If any plugin returns `Overwrite`, [`Self::check_rewrite`]
    /// validates the rewritten SQL against `table_access` and every other
    /// configured plugin that inspects rewrites.
    ///
    /// The first `Deny` or `Intercept` stops the chain immediately. At most one
    /// plugin may produce an `Overwrite` or a statement plan; a second one denies
    /// the query because independent transformations cannot be combined safely.
    ///
    /// `parse` contains the declared parameter type OIDs for `Parse` messages, or
    /// `None` for simple `Query` messages.
    async fn execute_plugin_chain(
        &self,
        ast: &Vec<Statement>,
        parse: Option<&[i32]>,
        identity: Option<&Identity>,
    ) -> Result<PluginResult, Error> {
        let no_builtins = crate::config::Plugins::default();
        let plugins = match self.pool_settings.plugins {
            Some(ref plugins) => plugins,
            None if !self.registered_plugins.has_process_plugins() => {
                return Ok(PluginOutput::Allow.into())
            }
            None => &no_builtins,
        };

        // Process-registered plugins inspect every parsed statement before legacy
        // `intercept` can short-circuit it, sharing the single-plan/single-rewrite rule.
        let mut merged = PluginResult::from(PluginOutput::Allow);
        let ctx = PluginContext {
            query_router: self,
            declared_param_types: parse.unwrap_or(&[]),
            identity,
        };
        let hook = match parse {
            Some(_) => Hook::Parse,
            None => Hook::Query,
        };
        self.note(NO_PLUGIN);
        for (name, plugin) in self.registered_plugins.plugins() {
            self.note(name);
            // Propagate errors so the caller reports and counts them via `chain_failed`.
            let result = match parse {
                Some(_) => plugin.on_parse(&ctx, ast).await?,
                None => plugin.on_query(&ctx, ast).await?,
            };
            if let Some(output) = Self::merge_from(name, hook, Ok(result), &mut merged) {
                return Ok(output.into());
            }
        }

        if let Some(ref query_logger) = plugins.query_logger {
            self.note("query_logger");
            let mut query_logger = QueryLogger {
                enabled: query_logger.enabled && !self.redact_queries(),
                user: &self.pool_settings.user.username,
                db: &self.pool_settings.db,
            };

            let _ = query_logger.run(self, ast).await;
        }

        if let Some(ref intercept) = plugins.intercept {
            self.note("intercept");
            let mut intercept = Intercept {
                enabled: intercept.enabled,
                config: intercept,
            };

            let result = intercept.run(self, ast).await;

            if let Ok(PluginOutput::Intercept(output)) = result {
                return Ok(PluginOutput::Intercept(output).into());
            }
        }

        if let Some(ref table_access) = plugins.table_access {
            self.note("table_access");
            let mut table_access = TableAccess {
                enabled: table_access.enabled,
                tables: &table_access.tables,
            };

            let result = table_access.run(self, ast).await;

            if let Ok(PluginOutput::Deny(error)) = result {
                return Ok(PluginOutput::Deny(error).into());
            }
        }

        // Built-in plugins that fail closed: unlike the legacy plugins above, an
        // error here denies the query.
        #[cfg(any(test, feature = "test-plugins"))]
        if let Some(ref testing) = plugins.testing {
            self.note("testing");
            let mut testing = crate::plugins::testing::Testing {
                enabled: testing.enabled,
                config: testing,
            };

            let result = match parse {
                Some(_) => testing.on_parse(&ctx, ast).await,
                None => testing.on_query(&ctx, ast).await,
            };

            if let Some(output) = Self::merge_from("testing", hook, result, &mut merged) {
                return Ok(output.into());
            }
        }

        // Run configured plugins enabled on this pool in registration order.
        // `rewriter` tracks `(plugin_name, rewrite_checked_as_built)` for whichever
        // configured plugin produced the chain's `Overwrite`.
        let mut rewriter = None;
        for (name, section) in self.named_configured_sections() {
            let result = match section {
                Section::Off => continue,
                Section::NotLoaded => Ok(PluginOutput::Deny(registry::not_loaded()).into()),
                Section::On(plugin, config) => {
                    self.note(name);
                    let result = plugin.run(config, &ctx, ast, parse.is_some()).await;
                    if let Ok(PluginResult {
                        output: PluginOutput::Overwrite(_),
                        ..
                    }) = &result
                    {
                        rewriter = Some((name, plugin.rewrite_checked_as_built(config)));
                    }
                    result
                }
            };

            if let Some(output) = Self::merge_from(name, hook, result, &mut merged) {
                return Ok(output.into());
            }
        }

        if merged.plan.as_ref().is_some_and(|plan| {
            plan.client_params
                .saturating_add(plan.appended_param_types.len())
                > crate::plugins::MAX_PARAMS
        }) {
            return Ok(merged);
        }

        if let PluginOutput::Overwrite(ref statements) = merged.output {
            let table_access = plugins.table_access.as_ref();
            if let Some(output) = self.check_rewrite(table_access, statements, rewriter).await {
                return Ok(output.into());
            }
        }

        Ok(merged)
    }

    /// Validates the final rewritten AST after all plugins have run. Unless
    /// `rewriter` opted into checking its AST as built, the rewrite is deparsed
    /// to SQL and reparsed once (only when at least one checker is active) so
    /// checks inspect the exact statements Postgres will see. Returns `Some(Deny)`
    /// if any checker refuses the rewrite.
    async fn check_rewrite(
        &self,
        table_access: Option<&crate::config::TableAccess>,
        rewrite: &Vec<Statement>,
        rewriter: Option<(&'static str, bool)>,
    ) -> Option<PluginOutput> {
        // Each configured plugin only saw the original client AST, so give every
        // other rewrite-checking plugin a chance to inspect and refuse this rewrite.
        let rewriter_name = rewriter.map(|(name, _)| name);
        let checkers = || {
            self.named_configured_sections()
                .filter_map(move |(name, section)| match section {
                    Section::On(plugin, config)
                        if Some(name) != rewriter_name && plugin.checks_rewrites(config) =>
                    {
                        Some((plugin, config))
                    }
                    _ => None,
                })
        };
        // `table_access` runs twice on rewrites: once on the original AST during
        // the chain (so a blocked table cannot be rewritten away) and once here
        // (so a rewrite cannot introduce a blocked table).
        let table_access = table_access.filter(|table_access| table_access.enabled);
        if table_access.is_none() && checkers().next().is_none() {
            return None;
        }

        // Rewrites checked as built are validated directly; all others are deparsed
        // and reparsed so a crafted AST cannot hide table names in its SQL output.
        // Unparseable rewrites fail closed.
        let parsed;
        let sent: &Vec<Statement> = if matches!(rewriter, Some((_, true))) {
            rewrite
        } else {
            let reparsed = match crate::plugins::statements_to_sql(rewrite) {
                Ok(sql) => self.parse_rewrite(&sql),
                Err(_) => Err(Error::QueryRouterParserError("rewrite is not SQL".into())),
            };
            parsed = match reparsed {
                Ok(parsed) => parsed,
                Err(err) => {
                    // `parse_rewrite` returns fixed text without echoing SQL literals.
                    debug!("refused a plugin's rewrite: {}", err);
                    return Some(PluginOutput::Deny(crate::messages::with_sqlstate(
                        crate::plugins::PLUGIN_FAILED,
                        "a plugin's rewrite can't be parsed",
                    )));
                }
            };
            &parsed
        };

        for (plugin, config) in checkers() {
            if let Err(error) = plugin.check_rewrite(config, sent) {
                return Some(PluginOutput::Deny(error));
            }
        }

        if let Some(table_access) = table_access {
            self.note("table_access");
            let mut table_access = TableAccess {
                enabled: true,
                tables: &table_access.tables,
            };

            // Fail closed: any outcome other than `Allow` refuses the rewrite.
            if !matches!(table_access.run(self, sent).await, Ok(PluginOutput::Allow)) {
                // Omit the blocked table name because the client did not write the
                // rewritten SQL and the table name may be plugin-derived (e.g. per tenant).
                return Some(PluginOutput::Deny(crate::messages::with_sqlstate(
                    crate::plugins::PLUGIN_DENIED,
                    "permission denied for rewritten statement",
                )));
            }
        }

        None
    }

    /// Records the plugin about to be invoked by the plugin chain.
    fn note(&self, plugin: &'static str) {
        *self.running.lock() = plugin;
    }

    /// Returns the name of the plugin most recently invoked by the plugin chain.
    pub(crate) fn running_plugin(&self) -> &'static str {
        *self.running.lock()
    }

    /// Formats the client-facing error message for a plugin chain failure on
    /// `hook` (a registered plugin error, hook timeout `PH001`, or concurrency
    /// error `PH002`) and attributes the error metric to [`Self::running_plugin`].
    pub(crate) fn chain_failed(&self, hook: Hook, err: &Error) -> String {
        let message = crate::messages::or_sqlstate(crate::plugins::PLUGIN_FAILED, &err.to_string());
        hook_errors::count(self.running_plugin(), hook, &message);
        message
    }

    /// Stamps `plugin` onto any returned execution plan, records a `42501` error
    /// metric if `result` is `Err`, and folds it into `merged` via
    /// [`Self::merge_plugin_result`].
    fn merge_from(
        plugin: &'static str,
        hook: Hook,
        mut result: Result<PluginResult, Error>,
        merged: &mut PluginResult,
    ) -> Option<PluginOutput> {
        match &mut result {
            Ok(PluginResult {
                plan: Some(plan), ..
            }) => plan.plugin = plugin,
            Ok(_) => {}
            Err(_) => hook_errors::count_code(plugin, hook, Some(crate::plugins::PLUGIN_DENIED)),
        }
        Self::merge_plugin_result(result, merged)
    }

    /// Fold one plugin's result into the chain. Returns `Some` if the chain
    /// should stop with that output.
    #[allow(dead_code)]
    pub(super) fn merge_plugin_result(
        result: Result<PluginResult, Error>,
        merged: &mut PluginResult,
    ) -> Option<PluginOutput> {
        let result = match result {
            Ok(result) => result,
            Err(err) => return Some(PluginOutput::Deny(format!("plugin error: {}", err))),
        };

        // Every plugin sees the original AST. A plan from one plugin cannot
        // safely describe SQL rewritten by a different plugin.
        if (result.plan.is_some() && matches!(merged.output, PluginOutput::Overwrite(_)))
            || (matches!(result.output, PluginOutput::Overwrite(_)) && merged.plan.is_some())
        {
            return Some(PluginOutput::Deny(crate::messages::with_sqlstate(
                crate::plugins::PLUGIN_DENIED,
                "statement transformed by more than one plugin",
            )));
        }

        if result.plan.is_some() {
            if merged.plan.is_some() {
                error!("More than one plugin planned the same statement");
                return Some(PluginOutput::Deny(
                    "statement planned by more than one plugin".into(),
                ));
            }
            merged.plan = result.plan;
        }

        match result.output {
            PluginOutput::Allow => None,
            PluginOutput::Overwrite(statements) => {
                if let PluginOutput::Overwrite(_) = merged.output {
                    error!("More than one plugin rewrote the same query");
                    return Some(PluginOutput::Deny(
                        "query rewritten by more than one plugin".into(),
                    ));
                }
                merged.output = PluginOutput::Overwrite(statements);
                None
            }
            output => Some(output),
        }
    }

    /// Returns `true` when SQL text, literals, and parse errors must be kept out
    /// of logs—either because an enabled configured plugin marks queries as
    /// sensitive or because a configured plugin section failed to load.
    pub fn redact_queries(&self) -> bool {
        self.configured_sections().any(|section| match section {
            Section::On(plugin, config) => plugin.sensitive_queries(config),
            Section::Off => false,
            Section::NotLoaded => true,
        })
    }

    /// Returns `true` when server error and notice text must be withheld from
    /// clients—either because an enabled configured plugin requests it or
    /// because a configured plugin section failed to load.
    pub fn withholds_server_text(&self) -> bool {
        self.configured_sections().any(|section| match section {
            Section::On(plugin, config) => plugin.withholds_server_text(config),
            Section::Off => false,
            Section::NotLoaded => true,
        })
    }

    /// Iterates over the pool's `[plugins.<name>]` sections—registered plugins
    /// in registration order first, followed by any unregistered sections—without
    /// allocating, since it runs on every statement.
    fn configured_sections(&self) -> impl Iterator<Item = Section<'_>> + '_ {
        self.named_configured_sections().map(|(_, section)| section)
    }

    /// Like [`Self::configured_sections`], pairing each section with its plugin
    /// name (or `NO_PLUGIN` for unregistered sections).
    fn named_configured_sections(&self) -> impl Iterator<Item = (&'static str, Section<'_>)> + '_ {
        let sections = self
            .pool_settings
            .plugins
            .as_ref()
            .map(|plugins| &plugins.configured)
            .filter(|sections| !sections.is_empty());
        let registered = sections.into_iter().flat_map(move |sections| {
            self.registered_plugins
                .configured_plugins()
                .filter_map(move |(name, plugin)| {
                    sections
                        .get(name)
                        .map(|section| (name, Section::resolve(Some(plugin), section)))
                })
        });
        let unregistered = sections
            .into_iter()
            .flatten()
            .filter(move |(name, _)| self.registered_plugins.configured_plugin(name).is_none())
            .map(|(_, section)| (NO_PLUGIN, Section::resolve(None, section)));
        registered.chain(unregistered)
    }

    /// Returns a non-zero generation fingerprint of the pool's active configured
    /// plugin sections, or `0` when no configured plugins are enabled. Prepared
    /// statements planned under a different generation must be replanned.
    pub fn plan_generation(&self) -> u64 {
        self.plan_generation
    }

    pub(super) fn compute_plan_generation(&self) -> u64 {
        use std::hash::{Hash, Hasher};

        if !self.plugins_enabled() {
            return 0;
        }
        let sections: Vec<_> = match self.pool_settings.plugins {
            Some(ref plugins) => plugins
                .configured
                .iter()
                .filter(|(name, section)| {
                    !matches!(
                        Section::resolve(self.registered_plugins.configured_plugin(name), section),
                        Section::Off
                    )
                })
                .collect(),
            None => Vec::new(),
        };
        if sections.is_empty() {
            return 0;
        }

        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        sections.hash(&mut hasher);
        hasher.finish() | 1
    }

    /// Returns `true` if any plugins are active for this pool. Process-registered
    /// plugins always run regardless of pool TOML settings; pool-configured and
    /// legacy plugins require `query_parser_enabled`.
    pub fn plugins_enabled(&self) -> bool {
        self.registered_plugins.has_process_plugins()
            || (self.pool_settings.plugins.is_some() && self.pool_settings.query_parser_enabled)
    }

    /// Returns `true` when unparseable queries must be rejected rather than
    /// forwarded unchecked because a plugin needs to inspect every query.
    pub fn plugins_require_parse(&self) -> bool {
        self.registered_plugins.has_process_plugins()
            || (self.plugins_enabled() && self.pool_settings.plugins_require_parse)
    }

    /// Returns `true` if an unparseable `Query` or `Parse` message must be
    /// rejected rather than forwarded. Process-registered plugins and unloaded
    /// plugin sections reject every unparseable message; configured plugins and
    /// legacy plugins with `plugins_require_parse` reject any message that is not
    /// demonstrably table-free or that might touch a gated table.
    pub fn rejects_unparsed(&self, message: &BytesMut) -> bool {
        if self.registered_plugins.has_process_plugins() {
            return true;
        }
        // Fail closed when a configured plugin section did not load, because we
        // cannot know which tables it gates.
        if self.plugins_enabled()
            && self
                .configured_sections()
                .any(|section| matches!(section, Section::NotLoaded))
        {
            return true;
        }
        // Scatter routing must parse every statement to decide how to run across shards.
        let every = self.refuses_every_unparsed() || self.scatters();
        if !every && !self.plugins_require_parse() {
            return false;
        }

        let mut cursor = Cursor::new(message);
        // Reject messages too short to contain the 5-byte Postgres message header.
        let Ok(code) = cursor.take_u8() else {
            return true;
        };
        if cursor.take_i32().is_err() {
            return true;
        }
        let code = code as char;

        if code == 'P' && cursor.read_string().is_err() {
            return true;
        }

        match cursor.read_string() {
            Ok(query) => {
                !TABLE_FREE_UNPARSED_REGEX.is_match(&query)
                    && (every || self.might_touch_gated(&query))
            }
            Err(_) => true,
        }
    }

    /// Returns `true` if any enabled configured plugin requires parsing every
    /// statement rather than only those mentioning its gated tables (see
    /// `ConfiguredPlugin::allows_unparsed_outside_gated_tables`).
    fn refuses_every_unparsed(&self) -> bool {
        self.plugins_enabled()
            && self.configured_sections().any(|section| match section {
                Section::On(plugin, config) => !plugin.allows_unparsed_outside_gated_tables(config),
                Section::Off | Section::NotLoaded => false,
            })
    }

    /// Conservatively checks whether an unparseable query string might touch a
    /// gated table: it matches if the text contains a gated name, Unicode
    /// identifier escapes (`U&"..."`), a `VACUUM` (which without a table name
    /// scans every table), or a string-bodied statement (`DO`, `CREATE FUNCTION`,
    /// `CREATE PROCEDURE`).
    fn might_touch_gated(&self, original: &str) -> bool {
        let query = original.to_ascii_lowercase();
        let gated = self.gated_tables();
        query.contains("u&")
            || (!gated.is_empty() && first_word(&query) == "vacuum")
            // Preserve original casing because Postgres dollar-quote tags are case-sensitive.
            || (!gated.is_empty() && runs_string_body(original))
            || gated
                .iter()
                .any(|table| query.contains(&table.to_ascii_lowercase()))
    }

    /// Collects all table and function names gated by `table_access` and enabled
    /// configured plugins (see `ConfiguredPlugin::gated_tables`).
    fn gated_tables(&self) -> Vec<&str> {
        let mut tables = Vec::new();
        if let Some(ref plugins) = self.pool_settings.plugins {
            if let Some(ref table_access) = plugins.table_access {
                if table_access.enabled {
                    tables.extend(table_access.tables.iter().map(String::as_str));
                }
            }
        }
        for section in self.configured_sections() {
            if let Section::On(plugin, config) = section {
                tables.extend(plugin.gated_tables(config));
            }
        }
        tables
    }
}
