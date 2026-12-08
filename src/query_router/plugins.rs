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

/// Statements the parser doesn't understand that can't reference a table.
static TABLE_FREE_UNPARSED_REGEX: Lazy<Regex> =
    Lazy::new(|| Regex::new(r"(?is)^\s*RESET\s+[a-z_][a-z0-9_.]*\s*;?\s*$").unwrap());

/// The first word of a query, after the whitespace, comments and empty
/// statements before it.
fn first_word(query: &str) -> &str {
    let mut rest = query;
    loop {
        // Postgres drops empty statements, so the first word can follow `;`.
        rest = rest.trim_start_matches(|c: char| c.is_whitespace() || c == ';');
        if let Some(comment) = rest.strip_prefix("--") {
            rest = comment.find(['\n', '\r']).map_or("", |end| &comment[end..]);
        } else if rest.starts_with("/*") {
            // Block comments nest.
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
            // Postgres reads letters, digits, `_`, `$` and non-ASCII
            // characters as part of a word.
            let end = rest
                .find(|c: char| {
                    c.is_ascii() && !(c.is_ascii_alphanumeric() || c == '_' || c == '$')
                })
                .unwrap_or(rest.len());
            return &rest[..end];
        }
    }
}

/// Whether a query has a statement that runs a string as code: `DO`, or
/// `CREATE [OR REPLACE] FUNCTION` or `PROCEDURE`, whose bodies are strings
/// the parser doesn't read. One that has one of those words and can't be
/// split into words might.
fn runs_string_body(query: &str) -> bool {
    use ast::Token;

    // Keywords can't be escaped, so a statement can only start with these if
    // the text has them. Queries without any of the three aren't scanned.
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
    // Quoted words aren't keywords.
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

/// Refuses identities on a pool where more than one plugin verifies them,
/// which config validation doesn't allow.
const MANY_VERIFIERS: &str = "more than one plugin verifies identities on the pool";

/// What the client gets instead of a configured verifier's refusal that
/// might quote the token.
const REDACTED_REFUSAL: &str = "the plugin refused the identity";

/// Whether a refusal has 20 or more characters in a row a token is made of
/// (`A-Z a-z 0-9 - _`): the token, without its `v1.`, or a slice of it. One
/// pass, so the cost depends on the message's length only; a long identifier
/// is hidden too. Considered instead: always sending [`REDACTED_REFUSAL`],
/// which loses the plugin's reason, and searching for the token and the token
/// without `v1.`, which misses a cut or sliced one.
pub(super) fn might_quote_token(message: &str) -> bool {
    let mut run = 0;
    message.bytes().any(|byte| {
        let in_token = byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_';
        run = if in_token { run + 1 } else { 0 };
        run >= 20
    })
}

/// Why a token is verified, which decides the SQLSTATE a client gets when
/// it isn't.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Verifying {
    /// `SET PGCAT_IDENTITY`: a refusal is 28000.
    Set,
    /// The identity a client holds, again after a reload changed its
    /// verifier: a refusal ends the session with 0A000 (`Identity::recheck`).
    Again,
}

/// `plugin`'s answer to a token, its refusal or failure counted with the
/// SQLSTATE the client gets: the hook's (PH001, PH002), else 28000 for a
/// `SET`, or 0A000 when verified `Again`.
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
    /// Ask the plugins to verify an identity token the client set. With no
    /// plugin that verifies tokens, the token is kept as it is, without a tenant.
    /// Config validation allows one verifier per pool; should a pool have more,
    /// or a section its plugin hasn't parsed, the token is refused, unless the
    /// test-only `testing` verifier is on, which takes priority.
    ///
    /// A configured verifier runs like a plugin hook: under the pool's
    /// `plugin_hook_timeout` and `general.plugin_hook_concurrency`.
    ///
    /// An error is a refusal (28000), unless it has a SQLSTATE: the hook's
    /// `PH001` (timed out) or `PH002` (no slot).
    pub async fn verify_identity(&self, token: &IdentityToken) -> Result<VerifiedIdentity, String> {
        self.verify_identity_in(&crate::plugins::HOOK_SLOTS, token, Verifying::Set)
            .await
    }

    /// [`Self::verify_identity`], for the identity a client holds after a
    /// reload changed its verifier: a refusal is counted as the 0A000 that
    /// ends the session, not 28000.
    pub async fn verify_identity_again(
        &self,
        token: &IdentityToken,
    ) -> Result<VerifiedIdentity, String> {
        self.verify_identity_in(&crate::plugins::HOOK_SLOTS, token, Verifying::Again)
            .await
    }

    /// [`Self::verify_identity`], with a configured verifier holding one of
    /// `slots` while it runs.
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
                    // A refusal: the client gets the message with 28000, so
                    // it can't pick a SQLSTATE of its own, or hold the token.
                    Ok(verified) => verified.map_err(|message| {
                        let (_, message) = crate::messages::sqlstate_of(&message);
                        // With no NUL left, client.rs can't read a SQLSTATE
                        // out of it, however many the plugin nested.
                        let refusal = message.replace('\0', " ");
                        // The whole token is looked for too, as a plugin's may
                        // have other characters; before and after, so a NUL
                        // can't hide it.
                        if might_quote_token(&refusal)
                            || message.contains(token.as_str())
                            || refusal.contains(token.as_str())
                        {
                            REDACTED_REFUSAL.to_string()
                        } else {
                            refusal
                        }
                    }),
                    // Timed out or no hook slot: the hook's SQLSTATE (PH001,
                    // PH002), not a refusal's 28000.
                    Err(error) => Err(error.to_string()),
                };
                counted(name, verifying, verified)
            }
            None => Ok(VerifiedIdentity::default()),
        }
    }

    /// Identifies what verifies identity tokens on the pool, as
    /// [`Self::verify_identity`] finds it, with its section: 0 if nothing
    /// does. A client's identity verified with another is verified again
    /// before its next statement (see `Identity::recheck`).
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
        // A section no plugin parsed refuses every token.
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

    /// Run the plugins on a simple Query.
    pub async fn execute_plugins(&self, ast: &Vec<Statement>) -> Result<PluginOutput, Error> {
        Ok(self.execute_query_plugins(ast, None).await?.output)
    }

    /// Run the plugins on a simple Query, keeping the plan for its results.
    pub async fn execute_query_plugins(
        &self,
        ast: &Vec<Statement>,
        identity: Option<&Identity>,
    ) -> Result<PluginResult, Error> {
        self.execute_plugin_chain(ast, None, identity).await
    }

    /// Run the plugins on a Parse. `param_types` are the types the client declared.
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
    /// Registered plugins run first, then `query_logger`, `intercept`,
    /// `table_access`, the newer built-ins, and the configured plugins the pool
    /// turns on. Every plugin sees the original statements. After them, the
    /// final rewrite is checked (`check_rewrite`), another plugin's as parsed
    /// again from its SQL: by `table_access`, so a rewrite cannot reach a
    /// blocked table, and by each configured plugin that checks rewrites, so
    /// another plugin's rewrite cannot reach what it covers.
    /// The first `Deny` or `Intercept` wins and stops the chain. At most one
    /// plugin may return `Overwrite` (or a statement plan); a second one denies the
    /// query, since the two can't be combined safely.
    ///
    /// `parse` holds the declared parameter types when this is a Parse.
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

        // External plugins see every parsed statement before a legacy intercept
        // can answer it. They use the existing single-plan/single-rewrite rule.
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
            // An error stops the chain: `chain_failed` counts it.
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

        // Newer plugins. Unlike the ones above, an error from these denies the query.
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

        // Configured plugins the pool turns on, in registration order.
        // `rewriter` is the configured plugin whose rewrite the chain carries,
        // and whether its rewrite is checked as it built it.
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

    /// Check the final rewrite after all plugins ran. Another plugin's rewrite
    /// is checked as the server will read it: its SQL, parsed again, since a
    /// plugin's statements can print as SQL that names other tables than they
    /// hold. It's parsed once, and only if a check below applies. `rewriter`
    /// is the configured plugin that rewrote, if one did, and whether its
    /// rewrite is checked as it built it. Returns the output that refuses the
    /// rewrite, if one does.
    async fn check_rewrite(
        &self,
        table_access: Option<&crate::config::TableAccess>,
        rewrite: &Vec<Statement>,
        rewriter: Option<(&'static str, bool)>,
    ) -> Option<PluginOutput> {
        // A configured plugin plans the client's statements, not another
        // plugin's rewrite of them, so each one on the pool that checks
        // rewrites gets to refuse it. Its own rewrite is the one it planned.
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
        // table_access checks both sides of a rewrite: the original SQL in the
        // chain, so a query naming a blocked table can't be rewritten away from
        // it, and the final SQL here, so a rewrite can't reach a blocked table.
        let table_access = table_access.filter(|table_access| table_access.enabled);
        if table_access.is_none() && checkers().next().is_none() {
            return None;
        }

        // A rewrite checked as built is checked from the plugin's own
        // statements. Another plugin's rewrite is printed and parsed again;
        // what can't be parsed can't be checked, so that fails closed.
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
                    // The parser's errors are fixed text, without the SQL.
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

            // Anything but Allow refuses the rewrite.
            if !matches!(table_access.run(self, sent).await, Ok(PluginOutput::Allow)) {
                // The client didn't write the rewritten SQL, so the error doesn't
                // name the table the rewrite reached: it can be plugin-derived,
                // for example per tenant.
                return Some(PluginOutput::Deny(crate::messages::with_sqlstate(
                    crate::plugins::PLUGIN_DENIED,
                    "permission denied for rewritten statement",
                )));
            }
        }

        None
    }

    /// The plugin chain calls `plugin` next.
    fn note(&self, plugin: &'static str) {
        *self.running.lock() = plugin;
    }

    /// The plugin the plugin chain last called.
    pub(crate) fn running_plugin(&self) -> &'static str {
        *self.running.lock()
    }

    /// The message a client gets when the plugin chain on `hook` fails with
    /// `err`, the error a registered plugin returned or the chain's hook
    /// timeout (PH001) or slot (PH002), counted for the plugin it called last.
    pub(crate) fn chain_failed(&self, hook: Hook, err: &Error) -> String {
        let message = crate::messages::or_sqlstate(crate::plugins::PLUGIN_FAILED, &err.to_string());
        hook_errors::count(self.running_plugin(), hook, &message);
        message
    }

    /// [`Self::merge_plugin_result`] for `plugin`'s result: its plan is
    /// stamped with the plugin's name, and its error, which denies the
    /// statement (42501), counted.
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

    /// Queries may hold values that must not be logged: with a configured
    /// plugin that says so, SQL text, literals and parse errors (which quote
    /// the query) stay out of the logs. So they do if a section isn't loaded.
    pub fn redact_queries(&self) -> bool {
        self.configured_sections().any(|section| match section {
            Section::On(plugin, config) => plugin.sensitive_queries(config),
            Section::Off => false,
            Section::NotLoaded => true,
        })
    }

    /// The text of the server's errors and notices is withheld from clients:
    /// a configured plugin that's on says so. So it is if a section isn't
    /// loaded.
    pub fn withholds_server_text(&self) -> bool {
        self.configured_sections().any(|section| match section {
            Section::On(plugin, config) => plugin.withholds_server_text(config),
            Section::Off => false,
            Section::NotLoaded => true,
        })
    }

    /// The pool's `[plugins.<name>]` sections: those of registered configured
    /// plugins in registration order, then any no plugin is registered for.
    /// It runs for every statement, so it doesn't allocate.
    fn configured_sections(&self) -> impl Iterator<Item = Section<'_>> + '_ {
        self.named_configured_sections().map(|(_, section)| section)
    }

    /// [`Self::configured_sections`], with each one's plugin name:
    /// `NO_PLUGIN` for those no plugin is registered for.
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

    /// Identifies the plugin configuration statements are planned with: 0 if
    /// no plugin that plans them is on. A statement planned with another
    /// generation must be planned again.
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

    /// Registered code runs independently of pool TOML and parser routing
    /// settings. Legacy plugins retain their configured parser requirement.
    pub fn plugins_enabled(&self) -> bool {
        self.registered_plugins.has_process_plugins()
            || (self.pool_settings.plugins.is_some() && self.pool_settings.query_parser_enabled)
    }

    /// Queries that can't be parsed must be rejected instead of forwarded,
    /// because a plugin needs to see every query.
    pub fn plugins_require_parse(&self) -> bool {
        self.registered_plugins.has_process_plugins()
            || (self.plugins_enabled() && self.pool_settings.plugins_require_parse)
    }

    /// External policy is opaque to the core, so no unparsed query can bypass
    /// it. Nor can one bypass a configured plugin that's on, unless it allows
    /// unparsed queries outside its gated tables. Legacy plugins, and those
    /// that allow them, retain their table-scoped compatibility exceptions.
    /// A pool that scatters must read every statement, so it rejects every one
    /// but RESET.
    pub fn rejects_unparsed(&self, message: &BytesMut) -> bool {
        if self.registered_plugins.has_process_plugins() {
            return true;
        }
        // A section no plugin parsed can't say what it checks.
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

    /// A configured plugin that's on sees every statement that reaches the
    /// server, unless it allows unparsed ones outside its gated tables (see
    /// `ConfiguredPlugin::allows_unparsed_outside_gated_tables`).
    fn refuses_every_unparsed(&self) -> bool {
        self.plugins_enabled()
            && self.configured_sections().any(|section| match section {
                Section::On(plugin, config) => !plugin.allows_unparsed_outside_gated_tables(config),
                Section::Off | Section::NotLoaded => false,
            })
    }

    /// A query the parser couldn't read might touch a table a plugin checks:
    /// its text has a name a plugin gates (a table's, or a function's that
    /// runs SQL given as text, which can build any name), or Unicode escapes
    /// (`U&"..."`), which can spell any name. A VACUUM without a table name
    /// processes every table, so any VACUUM might, as might a `DO` block or a
    /// function or procedure whose body is a string.
    fn might_touch_gated(&self, original: &str) -> bool {
        let query = original.to_ascii_lowercase();
        let gated = self.gated_tables();
        query.contains("u&")
            || (!gated.is_empty() && first_word(&query) == "vacuum")
            // Dollar-quote tags are case-sensitive, so the tokenizer reads the
            // text as written.
            || (!gated.is_empty() && runs_string_body(original))
            || gated
                .iter()
                .any(|table| query.contains(&table.to_ascii_lowercase()))
    }

    /// Names plugins gate: the tables they check statements on, and others an
    /// unparsed query mustn't mention (see `ConfiguredPlugin::gated_tables`).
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
