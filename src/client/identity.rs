//! The caller identity a client sets with `SET PGCAT_IDENTITY`: verifying
//! its token through the plugins, answering the identity commands and
//! `pgcat.next_id()`, keeping the server on the tenant's shard with the
//! tenant parameter set, and the identity's view for plugins, traces and the
//! SQL observer.

use crate::errors::Error;
use crate::identity::{
    clears_identity, might_concern_identity, valid_tenant, Identity, IdentityCommand, Recheck,
    TenantGuard,
};
use bytes::{Buf, BufMut, BytesMut};
use log::debug;
use std::io::Cursor;
use std::mem;
use std::time::SystemTime;

use crate::config::get_node_id;
use crate::identity_label::{IdentityLapse, IdentityState};
use crate::messages::*;
use crate::next_id::{self, Ids};
use crate::plugins::{HOOK_TIMED_OUT, IDENTITY_REFUSED, PLUGIN_DENIED, UNSUPPORTED};
use crate::pool::ConnectionPool;
use crate::query_router::QueryRouter;
use crate::relations::Caller;
use crate::server::{Server, ServerParameters};
use crate::sql_observer::{Gap, SqlObserver};
use crate::trace_context;

use super::Client;

impl<S, T> Client<S, T>
where
    S: tokio::io::AsyncRead + std::marker::Unpin,
    T: tokio::io::AsyncWrite + std::marker::Unpin,
{
    /// Answer `pgcat.next_id()` and identity commands sent as a simple Query,
    /// refuse queries that set the tenant parameter, and forget the identity on
    /// `DISCARD ALL` / `RESET ALL`. Returns true if the client has been answered.
    pub(super) async fn handle_identity_query(
        &mut self,
        query_router: &QueryRouter,
        message: &BytesMut,
        server: Option<&mut Server>,
    ) -> Result<bool, Error> {
        let text = query_text(message);

        if let Some(ids) = next_id::asked(text) {
            let mut response = next_id_row_description();
            response.put(next_id_rows(ids));
            response.put(ready_for_query_status(
                server.map_or(b'I', |server| server.transaction_status()),
            ));

            write_all_flush(&mut self.write, &response).await?;
            return Ok(true);
        }

        let guard = query_router.pool_settings().tenant_guard.as_ref();
        let may_refuse = guard.is_some_and(|guard| guard.might_refuse(text));

        if !might_concern_identity(text) && !may_refuse {
            return Ok(false);
        }

        let mut cursor = Cursor::new(message);
        cursor.advance(mem::size_of::<u8>() + mem::size_of::<i32>());
        let query = cursor.read_string()?;

        if let Some(error) = tenant_parameter_error(&query, guard) {
            self.observe_gap(query_router, Gap::RefusedUnparsed);
            self.refuse_query(&or_sqlstate(PLUGIN_DENIED, &error), server)
                .await?;
            return Ok(true);
        }

        match IdentityCommand::parse(&query) {
            Ok(Some(command)) => {
                let action = match self.verify_identity_command(query_router, command).await {
                    Ok(action) => action,
                    Err(error) => {
                        self.refuse_query(&or_sqlstate(IDENTITY_REFUSED, &error), server)
                            .await?;
                        return Ok(true);
                    }
                };

                let mut response = BytesMut::new();
                if matches!(action, IdentityAction::Show) {
                    response.put(identity_row_description());
                }
                response.put(self.run_identity_command(action));
                response.put(ready_for_query_status(
                    server.map_or(b'I', |server| server.transaction_status()),
                ));

                write_all_flush(&mut self.write, &response).await?;
                Ok(true)
            }

            Ok(None) => {
                if clears_identity(&query) {
                    self.reset_session();
                }
                self.tenant_may_change |= guard.is_some_and(|guard| guard.might_set_tenant(text));
                Ok(false)
            }

            Err(error) => {
                self.refuse_query(&or_sqlstate(UNSUPPORTED, &error), server)
                    .await?;
                Ok(true)
            }
        }
    }

    /// Sets the client's identity. Every change counts as a new authorization,
    /// so portals bound under the old identity can't run under the new one.
    fn set_identity(&mut self, identity: Option<Identity>) {
        self.identity = identity;
        self.identity_recheck = false;
        self.authorization += 1;
    }

    /// Forgets the identity after `DISCARD ALL` or `RESET ALL`, which reset
    /// the session it belongs to.
    pub(super) fn reset_session(&mut self) {
        debug!("Session reset, forgetting the caller identity");
        self.set_identity(None);
        self.identity_lapse.clear();
    }

    /// Forgets the identity once its token has expired.
    pub(super) fn expire_identity(&mut self) {
        let expired = self
            .identity
            .as_ref()
            .is_some_and(|identity| identity.expired(SystemTime::now()));

        if expired {
            debug!("Caller identity expired");
            self.set_identity(None);
            self.identity_lapse.expired();
        }
    }

    /// If a reload changed what verifies identities since the client's
    /// identity was verified, verifies its token again before the statement
    /// (message `code`) runs with it, once per reload. If the tenant and claims
    /// are the same, the identity is kept, with the new verification's expiry.
    /// Any other outcome ends the session, as a reload that changes the
    /// pool's `held_settings` does. A verifier that timed out or got no hook
    /// slot fails the statement with that error, so the statement never runs
    /// with the old identity, and the next statement verifies again. Returns
    /// whether the statement was refused.
    pub(super) async fn recheck_identity(
        &mut self,
        query_router: &QueryRouter,
        code: u8,
        server: Option<&mut Server>,
    ) -> Result<bool, Error> {
        // A batch being discarded runs nothing.
        if !self.identity_recheck
            || !matches!(code, b'Q' | b'P' | b'B' | b'E' | b'S' | b'H')
            || (code != b'Q' && self.discarding_extended_messages())
        {
            return Ok(false);
        }
        let identity = match self.identity.as_mut() {
            Some(identity) => identity,
            None => return Ok(false),
        };

        let verified = match query_router.verifier_key() {
            0 => None,
            _ => Some(query_router.verify_identity_again(identity.token()).await),
        };
        let recheck = identity.recheck(verified);
        debug!(
            "Caller identity verified again after a reload: {} ({})",
            match recheck {
                Recheck::Keep => "kept",
                Recheck::Unavailable(_) => "the verifier is unavailable",
                Recheck::End => "changed, the session ends",
            },
            identity.token()
        );
        match recheck {
            // Its expiry is the new verification's, maybe past: then it's
            // forgotten before the statement runs, as at any other expiry.
            Recheck::Keep => {
                self.identity_recheck = false;
                self.expire_identity();
                Ok(false)
            }

            Recheck::Unavailable(error) => {
                let (code_of, message) = sqlstate_of(&error);
                let error = with_sqlstate(
                    code_of.unwrap_or(HOOK_TIMED_OUT),
                    &format!("PGCAT_IDENTITY could not be verified again: {}", message),
                );
                match code {
                    b'Q' => {
                        self.query_plan = None;
                        self.refuse_query(&error, server).await?;
                    }
                    b'S' | b'H' => self.reject_batch(&error, code == b'S', server).await?,
                    _ => self.extended_protocol_error = Some(error),
                }
                Ok(true)
            }

            Recheck::End => {
                let error = "the identity's verifier changed in a reload: connect again";
                if let Some(server) = server {
                    server.mark_bad(error);
                }
                self.end_session_refused(&with_sqlstate(UNSUPPORTED, error))
                    .await?;
                Err(Error::ClientError(error.into()))
            }
        }
    }

    /// Have the plugins verify the token of `SET PGCAT_IDENTITY`. A token they
    /// refuse also clears the identity the client had: it can't keep using an
    /// identity it tried to replace.
    pub(super) async fn verify_identity_command(
        &mut self,
        query_router: &QueryRouter,
        command: IdentityCommand,
    ) -> Result<IdentityAction, String> {
        let token = match command {
            IdentityCommand::Set(token) => token,
            IdentityCommand::Reset => return Ok(IdentityAction::Reset),
            IdentityCommand::Show => return Ok(IdentityAction::Show),
        };

        // The key is 0 when nothing on the pool verifies identities, and
        // `verify_identity` then accepts any token as sent. `recheck_identity`
        // reads the key the same way.
        let by_plugin = query_router.verifier_key() != 0;
        let verified =
            query_router
                .verify_identity(&token)
                .await
                .and_then(|verified| match verified.tenant.as_deref() {
                    Some(tenant) if !valid_tenant(tenant) => {
                        Err("the identity names a tenant pgcat can't use".to_string())
                    }
                    _ => Ok(verified),
                });

        match verified {
            Ok(verified) if by_plugin => Ok(IdentityAction::Set(Identity::new(token, verified))),
            Ok(_) => Ok(IdentityAction::Set(Identity::unverified(token))),
            Err(error) => {
                debug!("Caller identity refused ({})", token);
                self.set_identity(None);
                self.identity_lapse.refused();
                // A verifier that timed out or got no hook slot keeps the
                // hook's SQLSTATE (PH001, PH002); a refusal gets 28000.
                let (code, error) = sqlstate_of(&error);
                let refused = format!("PGCAT_IDENTITY refused: {}", error);
                Err(match code {
                    Some(code) => with_sqlstate(code, &refused),
                    None => refused,
                })
            }
        }
    }

    /// The caller identity, for plugins.
    pub(super) fn identity(&self) -> Option<&Identity> {
        self.identity.as_ref()
    }

    /// The SQL observer's view of the client, with its identity label.
    pub(super) fn caller(&self) -> Caller<'_> {
        caller_of(
            &self.identity_lapse,
            self.identity.is_some(),
            &self.server_parameters,
            self.addr,
        )
    }

    /// Run an identity command. Returns the DataRows (for SHOW) and CommandComplete.
    pub(super) fn run_identity_command(&mut self, action: IdentityAction) -> BytesMut {
        let mut response = BytesMut::new();
        let tag = action.tag();

        match action {
            IdentityAction::Set(identity) => {
                debug!("Caller identity set ({})", identity.token());
                self.set_identity(Some(identity));
                self.identity_lapse.clear();
            }

            IdentityAction::Reset => {
                debug!("Caller identity reset");
                self.set_identity(None);
                self.identity_lapse.clear();
            }

            IdentityAction::Show => {
                response.put(identity_show_row(self.identity.as_ref()));
            }
        }

        response.put(command_complete(tag));
        response
    }

    /// Runs before the client's statements are sent. Checks that the server is
    /// on the shard of the client's tenant, and sets the server's tenant
    /// parameter to the tenant, or resets it when there is none.
    pub(super) async fn sync_tenant(
        &mut self,
        server: &mut Server,
        pool: &ConnectionPool,
    ) -> Result<(), Error> {
        let tenant = self.identity.as_ref().and_then(Identity::tenant);

        // The client set an identity of another shard's tenant while it held
        // this server, in a transaction or in session mode. Its statements
        // can't move to the other shard, so the session ends.
        let shard = pool.settings.tenant_shard(tenant);
        if shard.is_some_and(|shard| shard != server.shard()) {
            let error = "the identity's tenant is on another shard: connect again";
            server.mark_bad(error);
            self.end_session_refused(&with_sqlstate(UNSUPPORTED, error))
                .await?;
            return Err(Error::ClientError(error.into()));
        }

        let parameter = match pool.settings.tenant_guard {
            Some(ref guard) => guard.parameter(),
            None => return Ok(()),
        };

        // Statements can't be sent while the server is copying data.
        if server.in_copy_mode() {
            return Ok(());
        }

        server.sync_tenant(parameter, tenant).await
    }

    /// Runs right before statements are sent. If they may change the tenant
    /// parameter, pgcat forgets the value it set, so it sets the parameter
    /// again before the next statements. It must happen right before they go:
    /// if `sync_tenant` ran after it, pgcat would again take the value as
    /// known while the statements may change it.
    pub(super) fn sending_statements(&mut self, server: &mut Server) {
        if std::mem::take(&mut self.tenant_may_change) {
            server.forget_tenant();
        }
    }
}

/// An identity command, verified and ready to run.
#[derive(Clone, Debug)]
pub(super) enum IdentityAction {
    Set(Identity),
    Reset,
    Show,
}

impl IdentityAction {
    /// CommandComplete tag.
    fn tag(&self) -> &'static str {
        match self {
            IdentityAction::Set(_) => "SET",
            IdentityAction::Reset => "RESET",
            IdentityAction::Show => "SHOW",
        }
    }
}

/// The SQL observer's view of a client, from its fields. A free function so
/// it can be built while another field of the client is borrowed mutably.
pub(super) fn caller_of<'a>(
    lapse: &IdentityLapse,
    identity_present: bool,
    server_parameters: &'a ServerParameters,
    addr: std::net::SocketAddr,
) -> Caller<'a> {
    Caller {
        identity: lapse.state(identity_present),
        application_name: server_parameters
            .get("application_name")
            .unwrap_or_default(),
        address: Some(addr),
    }
}

/// Who sent a statement, for its span: the identity's state and whether a
/// plugin verified it, and the client's `application_name` only if the pool
/// labels it as itself (`sql_observer_clients`). An identity whose token has
/// expired is `expired`, as `expire_identity` makes it before the statement
/// runs.
pub(super) fn span_caller(
    identity: Option<&Identity>,
    lapse: &IdentityLapse,
    server_parameters: &ServerParameters,
    observer: &SqlObserver,
) -> trace_context::Caller {
    let (identity, verified) = match identity {
        Some(identity) if identity.expired(SystemTime::now()) => (IdentityState::Expired, false),
        Some(identity) => (IdentityState::Present, identity.verified_by_plugin()),
        None => (lapse.state(false), false),
    };
    trace_context::Caller {
        identity,
        verified,
        client: server_parameters
            .get("application_name")
            .and_then(|name| observer.client_label(name)),
    }
}

/// The error for a query the tenant guard refuses, if it does.
pub(super) fn tenant_parameter_error(query: &str, guard: Option<&TenantGuard>) -> Option<String> {
    let guard = guard?;
    let refusal = guard.refusal(query)?;
    Some(format!(
        "{} is set by pgcat from the verified PGCAT_IDENTITY, and {}",
        guard.parameter(),
        refusal
    ))
}

/// SHOW PGCAT_IDENTITY's row: whether an identity is set, and its token's
/// fingerprint, never the token.
pub(super) fn identity_show_row(identity: Option<&Identity>) -> BytesMut {
    let (set, fingerprint) = match identity {
        Some(identity) => ("t", Some(identity.token().fingerprint())),
        None => ("f", None),
    };
    data_row_nullable(&vec![Some(set.to_string()), fingerprint])
}

/// RowDescription of `SHOW PGCAT_IDENTITY`.
pub(super) fn identity_row_description() -> BytesMut {
    row_description(&vec![
        ("identity_set", DataType::Bool),
        ("identity_fingerprint", DataType::Text),
    ])
}

/// RowDescription of `SELECT pgcat.next_id()`.
pub(super) fn next_id_row_description() -> BytesMut {
    row_description(&vec![("next_id", DataType::Int8)])
}

/// A new id's DataRow and CommandComplete.
pub(super) fn next_id_rows(ids: &Ids) -> BytesMut {
    let mut rows = data_row(&vec![ids.next(get_node_id()).to_string()]);
    rows.put(command_complete("SELECT 1"));
    rows
}
