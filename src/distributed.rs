//! A client's transaction on several shards.
//!
//! pgcat keeps the transaction itself. A shard has no part in it until a
//! statement of it is the shard's: then the shard begins its part by running
//! what the others ran to get where they are (`joining`), and its connection
//! is the transaction's until the transaction ends. What the client says
//! about the transaction itself (`Control`), every shard in it runs.

use std::collections::HashMap;

use crate::config::Address;
use crate::pool::PooledConnection;
use crate::sql::{ast, Statement};

/// A statement about the transaction itself, not about rows.
#[derive(Clone, Debug, PartialEq)]
pub enum Control {
    /// BEGIN or START TRANSACTION, with the tag of its reply.
    Begin(&'static str),
    Commit,
    Rollback,
    Savepoint(String),
    Release(String),
    RollbackTo(String),
    /// What sets the session or the transaction up, with the tag of its
    /// reply: SET, RESET, SET CONSTRAINTS. Whether what it sets outlives
    /// the transaction: the `session`'s.
    Set {
        tag: &'static str,
        session: bool,
    },
    /// What pgcat can't run on every shard of a transaction: a prepared
    /// transaction, AND CHAIN, or one of the above sent with other
    /// statements.
    Other,
}

impl Control {
    /// What a client's `statements`, sent together, say about its
    /// transaction, if anything.
    pub fn of(statements: &[Statement]) -> Option<Control> {
        match statements {
            [statement] => Control::of_one(statement),
            _ => statements
                .iter()
                .find_map(Control::of_one)
                .map(|_| Control::Other),
        }
    }

    fn of_one(statement: &Statement) -> Option<Control> {
        use ast::TransactionStmtKind as Kind;
        use ast::VariableSetKind::{VarReset, VarResetAll};

        let transaction = match statement {
            Statement::VariableSetStmt(set) => {
                let resets = matches!(set.kind(), VarReset | VarResetAll);
                let tag = if resets { "RESET" } else { "SET" };
                // SET TRANSACTION is the transaction's, without LOCAL.
                let session = !resets && !set.is_local && set.name != "TRANSACTION";
                return Some(Control::Set { tag, session });
            }
            Statement::ConstraintsSetStmt(_) => {
                let tag = "SET CONSTRAINTS";
                return Some(Control::Set {
                    tag,
                    session: false,
                });
            }
            Statement::TransactionStmt(transaction) => transaction,
            _ => return None,
        };
        let name = transaction.savepoint_name.clone();
        Some(match transaction.kind() {
            Kind::TransStmtBegin => Control::Begin("BEGIN"),
            Kind::TransStmtStart => Control::Begin("START TRANSACTION"),
            _ if transaction.chain => Control::Other,
            Kind::TransStmtCommit => Control::Commit,
            Kind::TransStmtRollback => Control::Rollback,
            Kind::TransStmtSavepoint => Control::Savepoint(name),
            Kind::TransStmtRelease => Control::Release(name),
            Kind::TransStmtRollbackTo => Control::RollbackTo(name),
            _ => Control::Other,
        })
    }
}

/// The transaction a client began, on the shards it has reached since.
pub struct Distributed {
    /// What a shard runs to join: the BEGIN, then the SETs and the
    /// savepoints that still stand, in the client's order. A savepoint has
    /// its name.
    log: Vec<(Option<String>, String)>,
    /// The connections of the shards that joined, each in its part of the
    /// transaction. One that a statement is running on is not here.
    pub held: Vec<(PooledConnection, Address)>,
    /// The `config_hash` of the pool whose shards these are.
    pub pool: u64,
    /// Whether the client set something that outlives the transaction: the
    /// connections are reset before another client gets them.
    pub session: bool,
    /// The shard each portal the client bound is on.
    pub portals: HashMap<String, usize>,
}

impl Distributed {
    /// The transaction that the client's `begin` starts on the shards of
    /// `pool`.
    pub fn new(begin: &str, pool: u64) -> Distributed {
        Distributed {
            log: vec![(None, begin.to_string())],
            held: Vec::new(),
            pool,
            session: false,
            portals: HashMap::new(),
        }
    }

    /// The shards that join from now on run `sql` too, which makes the
    /// `savepoint` of that name if it has one.
    pub fn log(&mut self, savepoint: Option<String>, sql: &str) {
        self.log.push((savepoint, sql.to_string()));
    }

    /// Forgets the savepoint `name` and the ones made after it, as RELEASE
    /// does, which leaves what was set since. Whether there was one.
    pub fn release(&mut self, name: &str) -> bool {
        let Some(at) = self.savepoint(name) else {
            return false;
        };
        let mut index = 0;
        self.log.retain(|(savepoint, _)| {
            index += 1;
            index <= at || savepoint.is_none()
        });
        true
    }

    /// Forgets everything after the savepoint `name`, as ROLLBACK TO does.
    /// Whether there is one.
    pub fn rollback_to(&mut self, name: &str) -> bool {
        let Some(at) = self.savepoint(name) else {
            return false;
        };
        self.log.truncate(at + 1);
        true
    }

    /// Where the savepoint `name` is in the log: the last one, if several
    /// have the name.
    fn savepoint(&self, name: &str) -> Option<usize> {
        let named = |(savepoint, _): &(Option<String>, String)| savepoint.as_deref() == Some(name);
        self.log.iter().rposition(named)
    }

    /// What a shard runs to join, as one query. Each statement ends its
    /// line before the `;`: one may end with a `--` comment.
    pub fn joining(&self) -> String {
        let statements: Vec<&str> = self.log.iter().map(|(_, sql)| sql.as_str()).collect();
        statements.join("\n;\n")
    }

    /// Whether a shard's part is gone: its connection is no use, or its
    /// transaction ended without the client ending it. The others can
    /// only roll back.
    pub fn lost(&self) -> bool {
        let lost =
            |(server, _): &(PooledConnection, Address)| server.is_bad() || !server.in_transaction();
        self.held.iter().any(lost)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql;

    fn control(sql: &str) -> Option<Control> {
        Control::of(&sql::parse(sql).unwrap())
    }

    #[test]
    fn a_statement_about_the_transaction_is_told_from_one_about_rows() {
        assert_eq!(control("BEGIN"), Some(Control::Begin("BEGIN")));
        assert_eq!(
            control("START TRANSACTION ISOLATION LEVEL SERIALIZABLE"),
            Some(Control::Begin("START TRANSACTION"))
        );
        assert_eq!(control("COMMIT"), Some(Control::Commit));
        assert_eq!(control("END"), Some(Control::Commit));
        assert_eq!(control("ROLLBACK"), Some(Control::Rollback));
        assert_eq!(control("ABORT"), Some(Control::Rollback));
        assert_eq!(
            control("SAVEPOINT Mixed"),
            Some(Control::Savepoint("mixed".into()))
        );
        assert_eq!(
            control("RELEASE SAVEPOINT \"Mixed\""),
            Some(Control::Release("Mixed".into()))
        );
        assert_eq!(
            control("ROLLBACK TO a"),
            Some(Control::RollbackTo("a".into()))
        );
        let set = |tag, session| Some(Control::Set { tag, session });
        assert_eq!(
            control("SET LOCAL statement_timeout = 5"),
            set("SET", false)
        );
        assert_eq!(control("SET statement_timeout = 5"), set("SET", true));
        assert_eq!(
            control("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"),
            set("SET", false)
        );
        assert_eq!(control("RESET ALL"), set("RESET", false));
        assert_eq!(
            control("SET CONSTRAINTS ALL DEFERRED"),
            set("SET CONSTRAINTS", false)
        );
        assert_eq!(control("SELECT 1"), None);
        assert_eq!(control("SHOW statement_timeout"), None);
        assert_eq!(control("SELECT 1; SELECT 2"), None);
    }

    #[test]
    fn what_no_shard_can_run_for_the_others_is_other() {
        assert_eq!(control("COMMIT AND CHAIN"), Some(Control::Other));
        assert_eq!(control("ROLLBACK AND CHAIN"), Some(Control::Other));
        assert_eq!(control("PREPARE TRANSACTION 'a'"), Some(Control::Other));
        assert_eq!(control("COMMIT PREPARED 'a'"), Some(Control::Other));
        assert_eq!(control("BEGIN; SELECT 1"), Some(Control::Other));
        assert_eq!(control("SELECT 1; COMMIT"), Some(Control::Other));
    }

    /// What a shard runs to join `transaction`, `; ` between the statements.
    fn joining(transaction: &Distributed) -> String {
        transaction.joining().replace("\n;\n", "; ")
    }

    fn logged(steps: &[&str]) -> Distributed {
        let mut transaction = Distributed::new("BEGIN", 0);
        for step in steps {
            let savepoint = step.strip_prefix("SAVEPOINT ").map(String::from);
            transaction.log(savepoint, step);
        }
        transaction
    }

    #[test]
    fn a_shard_joins_with_what_still_stands() {
        let mut transaction = logged(&["SET a = 1", "SAVEPOINT s", "SET b = 2", "SAVEPOINT t"]);
        assert_eq!(
            joining(&transaction),
            "BEGIN; SET a = 1; SAVEPOINT s; SET b = 2; SAVEPOINT t"
        );

        // What was set since the savepoint is rolled back with it, and the
        // savepoint stays.
        assert!(transaction.rollback_to("s"));
        assert_eq!(joining(&transaction), "BEGIN; SET a = 1; SAVEPOINT s");
        assert!(!transaction.rollback_to("t"));
        assert!(transaction.rollback_to("s"));
    }

    #[test]
    fn a_release_keeps_what_was_set_since_the_savepoint() {
        let mut transaction = logged(&["SAVEPOINT s", "SET a = 1", "SAVEPOINT t", "SET b = 2"]);
        assert!(transaction.release("s"));
        assert_eq!(joining(&transaction), "BEGIN; SET a = 1; SET b = 2");
        assert!(!transaction.release("s"));
        assert!(!transaction.release("t"));
    }

    #[test]
    fn the_last_savepoint_of_a_name_is_the_one_meant() {
        let mut transaction = logged(&["SAVEPOINT s", "SET a = 1", "SAVEPOINT s", "SET b = 2"]);
        assert!(transaction.rollback_to("s"));
        assert_eq!(
            joining(&transaction),
            "BEGIN; SAVEPOINT s; SET a = 1; SAVEPOINT s"
        );
        assert!(transaction.release("s"));
        assert_eq!(joining(&transaction), "BEGIN; SAVEPOINT s; SET a = 1");
        assert!(transaction.release("s"));
        assert_eq!(joining(&transaction), "BEGIN; SET a = 1");
    }

    #[test]
    fn a_comment_at_the_end_of_a_statement_hides_none_after_it() {
        let mut transaction = Distributed::new("BEGIN -- the client's", 0);
        transaction.log(None, "SET a = 1");
        let joining = sql::parse(&transaction.joining()).unwrap();
        assert_eq!(joining.len(), 2);
    }
}
