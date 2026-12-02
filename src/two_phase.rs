//! Two-phase commit of the transactions a statement has open on several
//! shards, so that all of them commit or none does (`two_phase_commit`).
//!
//! Every shard but the last prepares its transaction (`PREPARE TRANSACTION`),
//! which it can then still end either way, whatever happens to pgcat or to
//! itself. The last shard's transaction decides: once it has committed, the
//! prepared ones are committed, and if it rolled back, so are they.
//!
//! A prepared transaction is named after the deciding one, so no pgcat has
//! to remember what was decided: `recover` asks the deciding shard how that
//! transaction ended, and ends as it did the prepared transactions that a
//! pgcat left, having stopped or lost a server.

use bytes::BytesMut;
use futures::future::join_all;
use log::{info, warn};
use std::time::Duration;

use crate::config::Address;
use crate::errors::Error;
use crate::pool::{get_all_pools, ConnectionPool, PooledConnection};

/// How often the pools' shards are asked for prepared transactions to end.
const RECOVERY_PERIOD: Duration = Duration::from_secs(10);

/// The cluster and the id of the transaction that asks.
const DECIDING: &str = "SELECT system_identifier, txid_current() FROM pg_control_system()";

/// The names of the transactions that the user prepared here through pgcat.
const PREPARED: &str = "SELECT gid FROM pg_prepared_xacts \
    WHERE left(gid, 6) = 'pgcat_' AND owner = current_user AND database = current_database()";

/// Commits the transactions of `writers`, or rolls all of them back: the
/// shard's error, if one could not commit.
pub async fn commit(
    writers: &mut [(PooledConnection, Address)],
) -> Result<Option<BytesMut>, Error> {
    let Some(((decider, address), participants)) = writers.split_last_mut() else {
        return Ok(None);
    };
    // `pgcat_<shard>_<cluster>_<transaction id>`: the deciding transaction.
    let deciding = decider.rows(DECIDING).await?.join("_");
    let name = format!("pgcat_{}_{}", address.shard, deciding);

    let mut error = None;
    for reply in each(participants, "PREPARE TRANSACTION", &name).await {
        error = error.or(reply?);
    }
    let error = match error {
        None => decider.run_statement("COMMIT").await?,
        error => {
            decider.query("ROLLBACK").await?;
            error
        }
    };

    // One that isn't ended here is ended by `recover`. One that didn't
    // prepare rolled back, and has nothing to end.
    let end = match error {
        None => "COMMIT PREPARED",
        Some(_) => "ROLLBACK PREPARED",
    };
    each(participants, end, &name).await;
    Ok(error)
}

/// Runs `statement` on the transaction that each of `participants` prepares
/// for the deciding transaction `name`, on all of them at once.
async fn each(
    participants: &mut [(PooledConnection, Address)],
    statement: &str,
    name: &str,
) -> Vec<Result<Option<BytesMut>, Error>> {
    let replies = participants.iter_mut().map(|(server, address)| async move {
        let prepared = format!("{statement} '{name}_{}'", address.shard);
        server.run_statement(&prepared).await
    });
    join_all(replies).await
}

/// The shard of the transaction that decides for the prepared transaction
/// `name`, and the query of how it ended, which has no row on another
/// cluster than the one it ran on.
fn deciding(name: &str) -> Option<(usize, String)> {
    let numbers = name.strip_prefix("pgcat_")?.split('_');
    let numbers: Vec<i64> = numbers.map(str::parse).collect::<Result<_, _>>().ok()?;
    let [shard, cluster, transaction, _participant] = numbers[..] else {
        return None;
    };
    let status = format!(
        "SELECT txid_status({transaction}) FROM pg_control_system() \
        WHERE system_identifier = {cluster}"
    );
    Some((usize::try_from(shard).ok()?, status))
}

/// The values of `query`'s rows on the primary of `shard`.
async fn rows(pool: &ConnectionPool, shard: usize, query: &str) -> Result<Vec<String>, Error> {
    pool.primary(shard).await?.rows(query).await
}

/// Ends the transactions left prepared on `shard` whose deciding
/// transactions ended.
async fn recover(pool: &ConnectionPool, shard: usize) -> Result<(), Error> {
    for name in rows(pool, shard, PREPARED).await? {
        let Some((decider, status)) = deciding(&name) else {
            continue;
        };
        // No answer of a shard that is down or gone, nor of a transaction
        // that is too old or not there yet.
        let status = rows(pool, decider, &status).await.unwrap_or_default();
        let end = match status.first().map(String::as_str) {
            Some("committed") => "COMMIT PREPARED",
            Some("aborted") => "ROLLBACK PREPARED",
            // Open still, or another cluster's since the shards changed.
            _ => continue,
        };

        let user = &pool.settings.user.username;
        info!(
            "[pool: {}][user: {}] shard {}: {} '{}'",
            pool.settings.db, user, shard, end, name
        );
        // The pgcat that prepared it may end it first.
        let prepared = format!("{end} '{name}'");
        pool.primary(shard).await?.query(&prepared).await?;
    }
    Ok(())
}

/// Starts the task that ends the prepared transactions left on the shards
/// of the pools with `two_phase_commit`: now, for those of a pgcat that
/// stopped, and every `RECOVERY_PERIOD` after.
pub fn start_recovery() {
    tokio::task::spawn(async {
        loop {
            let pools = get_all_pools().into_values();
            for pool in pools.filter(|pool| pool.settings.two_phase_commit) {
                for shard in 0..pool.shards() {
                    if let Err(err) = recover(&pool, shard).await {
                        warn!(
                            "[pool: {}][user: {}] shard {}: prepared transactions not ended: {:?}",
                            pool.settings.db, pool.settings.user.username, shard, err
                        );
                    }
                }
            }
            tokio::time::sleep(RECOVERY_PERIOD).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::messages::*;
    use crate::pool::connections::tests::{answering, options, pool};
    use bytes::BufMut;
    use parking_lot::Mutex;
    use std::sync::Arc;

    /// What three shards were asked by a `commit`, in order, with `failing`
    /// an error, and what the commit returned.
    async fn committed(failing: &'static str) -> (Vec<String>, bool) {
        let log = Arc::new(Mutex::new(Vec::new()));
        let mut writers = Vec::new();
        for shard in 0..3 {
            let log = log.clone();
            let server = answering(move |query| {
                let asked = format!("{shard}: {query}");
                let mut answer = match query {
                    DECIDING => {
                        let columns = vec![("cluster", DataType::Text), ("id", DataType::Text)];
                        let mut row = row_description(&columns);
                        row.put(data_row(&vec!["7".to_string(), "42".to_string()]));
                        row
                    }
                    _ if asked == failing => error_message("failed"),
                    _ => BytesMut::new(),
                };
                log.lock().push(asked);
                answer.put(command_complete("DONE"));
                answer.put(ready_for_query(false));
                answer.to_vec()
            });
            let address = Address { shard, ..server };
            let server = pool(address.clone(), options()).get().await.unwrap();
            writers.push((server, address));
        }

        let error = commit(&mut writers).await.unwrap();
        let mut log = log.lock().clone();
        // The first two shards are asked at once.
        log[1..3].sort();
        log[4..].sort();
        (log, error.is_some())
    }

    #[tokio::test]
    async fn the_last_shard_commits_once_the_others_prepared() {
        let (log, failed) = committed("").await;
        assert!(!failed);
        assert_eq!(
            log,
            [
                format!("2: {DECIDING}").as_str(),
                "0: PREPARE TRANSACTION 'pgcat_2_7_42_0'",
                "1: PREPARE TRANSACTION 'pgcat_2_7_42_1'",
                "2: COMMIT",
                "0: COMMIT PREPARED 'pgcat_2_7_42_0'",
                "1: COMMIT PREPARED 'pgcat_2_7_42_1'",
            ]
        );
    }

    #[tokio::test]
    async fn no_shard_commits_if_one_cannot_prepare() {
        let (log, failed) = committed("1: PREPARE TRANSACTION 'pgcat_2_7_42_1'").await;
        assert!(failed);
        assert_eq!(
            log[3..],
            [
                "2: ROLLBACK",
                "0: ROLLBACK PREPARED 'pgcat_2_7_42_0'",
                "1: ROLLBACK PREPARED 'pgcat_2_7_42_1'",
            ]
        );
    }

    #[tokio::test]
    async fn no_shard_commits_if_the_last_cannot() {
        let (log, failed) = committed("2: COMMIT").await;
        assert!(failed);
        assert_eq!(
            log[3..],
            [
                "2: COMMIT",
                "0: ROLLBACK PREPARED 'pgcat_2_7_42_0'",
                "1: ROLLBACK PREPARED 'pgcat_2_7_42_1'",
            ]
        );
    }

    #[test]
    fn a_prepared_transaction_names_the_one_that_decides() {
        let (shard, status) = deciding("pgcat_2_7714503157501145030_766_0").unwrap();
        assert_eq!(shard, 2);
        assert_eq!(
            status,
            "SELECT txid_status(766) FROM pg_control_system() \
            WHERE system_identifier = 7714503157501145030"
        );
        // A cluster made after 2038 has a negative identifier.
        assert!(deciding("pgcat_0_-5_766_1").is_some());
    }

    #[test]
    fn other_names_are_left_alone() {
        for name in [
            "pgcat_2_77_766",
            "pgcat_2_77_766_0_1",
            "pgcat_-2_77_766_0",
            "pgcat_2_77_766_0'; DROP TABLE t; --",
            "pgcat_2_77_x_0",
            "pgcat__77_766_0",
            "other_2_77_766_0",
        ] {
            assert_eq!(deciding(name), None, "{}", name);
        }
    }
}
