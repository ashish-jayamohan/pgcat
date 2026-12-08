//! One source shard of a resharding: its rows as of a snapshot, then every
//! change made since, each sent to the new shard of its sharding key.

use std::convert::Infallible;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use bytes::BytesMut;
use futures::future::try_join_all;

use crate::config::Role;
use crate::errors::Error;
use crate::messages::{copy_done, simple_query, split_messages, PgErrorMsg};
use crate::pool::ConnectionPool;
use crate::server::Server;

use super::apply::{columns, name, no_key, refused, Changes, NewShards};
use super::pgoutput::{status, Column, Frame, Message, Relation};
use super::{slot, Progress, PUBLICATION};

/// How long the source may send nothing before it's asked where its WAL
/// ends: an idle source says so only now and then, and the new shards are
/// as far as it is.
const IDLE: Duration = Duration::from_millis(100);

/// How much SQL the transactions applied as one may be: it bounds the
/// memory they take, and how long the source waits to hear of them.
const GROUP: usize = 1024 * 1024;

/// Values are written the same whatever the source's settings, as `pg_dump`
/// has them, for the new shards to read them whatever theirs.
const PORTABLE: &str =
    "SET datestyle = ISO; SET intervalstyle = postgres; SET extra_float_digits = 3";

/// Starts each transaction that writes moved rows on a new shard, when the
/// resharding's user may set it: the rows are written as a subscription
/// writes them, so only `ENABLE REPLICA` and `ENABLE ALWAYS` triggers fire,
/// and foreign keys aren't checked again. It's local to the transaction: a
/// connection the pool gives a client next has the role it had.
pub const REPLICA: &str = "SET LOCAL session_replication_role = replica";

/// The columns of each table, in order, that aren't dropped or generated:
/// the table's oid, schema and name, the column's name, and whether it's
/// one of those that identify a row, which are those of the table's replica
/// identity. A partitioned table is the tables of its partitions.
const COLUMNS: &str = "SELECT c.oid, n.nspname, c.relname, a.attname, \
    coalesce(c.relreplident = 'f' OR a.attnum = ANY (i.indkey), false) \
    FROM pg_catalog.pg_class c \
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
    JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid \
    AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = '' \
    LEFT JOIN pg_catalog.pg_index i ON i.indrelid = c.oid \
    AND (c.relreplident = 'd' AND i.indisprimary OR c.relreplident = 'i' AND i.indisreplident) \
    WHERE c.relkind = 'r' AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema' \
    ORDER BY c.oid, a.attnum";

/// Moves the rows of `source`'s shard `shard` to `target`, the pool of the
/// new shards, and keeps them in step, saying how far it is in `progress`.
/// The rows are written there in `replica` role: see `REPLICA`. It returns
/// only when it can't go on, with why.
///
/// Dropped at any point, it leaves nothing that holds the source's WAL: its
/// replication slot is temporary, and goes with its connection. It leaves
/// the publication.
pub async fn replicate(
    source: &ConnectionPool,
    target: &ConnectionPool,
    shard: usize,
    progress: &Progress,
    replica: bool,
) -> Error {
    let Err(err) = follow(source, target, shard, progress, replica).await;
    err
}

async fn follow(
    source: &ConnectionPool,
    target: &ConnectionPool,
    shard: usize,
    progress: &Progress,
    replica: bool,
) -> Result<Infallible, Error> {
    let settings = &source.settings;
    let key = settings.automatic_sharding_key.as_ref();
    let key = key.ok_or_else(|| Error::Reshard("the pool has no automatic_sharding_key".into()))?;
    let shards = NewShards::new(
        target.shards(),
        target.settings.sharding_function.clone(),
        target.settings.sharding_key_type,
        key,
    );

    let mut servers = (0..source.servers(shard)).map(|server| source.address(shard, server));
    let primary = servers.find(|address| address.role == Role::Primary);
    let primary = primary.ok_or(Error::InvalidShardId(shard))?;
    let mut source = Server::replication(primary, &settings.user, source.auth_hash.clone()).await?;
    run(&mut source, PORTABLE).await?;

    // An omnisharded table is the same on every source shard: the first
    // one moves it.
    let mut tables = tables(&source.rows(COLUMNS).await?);
    tables.retain(|table| shard == 0 || shards.key(table).is_some());
    // Publishing such a table fails its updates and deletes on the source.
    if let Some(table) = tables
        .iter()
        .find(|table| !table.columns.iter().any(|c| c.key))
    {
        return Err(refused(table, "no primary key or replica identity"));
    }

    // Published before the slot is made, for the slot to see it. A TRUNCATE
    // is published as well: it ends the move, where the new shards would
    // silently keep the rows.
    let add = |table| format!("ALTER PUBLICATION {PUBLICATION} ADD TABLE {};", name(table));
    let publish = format!(
        "DROP PUBLICATION IF EXISTS {PUBLICATION}; CREATE PUBLICATION {PUBLICATION}; {}",
        tables.iter().map(add).collect::<String>()
    );
    run(&mut source, &publish).await?;

    // The transaction sees the rows as they are where the slot's changes
    // start: no change is in both, and none in neither. It's read only:
    // Postgres 16 and later make the slot in no other. The source makes
    // the slot once every transaction open on it has ended.
    let slot = slot(&settings.db, shard);
    let begin = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY";
    run(&mut source, begin).await?;
    let create = format!("CREATE_REPLICATION_SLOT {slot} TEMPORARY LOGICAL pgoutput USE_SNAPSHOT");
    run(&mut source, &create).await?;
    for table in &tables {
        copy(&mut source, target, &shards, table, progress, replica).await?;
    }
    run(&mut source, "COMMIT").await?;

    // The changes start where the slot does, which is past `0/0`.
    let stream = format!(
        "START_REPLICATION SLOT {slot} LOGICAL 0/0 (proto_version '1', publication_names '{PUBLICATION}')"
    );
    source.send(&simple_query(&stream)).await?;
    progress.streaming.store(true, Relaxed);

    // `read` is where the source's changes are read to, at the end of a
    // whole transaction; `applied`, how far of that the new shards have.
    let (mut read, mut applied) = (0, 0);
    let mut changes = Changes::new(shards);
    let mut in_transaction = false;
    loop {
        // Transactions read and not applied wait for those already here
        // behind them, to be applied as one: one round trip, and one flush
        // of each new shard's WAL, for them all.
        let whole = read > applied && !in_transaction;
        let message = match whole {
            true if changes.size() >= GROUP => None,
            true => source.read(Duration::ZERO).await?,
            false => source.read(IDLE).await?,
        };
        let Some(message) = message else {
            if whole {
                commit(target, changes.take(), replica).await?;
                applied = read;
                progress.applied.store(applied, Relaxed);
            }
            // The source lets go of the WAL before what it's told is
            // applied. With nothing to apply, it's asked where its WAL ends.
            source.send(&status(applied, !whole)).await?;
            continue;
        };
        let frame = match message[0] {
            b'd' => Frame::parse(&message[5..])?,
            b'E' => return Err(refusal(&message)),
            _ => continue,
        };
        match frame {
            // Its WAL may end past the transaction it's sending.
            Frame::Keepalive { end, reply } => {
                if !in_transaction {
                    read = read.max(end);
                }
                if reply {
                    source.send(&status(applied, false)).await?;
                }
            }
            Frame::Change(Message::Begin) => in_transaction = true,
            Frame::Change(Message::Commit { end }) => (read, in_transaction) = (end, false),
            Frame::Change(change) => changes.read(change)?,
        }
    }
}

/// Copies a table as the source's transaction sees it: each row to the new
/// shards that hold it, as it comes.
async fn copy(
    source: &mut Server,
    target: &ConnectionPool,
    shards: &NewShards,
    table: &Relation,
    progress: &Progress,
    replica: bool,
) -> Result<(), Error> {
    let copy = format!("COPY {} ({})", name(table), columns(table));
    let mut servers = Vec::new();
    for shard in 0..target.shards() {
        let mut server = target.primary(shard).await?;
        // A connection dropped before the COMMIT is in a transaction: the
        // pool closes it, and the role goes with it.
        if replica {
            run(&mut server, &format!("BEGIN; {REPLICA}")).await?;
        }
        run(&mut server, &format!("{copy} FROM STDIN")).await?;
        servers.push(server);
    }

    let key = shards.key(table);
    let mut rows = vec![BytesMut::new(); servers.len()];
    source
        .send(&simple_query(&format!("{copy} TO STDOUT")))
        .await?;
    loop {
        // The source sends each row as one message.
        for message in split_messages(&source.recv(None).await?)? {
            match message[0] {
                b'd' => {
                    let to = shards.of(key, |column| copied(&message[5..], column));
                    for rows in &mut rows[to.ok_or_else(|| no_key(table))?] {
                        rows.extend_from_slice(&message);
                    }
                    progress.copied.fetch_add(1, Relaxed);
                }
                b'E' => return Err(refusal(&message)),
                _ => (),
            }
        }
        for (server, rows) in servers.iter_mut().zip(&mut rows) {
            server.send(rows).await?;
            rows.clear();
        }
        if !source.is_data_available() {
            break;
        }
    }

    for server in &mut servers {
        server.send(&copy_done()).await?;
        if let Some(error) = server.reply().await? {
            return Err(refusal(&error));
        }
        if replica {
            run(server, "COMMIT").await?;
        }
    }
    Ok(())
}

/// Makes the changes of the source's transactions: each new shard runs its
/// statements as one transaction, in `replica` role first if `replica`.
async fn commit(
    target: &ConnectionPool,
    statements: Vec<String>,
    replica: bool,
) -> Result<(), Error> {
    let changed = statements.iter().enumerate();
    let changed = changed.filter(|(_, statements)| !statements.is_empty());
    let committed = changed.map(|(shard, statements)| async move {
        let statements = match replica {
            true => format!("{REPLICA};\n{statements}"),
            false => statements.clone(),
        };
        run(&mut *target.primary(shard).await?, &statements).await
    });
    try_join_all(committed).await?;
    Ok(())
}

/// Runs a statement of the move: `Err` is why the server refuses it.
async fn run(server: &mut Server, statement: &str) -> Result<(), Error> {
    match server.run_statement(statement).await? {
        Some(error) => Err(refusal(&error)),
        None => Ok(()),
    }
}

/// What a server's ErrorResponse says.
fn refusal(error: &[u8]) -> Error {
    match PgErrorMsg::parse(&error[5..]) {
        Ok(error) => Error::Reshard(error.message),
        Err(err) => err,
    }
}

/// The tables in the values of `COLUMNS`'s reply.
fn tables(values: &[String]) -> Vec<Relation> {
    let mut tables: Vec<Relation> = Vec::new();
    for [id, schema, name, column, key] in values.as_chunks().0 {
        let id = id.parse().unwrap_or_default();
        if tables.last().map(|table| table.id) != Some(id) {
            tables.push(Relation {
                id,
                schema: schema.clone(),
                name: name.clone(),
                columns: Vec::new(),
            });
        }
        let table = tables.last_mut().expect("just pushed");
        table.columns.push(Column {
            name: column.clone(),
            key: key == "t",
        });
    }
    tables
}

/// The value of a column in a row of a COPY's data, in the text format, if
/// it's written as it is: not NULL, nor with an escape.
fn copied(row: &[u8], column: usize) -> Option<&[u8]> {
    let row = row.strip_suffix(b"\n").unwrap_or(row);
    let value = row.split(|byte| *byte == b'\t').nth(column)?;
    (!value.contains(&b'\\')).then_some(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tables_are_their_columns_in_order() {
        let values = [
            ["16385", "public", "orders", "id", "t"],
            ["16385", "public", "orders", "tenant_id", "f"],
            ["16390", "audit", "orders", "line", "f"],
        ];
        let values: Vec<String> = values.iter().flatten().map(|v| v.to_string()).collect();
        let tables = tables(&values);

        let names: Vec<String> = tables.iter().map(name).collect();
        assert_eq!(names, ["\"public\".\"orders\"", "\"audit\".\"orders\""]);
        assert_eq!(tables[0].id, 16385);
        assert_eq!(columns(&tables[0]), "\"id\", \"tenant_id\"");
        assert_eq!(columns(&tables[1]), "\"line\"");
        let keys =
            |table: &Relation| -> Vec<bool> { table.columns.iter().map(|c| c.key).collect() };
        assert_eq!(keys(&tables[0]), [true, false]);
        assert_eq!(keys(&tables[1]), [false]);
    }

    #[test]
    fn a_copied_value_is_read_as_its_written() {
        let row = b"7\tacme\t\\N\ta\\tb\t\n";
        assert_eq!(copied(row, 0), Some(&b"7"[..]));
        assert_eq!(copied(row, 1), Some(&b"acme"[..]));
        // NULL, and a value with a tab in it.
        assert_eq!(copied(row, 2), None);
        assert_eq!(copied(row, 3), None);
        assert_eq!(copied(row, 4), Some(&b""[..]));
        assert_eq!(copied(row, 5), None);
        assert_eq!(copied(b"7\t8\n", 1), Some(&b"8"[..]));
    }
}
