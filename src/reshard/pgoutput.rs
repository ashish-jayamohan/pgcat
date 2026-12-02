//! What a server sends on a replication connection that streams the changes
//! of a publication (`START_REPLICATION ... pgoutput`), and what it is told
//! back. See
//! <https://www.postgresql.org/docs/current/protocol-logicalrep-message-formats.html>.

use bytes::{BufMut, Bytes, BytesMut};

use crate::errors::Error;

/// A position in a server's WAL.
pub type Lsn = u64;

/// The body of one CopyData message of the stream.
#[derive(Debug, PartialEq)]
pub enum Frame {
    /// A piece of the WAL: one message about the publication's tables.
    Change(Message),
    /// The server's WAL ends at `end`. It wants a `status` now if `reply`.
    Keepalive { end: Lsn, reply: bool },
}

/// What the publication's tables went through, in the order it happened.
#[derive(Debug, PartialEq)]
pub enum Message {
    /// The changes of one transaction follow.
    Begin,
    /// They end here: the transaction committed, and the WAL after it
    /// starts at `end`.
    Commit {
        end: Lsn,
    },
    /// The table that the changes that follow call `Relation::id`.
    Relation(Relation),
    Insert {
        relation: u32,
        new: Row,
    },
    /// `old` is the row before: only if the columns that identify it
    /// changed, or the table's replica identity is FULL.
    Update {
        relation: u32,
        old: Option<Row>,
        new: Row,
    },
    Delete {
        relation: u32,
        old: Row,
    },
    Truncate {
        relations: Vec<u32>,
    },
    /// Nothing to apply: an origin or a type.
    Other,
}

#[derive(Debug, PartialEq, Clone)]
pub struct Relation {
    pub id: u32,
    pub schema: String,
    pub name: String,
    pub columns: Vec<Column>,
}

#[derive(Debug, PartialEq, Clone)]
pub struct Column {
    pub name: String,
    /// Whether it's one of the columns that identify a row: those of the
    /// table's replica identity.
    pub key: bool,
}

/// A value for each of the relation's columns. An old row that isn't whole
/// has `Null` for the columns that don't identify it.
pub type Row = Vec<Value>;

#[derive(Debug, PartialEq, Clone)]
pub enum Value {
    Null,
    /// A value stored out of line that the change left as it was: not sent.
    Unchanged,
    /// As the server writes it in the text format.
    Text(Bytes),
}

impl Frame {
    /// Reads the body of a CopyData message of the stream.
    pub fn parse(data: &[u8]) -> Result<Frame, Error> {
        let mut reader = Reader(data);
        let frame = match reader.u8()? {
            b'w' => {
                // Where the piece starts and ends in the WAL, the server's clock.
                reader.take(24)?;
                Frame::Change(reader.message()?)
            }
            b'k' => {
                let end = reader.u64()?;
                // The server's clock.
                reader.take(8)?;
                let reply = reader.u8()? != 0;
                Frame::Keepalive { end, reply }
            }
            kind => return Err(unexpected("frame", kind)),
        };
        match reader.0 {
            [] => Ok(frame),
            _ => Err(Error::ProtocolSyncError("long replication message".into())),
        }
    }
}

/// The CopyData message that tells the server every change up to `applied`
/// is on the new shards, so it can let go of the WAL before it. With
/// `reply`, the server answers with a keepalive at once.
pub fn status(applied: Lsn, reply: bool) -> BytesMut {
    let mut message = BytesMut::with_capacity(1 + 4 + 34);
    message.put_u8(b'd');
    message.put_i32(4 + 34);
    message.put_u8(b'r');
    // Written, flushed, applied.
    for _ in 0..3 {
        message.put_u64(applied);
    }
    message.put_i64(chrono::Utc::now().timestamp_micros() - POSTGRES_EPOCH);
    message.put_u8(reply as u8);
    message
}

/// 2000-01-01 UTC, where Postgres clocks start, in microseconds of Unix time.
const POSTGRES_EPOCH: i64 = 946_684_800_000_000;

/// What is left to read of a message. It reads integers in network byte
/// order, and fails instead of reading past the end.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], Error> {
        let (taken, left) = self.0.split_at_checked(len).ok_or_else(short)?;
        self.0 = left;
        Ok(taken)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], Error> {
        let (taken, left) = self.0.split_first_chunk().ok_or_else(short)?;
        self.0 = left;
        Ok(*taken)
    }

    fn u8(&mut self) -> Result<u8, Error> {
        Ok(u8::from_be_bytes(self.array()?))
    }

    fn u16(&mut self) -> Result<u16, Error> {
        Ok(u16::from_be_bytes(self.array()?))
    }

    fn u32(&mut self) -> Result<u32, Error> {
        Ok(u32::from_be_bytes(self.array()?))
    }

    fn u64(&mut self) -> Result<u64, Error> {
        Ok(u64::from_be_bytes(self.array()?))
    }

    /// A name: it ends with a zero byte.
    fn name(&mut self) -> Result<String, Error> {
        let len = self
            .0
            .iter()
            .position(|&byte| byte == 0)
            .ok_or_else(short)?;
        let name = String::from_utf8_lossy(self.take(len)?).into_owned();
        self.take(1)?;
        Ok(name)
    }

    /// A row of one of `kinds`: `N`ew, `O`ld, or the `K`ey of the old one.
    fn row(&mut self, kinds: &[u8]) -> Result<Row, Error> {
        let kind = self.u8()?;
        if !kinds.contains(&kind) {
            return Err(unexpected("row", kind));
        }
        (0..self.u16()?)
            .map(|_| match self.u8()? {
                b'n' => Ok(Value::Null),
                b'u' => Ok(Value::Unchanged),
                b't' => {
                    let len = self.u32()? as usize;
                    Ok(Value::Text(Bytes::copy_from_slice(self.take(len)?)))
                }
                kind => Err(unexpected("value", kind)),
            })
            .collect()
    }

    fn message(&mut self) -> Result<Message, Error> {
        Ok(match self.u8()? {
            b'B' => {
                // Where the transaction ends, when it committed, its id.
                self.take(8 + 8 + 4)?;
                Message::Begin
            }
            b'C' => {
                // Flags, where the commit starts.
                self.take(1 + 8)?;
                let end = self.u64()?;
                // When it committed.
                self.take(8)?;
                Message::Commit { end }
            }
            b'R' => {
                let id = self.u32()?;
                let schema = self.name()?;
                let name = self.name()?;
                // The replica identity: the columns say it too.
                self.take(1)?;
                let columns = (0..self.u16()?)
                    .map(|_| {
                        let key = self.u8()? & 1 == 1;
                        let name = self.name()?;
                        // The type and its modifier.
                        self.take(4 + 4)?;
                        Ok(Column { name, key })
                    })
                    .collect::<Result<_, Error>>()?;
                Message::Relation(Relation {
                    id,
                    schema,
                    name,
                    columns,
                })
            }
            b'I' => Message::Insert {
                relation: self.u32()?,
                new: self.row(b"N")?,
            },
            b'U' => Message::Update {
                relation: self.u32()?,
                old: match self.0.first() {
                    Some(b'N') => None,
                    _ => Some(self.row(b"KO")?),
                },
                new: self.row(b"N")?,
            },
            b'D' => Message::Delete {
                relation: self.u32()?,
                old: self.row(b"KO")?,
            },
            b'T' => {
                let relations = self.u32()?;
                // CASCADE, RESTART IDENTITY.
                self.take(1)?;
                Message::Truncate {
                    relations: (0..relations)
                        .map(|_| self.u32())
                        .collect::<Result<_, _>>()?,
                }
            }
            // An origin or a type, whatever it holds.
            _ => {
                self.0 = &[];
                Message::Other
            }
        })
    }
}

fn short() -> Error {
    Error::ProtocolSyncError("short replication message".into())
}

fn unexpected(what: &str, kind: u8) -> Error {
    Error::ProtocolSyncError(format!(
        "unexpected {what} '{}' in a replication message",
        kind.escape_ascii()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    // What a Postgres 14 sent for a publication of these tables:
    //
    //   orders (id bigint PRIMARY KEY, tenant_id int, note text)
    //   events (tenant_id int, seq int, body text, PRIMARY KEY (tenant_id, seq))
    //   audits (id int, what text), REPLICA IDENTITY FULL
    //   docs (id int PRIMARY KEY, title text, body text STORAGE EXTERNAL)
    //
    // The first three are whole frames, read from a replication connection.
    // The others are messages, as pg_logical_slot_get_binary_changes gives
    // them: `change` frames them.
    const KEEPALIVE: &str = "6b00000000018907f80003049fb5fc68d700";
    const INSERT_FRAME: &str = "7700000000018907f800000000018907f80003049fb5fc697e\
        49000040744e0003740000000135740000000139740000000477697265";
    const COMMIT_FRAME: &str = "77000000000189091000000000018909100003049fb5fc6982\
        430000000000018908e000000000018909100003049fb4486090";

    const BEGIN: &str = "4200000000018882100003049fa970ba15000002fd";
    const ORDERS: &str = "52000040747075626c6963006f7264657273006400030169640000000014ffffffff\
        0074656e616e745f69640000000017ffffffff006e6f74650000000019ffffffff";
    const EVENTS: &str = "520000407b7075626c6963006576656e7473006400030174656e616e745f6964\
        0000000017ffffffff017365710000000017ffffffff00626f64790000000019ffffffff";
    const AUDITS: &str = "52000040827075626c696300617564697473006600020169640000000017ffffffff\
        01776861740000000019ffffffff";
    // INSERT INTO orders VALUES (1, 7, NULL)
    const INSERT: &str = "49000040744e00037400000001317400000001376e";
    // UPDATE orders SET note = 'paid' WHERE id = 1
    const UPDATE: &str = "55000040744e0003740000000131740000000137740000000470616964";
    // UPDATE orders SET id = 2 WHERE id = 1
    const UPDATE_OF_KEY: &str = "55000040744b00037400000001316e6e\
        4e0003740000000132740000000137740000000470616964";
    // DELETE FROM orders WHERE id = 2
    const DELETE: &str = "44000040744b00037400000001326e6e";
    // UPDATE audits SET what = 'b', on the row (1, 'a')
    const UPDATE_OF_FULL: &str =
        "55000040824f00027400000001317400000001614e0002740000000131740000000162";
    // DELETE FROM audits
    const DELETE_OF_FULL: &str = "44000040824f0002740000000131740000000162";
    // UPDATE docs SET title = 'new' WHERE id = 1, its body 3000 bytes long
    const UPDATE_BESIDE_TOAST: &str = "55000040874e000374000000013174000000036e657775";
    // TRUNCATE orders, events
    const TRUNCATE: &str = "540000000200000040740000407b";
    // A transaction replayed from the origin dec_origin.
    const ORIGIN: &str = "4f00000000000000006465635f6f726967696e00";
    // The enum of a column.
    const TYPE: &str = "59000040997075626c6963006d6f6f6400";

    const ORDERS_ID: u32 = 0x4074;
    const EVENTS_ID: u32 = 0x407b;
    const AUDITS_ID: u32 = 0x4082;

    fn bytes(hex: &str) -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
            .collect()
    }

    fn frame(message: &str) -> Vec<u8> {
        [&[b'w'][..], &[0; 24], &bytes(message)].concat()
    }

    fn change(message: &str) -> Message {
        match Frame::parse(&frame(message)) {
            Ok(Frame::Change(message)) => message,
            other => panic!("not a change: {other:?}"),
        }
    }

    fn text(value: &'static str) -> Value {
        Value::Text(Bytes::from(value))
    }

    fn columns(columns: &[(&str, bool)]) -> Vec<Column> {
        columns
            .iter()
            .map(|&(name, key)| Column {
                name: name.into(),
                key,
            })
            .collect()
    }

    #[test]
    fn a_keepalive_says_where_the_wal_ends() {
        assert_eq!(
            Frame::parse(&bytes(KEEPALIVE)).unwrap(),
            Frame::Keepalive {
                end: 0x18907f8,
                reply: false
            }
        );
    }

    #[test]
    fn a_keepalive_can_ask_for_a_status() {
        let mut keepalive = bytes(KEEPALIVE);
        *keepalive.last_mut().unwrap() = 1;
        assert_eq!(
            Frame::parse(&keepalive).unwrap(),
            Frame::Keepalive {
                end: 0x18907f8,
                reply: true
            }
        );
    }

    #[test]
    fn a_piece_of_wal_is_a_change() {
        assert_eq!(
            Frame::parse(&bytes(INSERT_FRAME)).unwrap(),
            Frame::Change(Message::Insert {
                relation: ORDERS_ID,
                new: vec![text("5"), text("9"), text("wire")],
            })
        );
    }

    #[test]
    fn a_commit_says_where_the_wal_goes_on() {
        assert_eq!(change(BEGIN), Message::Begin);
        assert_eq!(
            Frame::parse(&bytes(COMMIT_FRAME)).unwrap(),
            Frame::Change(Message::Commit { end: 0x1890910 })
        );
    }

    #[test]
    fn a_relation_names_its_table_and_the_columns_of_its_key() {
        assert_eq!(
            change(ORDERS),
            Message::Relation(Relation {
                id: ORDERS_ID,
                schema: "public".into(),
                name: "orders".into(),
                columns: columns(&[("id", true), ("tenant_id", false), ("note", false)]),
            })
        );
    }

    #[test]
    fn a_composite_key_is_each_of_its_columns() {
        assert_eq!(
            change(EVENTS),
            Message::Relation(Relation {
                id: EVENTS_ID,
                schema: "public".into(),
                name: "events".into(),
                columns: columns(&[("tenant_id", true), ("seq", true), ("body", false)]),
            })
        );
    }

    #[test]
    fn every_column_is_the_key_of_a_replica_identity_full_table() {
        assert_eq!(
            change(AUDITS),
            Message::Relation(Relation {
                id: AUDITS_ID,
                schema: "public".into(),
                name: "audits".into(),
                columns: columns(&[("id", true), ("what", true)]),
            })
        );
    }

    #[test]
    fn an_insert_has_the_new_row_with_its_nulls() {
        assert_eq!(
            change(INSERT),
            Message::Insert {
                relation: ORDERS_ID,
                new: vec![text("1"), text("7"), Value::Null],
            }
        );
    }

    #[test]
    fn an_update_that_keeps_the_key_has_no_old_row() {
        assert_eq!(
            change(UPDATE),
            Message::Update {
                relation: ORDERS_ID,
                old: None,
                new: vec![text("1"), text("7"), text("paid")],
            }
        );
    }

    #[test]
    fn an_update_of_the_key_has_the_old_key() {
        assert_eq!(
            change(UPDATE_OF_KEY),
            Message::Update {
                relation: ORDERS_ID,
                old: Some(vec![text("1"), Value::Null, Value::Null]),
                new: vec![text("2"), text("7"), text("paid")],
            }
        );
    }

    #[test]
    fn an_update_of_a_replica_identity_full_table_has_the_whole_old_row() {
        assert_eq!(
            change(UPDATE_OF_FULL),
            Message::Update {
                relation: AUDITS_ID,
                old: Some(vec![text("1"), text("a")]),
                new: vec![text("1"), text("b")],
            }
        );
    }

    #[test]
    fn a_delete_has_the_old_key() {
        assert_eq!(
            change(DELETE),
            Message::Delete {
                relation: ORDERS_ID,
                old: vec![text("2"), Value::Null, Value::Null],
            }
        );
    }

    #[test]
    fn a_delete_from_a_replica_identity_full_table_has_the_whole_old_row() {
        assert_eq!(
            change(DELETE_OF_FULL),
            Message::Delete {
                relation: AUDITS_ID,
                old: vec![text("1"), text("b")],
            }
        );
    }

    #[test]
    fn a_toast_value_the_update_left_alone_is_unchanged() {
        assert_eq!(
            change(UPDATE_BESIDE_TOAST),
            Message::Update {
                relation: 0x4087,
                old: None,
                new: vec![text("1"), text("new"), Value::Unchanged],
            }
        );
    }

    #[test]
    fn a_truncate_lists_its_relations() {
        assert_eq!(
            change(TRUNCATE),
            Message::Truncate {
                relations: vec![ORDERS_ID, EVENTS_ID],
            }
        );
    }

    #[test]
    fn an_origin_or_a_type_is_nothing_to_apply() {
        assert_eq!(change(ORIGIN), Message::Other);
        assert_eq!(change(TYPE), Message::Other);
    }

    #[test]
    fn a_message_cut_short_anywhere_is_an_error() {
        let frames = [
            BEGIN,
            ORDERS,
            EVENTS,
            AUDITS,
            INSERT,
            UPDATE,
            UPDATE_OF_KEY,
            DELETE,
            UPDATE_OF_FULL,
            DELETE_OF_FULL,
            UPDATE_BESIDE_TOAST,
            TRUNCATE,
        ]
        .map(frame)
        .into_iter()
        .chain([KEEPALIVE, INSERT_FRAME, COMMIT_FRAME].map(bytes));

        for frame in frames {
            assert!(Frame::parse(&frame).is_ok());
            for len in 0..frame.len() {
                assert!(
                    Frame::parse(&frame[..len]).is_err(),
                    "{len} bytes of {frame:?}"
                );
            }
        }
    }

    #[test]
    fn bytes_after_a_message_are_an_error() {
        for frame in [frame(INSERT), frame(TRUNCATE), bytes(KEEPALIVE)] {
            assert!(Frame::parse(&[&frame[..], &[0]].concat()).is_err());
        }
    }

    #[test]
    fn a_binary_value_is_an_error() {
        // The INSERT, its last column the 4 bytes of an int in binary.
        let insert = "49000040744e00037400000001317400000001376200000004000000ff";
        assert!(Frame::parse(&frame(insert)).is_err());
    }

    #[test]
    fn an_unknown_frame_or_row_is_an_error() {
        assert!(Frame::parse(b"x").is_err());
        // An insert of an old row, a delete of a new one.
        assert!(Frame::parse(&frame(&INSERT.replace("4e", "4f"))).is_err());
        assert!(Frame::parse(&frame(&DELETE.replace("4b", "4e"))).is_err());
    }

    #[test]
    fn a_status_says_the_wal_is_written_flushed_and_applied_up_to_one_position() {
        let clock = || chrono::Utc::now().timestamp_micros() - POSTGRES_EPOCH;
        let before = clock();
        let status = status(0x1890910, true);

        assert_eq!(
            status[..30],
            bytes("640000002672000000000189091000000000018909100000000001890910")[..]
        );
        let sent = i64::from_be_bytes(status[30..38].try_into().unwrap());
        assert!((before..=clock()).contains(&sent));
        assert_eq!(status[38..], [1]);
        assert_eq!(super::status(1, false)[38..], [0]);
    }

    #[test]
    fn postgres_clocks_start_in_2000() {
        let start = chrono::DateTime::parse_from_rfc3339("2000-01-01T00:00:00Z").unwrap();
        assert_eq!(start.timestamp_micros(), POSTGRES_EPOCH);
    }
}
