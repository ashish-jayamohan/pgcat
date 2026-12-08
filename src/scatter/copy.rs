//! The rows of a COPY FROM STDIN, told apart as the client sends its data,
//! for each to go to the shard of its sharding key (`Plan::Copy`).
//!
//! The client's CopyData messages may end anywhere in a row. [`Rows`]
//! reads the data byte by byte, keeping track of quotes and escapes, and
//! adds each whole row to the data of its key's shard, and the header row
//! to every shard's. `Client::copy_in` (under `src/client/`) sends each shard
//! its data. A row whose key pgcat can't read, a carriage return without a
//! newline after it, or a row longer than `scatter_memory_limit` fails the
//! COPY.

use std::mem;

use bytes::{BufMut, BytesMut};

use crate::plugins::{LIMIT_EXCEEDED, UNSUPPORTED};
use crate::sql::{ast, Statement};

/// Why pgcat fails a COPY: an SQLSTATE and what the client is told.
pub type Failure = (&'static str, &'static str);
const NO_KEY: Failure = (UNSUPPORTED, "a row has no sharding key that says its shard");
const LONE_RETURN: Failure = (
    UNSUPPORTED,
    "a row has a carriage return that no newline follows",
);
const TOO_LONG: Failure = (
    LIMIT_EXCEEDED,
    "a row is longer than scatter_memory_limit allows",
);

/// The rows of a COPY's data, which comes in pieces that end anywhere.
pub struct Rows {
    /// Which value of a row is the sharding key.
    key: usize,
    /// The byte between two values.
    delimiter: u8,
    /// The byte around a value that may span lines, in the CSV format.
    quote: Option<u8>,
    /// The byte that makes the byte after it stand for itself.
    escape: u8,
    /// Whether the next row is the header, which every shard skips.
    header: bool,
    /// The row read so far, and where its last byte left the reader.
    row: BytesMut,
    at: At,
    /// How many bytes a row has at most.
    limit: usize,
}

/// Where a byte of a row leaves its reader.
#[derive(Default)]
struct At {
    quoted: bool,
    escaped: bool,
    /// After a carriage return that ends the row, if a newline follows.
    returned: bool,
}

impl At {
    /// Reads a byte, and says whether it is bare: neither escaped nor in
    /// quotes, nor a quote or the escape itself. A bare newline ends the
    /// row, and a bare delimiter a value.
    fn bare(&mut self, byte: u8, quote: Option<u8>, escape: u8) -> bool {
        if mem::take(&mut self.escaped) {
            return false;
        }
        // A quote begins or ends quotes. Two quotes in quotes are a quote
        // of the value: the first ends the quotes, the second begins them.
        if Some(byte) == quote {
            self.quoted = !self.quoted;
            return false;
        }
        // In the CSV format, only a byte in quotes is escaped; in the text
        // format, any byte is.
        self.escaped = byte == escape && (quote.is_none() || self.quoted);
        !self.escaped && !self.quoted
    }
}

impl Rows {
    /// The rows of the data this COPY reads from the client, in the text or
    /// the CSV format. `None` if pgcat can't tell them apart, or the shard
    /// of each: the COPY isn't FROM STDIN, its column list doesn't name the
    /// `key` column, or it has an option that isn't FORMAT text or csv,
    /// HEADER (true), or a DELIMITER, QUOTE or ESCAPE of one byte. A row of
    /// more than `limit` bytes fails it.
    pub fn of(copy: &ast::CopyStmt, key: &str, limit: usize) -> Option<Rows> {
        if !copy.is_from || copy.is_program || !copy.filename.is_empty() {
            return None;
        }
        let named = |column: &ast::Node| match &column.node {
            Some(Statement::String(name)) => name.sval.to_lowercase() == key,
            _ => false,
        };
        let key = copy.attlist.iter().position(named)?;

        let (mut csv, mut header) = (false, false);
        let (mut delimiter, mut quote, mut escape) = (None, None, None);
        for option in &copy.options {
            let Some(Statement::DefElem(option)) = &option.node else {
                return None;
            };
            let value = match option.arg.as_ref().and_then(|arg| arg.node.as_ref()) {
                None => "true",
                Some(Statement::Boolean(value)) if value.boolval => "true",
                Some(Statement::String(value)) => value.sval.as_str(),
                _ => return None,
            };
            match (option.defname.as_str(), value.as_bytes()) {
                ("format", b"text") => (),
                ("format", b"csv") => csv = true,
                ("header", b"true") => header = true,
                ("delimiter", [byte]) => delimiter = Some(*byte),
                ("quote", [byte]) => quote = Some(*byte),
                ("escape", [byte]) => escape = Some(*byte),
                _ => return None,
            }
        }

        let quote = csv.then_some(quote.unwrap_or(b'"'));
        Some(Rows {
            key,
            delimiter: delimiter.unwrap_or(if csv { b',' } else { b'\t' }),
            quote,
            escape: quote.map_or(b'\\', |quote| escape.unwrap_or(quote)),
            header,
            row: BytesMut::new(),
            at: At::default(),
            limit,
        })
    }

    /// Reads more of the data. Each row that ends in it is added to the data
    /// of the shard `shard_of` its key, or of every shard for the header.
    /// `Err` is why the COPY fails.
    pub fn read(
        &mut self,
        data: &[u8],
        shard_of: impl Fn(&[u8]) -> Option<usize>,
        shards: &mut [BytesMut],
    ) -> Result<(), Failure> {
        for &byte in data {
            // Postgres may end the row at the carriage return, and pgcat
            // ends rows only at a newline.
            if mem::take(&mut self.at.returned) && byte != b'\n' {
                return Err(LONE_RETURN);
            }
            self.row.put_u8(byte);
            if self.row.len() > self.limit {
                return Err(TOO_LONG);
            }
            let bare = self.at.bare(byte, self.quote, self.escape);
            self.at.returned = bare && byte == b'\r';
            if bare && byte == b'\n' {
                self.end(&shard_of, shards)?;
            }
        }
        Ok(())
    }

    /// Ends the row read so far, as the end of the data does: the last row
    /// may have no newline.
    pub fn end(
        &mut self,
        shard_of: impl Fn(&[u8]) -> Option<usize>,
        shards: &mut [BytesMut],
    ) -> Result<(), Failure> {
        let row = self.row.split();
        self.at = At::default();
        if row.is_empty() {
            return Ok(());
        }
        if mem::take(&mut self.header) {
            shards.iter_mut().for_each(|shard| shard.put(&row[..]));
            return Ok(());
        }
        let shard = self.key(&row).and_then(shard_of);
        let shard = shard.and_then(|shard| shards.get_mut(shard));
        shard.ok_or(NO_KEY)?.put(&row[..]);
        Ok(())
    }

    /// A row's sharding key, as it's written. `None` if it's NULL, or is
    /// written with an escape or a quote in it, which pgcat doesn't read.
    fn key<'a>(&self, row: &'a [u8]) -> Option<&'a [u8]> {
        let row = row.strip_suffix(b"\n").unwrap_or(row);
        let row = row.strip_suffix(b"\r").unwrap_or(row);
        let mut at = At::default();
        let ends = |byte: &u8| at.bare(*byte, self.quote, self.escape) && *byte == self.delimiter;
        let value = row.split(ends).nth(self.key)?;

        let value = match self.quote {
            Some(quote) if value.len() > 1 && value[0] == quote => {
                value[1..].strip_suffix(&[quote])?
            }
            // In the CSV format, an empty value without quotes is NULL.
            Some(_) if value.is_empty() => return None,
            _ => value,
        };
        let special = |byte: &u8| Some(*byte) == self.quote || *byte == self.escape;
        (!value.iter().any(special)).then_some(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql;

    /// The rows of a COPY's data on each of three shards: a key's shard is
    /// its first digit, so `2a` is on shard 2. The data comes in pieces of
    /// `piece` bytes.
    fn split(copy: &str, data: &str, piece: usize) -> Result<[String; 3], Failure> {
        let ast = sql::parse(copy).unwrap();
        let Statement::CopyStmt(copy) = &ast[0] else {
            panic!("{copy}");
        };
        let mut rows = Rows::of(copy, "id", 40).unwrap();
        let shard_of = |key: &[u8]| {
            char::from(*key.first()?)
                .to_digit(10)
                .map(|key| key as usize)
        };
        let mut shards = [BytesMut::new(), BytesMut::new(), BytesMut::new()];
        for piece in data.as_bytes().chunks(piece) {
            rows.read(piece, shard_of, &mut shards)?;
        }
        rows.end(shard_of, &mut shards)?;
        Ok(shards.map(|shard| String::from_utf8(shard.to_vec()).unwrap()))
    }

    /// The same, whatever the size of the pieces.
    fn split_any(copy: &str, data: &str) -> Result<[String; 3], Failure> {
        let whole = split(copy, data, data.len().max(1));
        for piece in 1..4 {
            assert_eq!(
                split(copy, data, piece),
                whole,
                "{copy}: {data:?} by {piece}"
            );
        }
        whole
    }

    #[test]
    fn rows_of_text_go_to_the_shard_of_their_key() {
        let copy = "COPY data (value, id) FROM STDIN";
        let on = |shards: [&str; 3]| Ok(shards.map(String::from));
        assert_eq!(
            split_any(copy, "a\t0\nb\t1\nc\t2\nd\t0\n"),
            on(["a\t0\nd\t0\n", "b\t1\n", "c\t2\n"])
        );
        // The last row may end without a newline, and a row with `\r\n`.
        assert_eq!(
            split_any(copy, "a\t1\r\nb\t2"),
            on(["", "a\t1\r\n", "b\t2"])
        );
        assert_eq!(split_any(copy, ""), on(["", "", ""]));
        // An escaped newline or tab is a part of a value.
        assert_eq!(
            split_any(copy, "a\\\nb\\\tc\t1\nd\\\\\t2\n"),
            on(["", "a\\\nb\\\tc\t1\n", "d\\\\\t2\n"])
        );
        assert_eq!(
            split_any(
                "COPY data (id, value) FROM STDIN (DELIMITER '|')",
                "1|a\tb\n"
            ),
            on(["", "1|a\tb\n", ""])
        );

        // A key is a value pgcat reads as it's written.
        for data in ["a\t\\N\n", "a\t\\061\n", "a\tx\n", "a\t7\n", "a\n", "\n"] {
            assert_eq!(split_any(copy, data), Err(NO_KEY), "{data:?}");
        }
        // A server that ends rows with `\r` would find two rows here.
        assert_eq!(split_any(copy, "a\t1\rb\t2\n"), Err(LONE_RETURN));

        // A row may be as long as the limit, 40 bytes here, and no longer.
        let long = |bytes: usize| format!("{}\t1\n", "a".repeat(bytes - 3));
        assert_eq!(split_any(copy, &long(40)), on(["", &long(40), ""]));
        assert_eq!(split_any(copy, &long(41)), Err(TOO_LONG));
    }

    #[test]
    fn rows_of_csv_go_to_the_shard_of_their_key() {
        let copy = "COPY data (id, value) FROM STDIN (FORMAT csv)";
        let on = |shards: [&str; 3]| Ok(shards.map(String::from));
        assert_eq!(
            split_any(copy, "0,a\n1,b\n\"2\",c\n"),
            on(["0,a\n", "1,b\n", "\"2\",c\n"])
        );
        // A value in quotes has newlines, delimiters, returns and quotes.
        let quoted = "1,\"a\nb,\r \"\"c\"\"\"\n2,d\n";
        assert_eq!(
            split_any(copy, quoted),
            on(["", "1,\"a\nb,\r \"\"c\"\"\"\n", "2,d\n"])
        );
        // Every shard skips the header.
        assert_eq!(
            split_any(
                "COPY data (id, value) FROM STDIN WITH CSV HEADER",
                "id,value\n1,a\n"
            ),
            on(["id,value\n", "id,value\n1,a\n", "id,value\n"])
        );
        let options = "COPY data (value, id) FROM STDIN (FORMAT csv, QUOTE '''', ESCAPE '\\', DELIMITER ';', HEADER true)";
        assert_eq!(
            split_any(options, "h\n'a\\';\nb';'1'\nc;2\n"),
            on(["h\n", "h\n'a\\';\nb';'1'\n", "h\nc;2\n"])
        );

        for data in [",a\n", "\"1\"\"\",a\n", "\"1,a\n", "x,a\n"] {
            assert_eq!(split_any(copy, data), Err(NO_KEY), "{data:?}");
        }
        assert_eq!(split_any(copy, "1,a\r2,b\n"), Err(LONE_RETURN));
    }

    #[test]
    fn only_a_copy_whose_rows_say_their_key_has_rows() {
        let rows = |copy: &str| {
            let ast = sql::parse(copy).unwrap();
            let Statement::CopyStmt(copy) = &ast[0] else {
                panic!("{copy}");
            };
            Rows::of(copy, "id", 0).map(|rows| rows.key)
        };
        assert_eq!(rows("COPY data (value, \"ID\", more) FROM STDIN"), Some(1));
        assert_eq!(
            rows("COPY data (id) FROM STDIN (FORMAT text, HEADER)"),
            Some(0)
        );
        assert_eq!(
            rows("COPY data (id) FROM STDIN CSV QUOTE '|' ESCAPE '|'"),
            Some(0)
        );

        for copy in [
            "COPY data FROM STDIN",
            "COPY data (value) FROM STDIN",
            "COPY data (id) TO STDOUT",
            "COPY data (id) FROM '/tmp/rows'",
            "COPY data (id) FROM PROGRAM 'cat'",
            "COPY data (id) FROM STDIN (FORMAT binary)",
            "COPY data (id) FROM STDIN BINARY",
            "COPY data (id) FROM STDIN (NULL 'none')",
            "COPY data (id) FROM STDIN (HEADER false)",
            "COPY data (id) FROM STDIN (DELIMITER 'ab')",
            "COPY data (id) FROM STDIN (FORMAT csv, FORCE_NULL (id))",
        ] {
            assert_eq!(rows(copy), None, "{copy}");
        }
    }
}
