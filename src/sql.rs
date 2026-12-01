//! SQL as the server reads it: statements are parsed by `pg_query`, which is
//! PostgreSQL's own parser, so pgcat and the server agree on what a query says.
//!
//! A `Statement` is PostgreSQL's parse tree for one statement. Code that needs
//! one shape of statement matches on it. Code that must not miss anything
//! (every table a statement names, say) walks the whole tree with `walk`.

use serde::ser::{self, Impossible, Serialize};

pub use pg_query::protobuf as ast;
pub use pg_query::NodeEnum as Statement;

/// The deepest SQL that is parsed, in tokens that nest (`nesting`). The
/// parser's time and stack grow with the depth of the tree, without limit:
/// 64 KiB of `1+1+1...` takes it most of a second.
pub const MAX_NESTING: usize = 256;

/// Stack kept for the parser's C code, and for reading and printing a parse
/// tree. Each calls itself once per level of the tree: the C code for the
/// few levels a nesting token can add, the rest for the 100 levels a tree
/// that parses has. More than twice what the deepest shapes were seen to use.
const STACK: usize = if cfg!(debug_assertions) {
    8 << 20
} else {
    1 << 20
};

/// No fewer than the tokens in `sql`: its words, and every other byte that
/// isn't a space.
fn most_tokens(sql: &str) -> usize {
    let word = |byte: &u8| byte.is_ascii_alphanumeric() || *byte == b'_' || !byte.is_ascii();
    sql.as_bytes()
        .chunk_by(|a, b| word(a) && word(b))
        .filter(|chunk| !chunk[0].is_ascii_whitespace())
        .count()
}

/// Split SQL into the tokens the parser reads. More than `MAX_NESTING` signs
/// in a row are an error, even in a string: the lexer reads such a run once
/// for each sign in it, and only the lexer can tell it's in a string. A `--`
/// ends the count: a comment starts there, which the lexer reads once.
pub fn tokens(sql: &str) -> Result<Vec<ast::ScanToken>, pg_query::Error> {
    let runs = sql.as_bytes().split(|byte| !matches!(byte, b'+' | b'-'));
    let signs = |run: &[u8]| {
        let comment = run.windows(2).position(|pair| pair == b"--");
        comment.unwrap_or(run.len())
    };
    if runs.map(signs).any(|signs| signs > MAX_NESTING) {
        return Err(too_deep());
    }
    Ok(pg_query::scan(sql)?.tokens)
}

/// How deep these tokens nest, in tokens. The tree they parse into has at
/// most a few levels for each: five, in the shapes tried.
///
/// Statements don't nest in each other, but for those after BEGIN ATOMIC,
/// which are held by the function they are the body of. So every ATOMIC
/// counts for all of the SQL.
fn nesting(tokens: &[ast::ScanToken]) -> usize {
    let is = |token: ast::Token| move |scanned: &ast::ScanToken| scanned.token() == token;
    let bodies = tokens.iter().filter(|token| is(ast::Token::Atomic)(token));
    let statements = tokens.split(is(ast::Token::Ascii59));
    bodies.count() + statements.map(statement_nesting).max().unwrap_or(0)
}

/// How deep the tokens of one statement nest.
///
/// What is between two brackets, or CASE and END, nests inside what is around
/// it. Outside brackets, PostgreSQL's grammar has two more ways to nest:
/// - Operators, which each take a token.
/// - UNION, INTERSECT, EXCEPT and JOIN, which each add a level to all that
///   is beside them.
///
/// Nothing else does. So commas, AND, OR, WHEN and ON part what is side by
/// side, as UNION, INTERSECT and EXCEPT do: none can be a name, and nothing
/// nests across one but a BETWEEN, across its AND.
fn statement_nesting(tokens: &[ast::ScanToken]) -> usize {
    use ast::Token;

    struct Open {
        /// The token that closes it.
        close: Token,
        /// Levels added by UNION, INTERSECT, EXCEPT and JOIN.
        added: usize,
        /// Since the last token that parts: tokens, and the deepest of
        /// what opened and closed.
        run: usize,
        inner: usize,
        /// The deepest of the runs before.
        deepest: usize,
        /// A BETWEEN waits for its AND.
        between: bool,
    }
    impl Open {
        fn until(close: Token) -> Open {
            Open {
                close,
                added: 0,
                run: 0,
                inner: 0,
                deepest: 0,
                between: false,
            }
        }
        fn part(&mut self) {
            self.deepest = self.deepest.max(self.run + self.inner);
            (self.run, self.inner) = (0, 0);
        }
        fn nesting(mut self) -> usize {
            self.part();
            self.added + self.deepest
        }
        fn close(self, parent: &mut Open) {
            parent.inner = parent.inner.max(self.nesting());
        }
    }

    // The statement itself, then all that is open, innermost last.
    let mut statement = Open::until(Token::Nul);
    let mut open: Vec<Open> = Vec::new();
    let mut named = false;
    for token in tokens.iter().map(|token| token.token()) {
        let top = open.last_mut().unwrap_or(&mut statement);
        match token {
            Token::SqlComment | Token::CComment => continue,
            // After a dot comes a name, which can be any word: `t.end`.
            _ if named => top.run += 1,
            Token::Ascii40 | Token::Ascii91 | Token::Case => {
                top.run += 1;
                open.push(Open::until(match token {
                    Token::Ascii40 => Token::Ascii41,
                    Token::Ascii91 => Token::Ascii93,
                    _ => Token::EndP,
                }));
            }
            _ if token == top.close => {
                let closed = open.pop().expect("only what is open has a close");
                closed.close(open.last_mut().unwrap_or(&mut statement));
            }
            Token::Between => {
                top.run += 1;
                top.between = true;
            }
            // In `NOT a BETWEEN b AND c` the NOT holds `c`.
            Token::And if std::mem::take(&mut top.between) => top.run += 1,
            Token::Ascii44 | Token::And | Token::Or | Token::When | Token::On => top.part(),
            Token::Union | Token::Intersect | Token::Except => {
                top.part();
                top.added += 1;
            }
            // JOIN can be a name, as in `join(1) + 1`: it parts nothing.
            Token::Join => {
                top.run += 1;
                top.added += 1;
            }
            _ => top.run += 1,
        }
        named = token == Token::Ascii46;
    }
    // What is still open ends with the statement.
    while let Some(closed) = open.pop() {
        closed.close(open.last_mut().unwrap_or(&mut statement));
    }
    statement.nesting()
}

fn too_deep() -> pg_query::Error {
    pg_query::Error::Parse("SQL nested too deep to parse".into())
}

/// Run the parser's C code on `sql`, unless `sql` nests too deep for it.
fn read<T>(sql: &str, read: fn(&str) -> pg_query::Result<T>) -> pg_query::Result<T> {
    // Counting bytes is quick, and enough for most SQL.
    if most_tokens(sql) > MAX_NESTING && nesting(&tokens(sql)?) > MAX_NESTING {
        return Err(too_deep());
    }
    // On the current stack if it has this much left, on a new one if not.
    stacker::maybe_grow(STACK, STACK, || read(sql))
}

/// Parse a query into its statements. SQL nested too deep is an error like
/// any the parser can't read: more than `MAX_NESTING`, or a tree of more
/// than 100 levels, which is about 45 operators, joins or calls inside one
/// another, or 90 queries in a UNION. The error doesn't quote the SQL.
pub fn parse(sql: &str) -> Result<Vec<Statement>, pg_query::Error> {
    let parsed = read(sql, pg_query::parse)?;
    Ok(parsed
        .protobuf
        .stmts
        .into_iter()
        .filter_map(|raw| raw.stmt?.node)
        .collect())
}

/// A query's shape: a number shared by queries that differ only in their
/// values, like `WHERE id = 1` and `WHERE id = 2`. It takes a sixth of the
/// time `parse` does, and covers all of any tree `parse` can read.
pub fn fingerprint(sql: &str) -> Result<u64, pg_query::Error> {
    Ok(read(sql, pg_query::fingerprint)?.value)
}

/// Print statements as SQL, `; ` between them.
///
/// The statements must be ones the parser could have made: parse SQL, then
/// change names and values. The printer is C code that trusts the tree's
/// shape, so one with a missing or misplaced node can crash the process.
pub fn to_sql(statements: &[Statement]) -> Result<String, pg_query::Error> {
    let print = || statements.iter().map(Statement::deparse).collect();
    let statements: Result<Vec<_>, _> = stacker::maybe_grow(STACK, STACK, print);
    Ok(statements?.join("; "))
}

/// Called by `walk` for every node of a tree, in the order of the nodes'
/// fields: a node's own text and numbers come between its `enter` and
/// `leave`, and so do the nodes it holds.
pub trait Visitor {
    /// A node begins. `node` is its type (`RangeVar`, `SelectStmt`), and
    /// `field` the field of the `parent` node that holds it.
    fn enter(&mut self, _node: &'static str, _parent: &'static str, _field: &'static str) {}

    /// The node that began last, and hasn't ended, ends.
    fn leave(&mut self, _node: &'static str) {}

    /// A text field of `node`.
    fn text(&mut self, _node: &'static str, _field: &'static str, _value: &str) {}

    /// A number field of `node`: an integer, an enum's number, or a boolean
    /// as 0 or 1.
    fn number(&mut self, _node: &'static str, _field: &'static str, _value: i64) {}
}

/// Walk every node under `root`, nested statements and expressions included.
///
/// Nothing is skipped, whatever the kind of statement: the parse tree's types
/// can all be serialized, and this walks them as a serializer that calls
/// `visitor` instead of writing anything.
pub fn walk(root: &impl Serialize, visitor: &mut impl Visitor) {
    let mut walker = Walker {
        visitor,
        path: Vec::new(),
    };
    // The walker never fails.
    let _ = stacker::maybe_grow(STACK, STACK, || root.serialize(&mut walker));
}

struct Walker<'v, V> {
    visitor: &'v mut V,
    /// The nodes that began and haven't ended, each with the field being read.
    path: Vec<(&'static str, &'static str)>,
}

impl<V: Visitor> Walker<'_, V> {
    /// The innermost node, and the field of it being read.
    fn here(&self) -> (&'static str, &'static str) {
        let nodes = self.path.iter().rev();
        nodes
            .copied()
            .find(|(node, _)| *node != WRAPPER)
            .unwrap_or_default()
    }

    fn number(&mut self, value: i64) -> Result<(), Never> {
        let (node, field) = self.here();
        self.visitor.number(node, field, value);
        Ok(())
    }
}

/// The error of a walk, which has none.
#[derive(Debug)]
struct Never;

impl std::fmt::Display for Never {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("walk failed")
    }
}

impl std::error::Error for Never {}

impl ser::Error for Never {
    fn custom<T: std::fmt::Display>(_: T) -> Never {
        Never
    }
}

/// `Node` only wraps the node it holds: it isn't reported.
const WRAPPER: &str = "Node";

impl<V: Visitor> ser::Serializer for &mut Walker<'_, V> {
    type Ok = ();
    type Error = Never;
    type SerializeSeq = Self;
    type SerializeStruct = Self;
    type SerializeTuple = Impossible<(), Never>;
    type SerializeTupleStruct = Impossible<(), Never>;
    type SerializeTupleVariant = Impossible<(), Never>;
    type SerializeMap = Impossible<(), Never>;
    type SerializeStructVariant = Impossible<(), Never>;

    fn serialize_struct(self, node: &'static str, _: usize) -> Result<Self, Never> {
        if node != WRAPPER {
            let (parent, field) = self.here();
            self.visitor.enter(node, parent, field);
        }
        self.path.push((node, ""));
        Ok(self)
    }

    fn serialize_str(self, value: &str) -> Result<(), Never> {
        let (node, field) = self.here();
        self.visitor.text(node, field, value);
        Ok(())
    }

    fn serialize_bool(self, value: bool) -> Result<(), Never> {
        self.number(value.into())
    }

    fn serialize_i32(self, value: i32) -> Result<(), Never> {
        self.number(value.into())
    }

    fn serialize_i64(self, value: i64) -> Result<(), Never> {
        self.number(value)
    }

    fn serialize_u32(self, value: u32) -> Result<(), Never> {
        self.number(value.into())
    }

    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> Result<(), Never> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        value: &T,
    ) -> Result<(), Never> {
        value.serialize(self)
    }

    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<(), Never> {
        value.serialize(self)
    }

    fn serialize_seq(self, _: Option<usize>) -> Result<Self, Never> {
        Ok(self)
    }

    fn serialize_none(self) -> Result<(), Never> {
        Ok(())
    }

    fn serialize_unit(self) -> Result<(), Never> {
        Ok(())
    }

    fn serialize_unit_struct(self, _: &'static str) -> Result<(), Never> {
        Ok(())
    }

    fn serialize_unit_variant(self, _: &'static str, _: u32, _: &'static str) -> Result<(), Never> {
        Ok(())
    }

    // The parse tree has no field of these types.
    fn serialize_i8(self, _: i8) -> Result<(), Never> {
        Ok(())
    }

    fn serialize_i16(self, _: i16) -> Result<(), Never> {
        Ok(())
    }

    fn serialize_u8(self, _: u8) -> Result<(), Never> {
        Ok(())
    }

    fn serialize_u16(self, _: u16) -> Result<(), Never> {
        Ok(())
    }

    fn serialize_u64(self, _: u64) -> Result<(), Never> {
        Ok(())
    }

    fn serialize_f32(self, _: f32) -> Result<(), Never> {
        Ok(())
    }

    fn serialize_f64(self, _: f64) -> Result<(), Never> {
        Ok(())
    }

    fn serialize_char(self, _: char) -> Result<(), Never> {
        Ok(())
    }

    fn serialize_bytes(self, _: &[u8]) -> Result<(), Never> {
        Ok(())
    }

    fn serialize_tuple(self, _: usize) -> Result<Self::SerializeTuple, Never> {
        Err(Never)
    }

    fn serialize_tuple_struct(
        self,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeTupleStruct, Never> {
        Err(Never)
    }

    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeTupleVariant, Never> {
        Err(Never)
    }

    fn serialize_map(self, _: Option<usize>) -> Result<Self::SerializeMap, Never> {
        Err(Never)
    }

    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeStructVariant, Never> {
        Err(Never)
    }
}

impl<V: Visitor> ser::SerializeStruct for &mut Walker<'_, V> {
    type Ok = ();
    type Error = Never;

    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        field: &'static str,
        value: &T,
    ) -> Result<(), Never> {
        match self.path.last_mut() {
            Some((node, at)) if *node != WRAPPER => *at = field,
            _ => (),
        }
        value.serialize(&mut **self)
    }

    fn end(self) -> Result<(), Never> {
        match self.path.pop() {
            Some((node, _)) if node != WRAPPER => self.visitor.leave(node),
            _ => (),
        }
        Ok(())
    }
}

impl<V: Visitor> ser::SerializeSeq for &mut Walker<'_, V> {
    type Ok = ();
    type Error = Never;

    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Never> {
        value.serialize(&mut **self)
    }

    fn end(self) -> Result<(), Never> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Everything a walk reports, one line each.
    #[derive(Default)]
    struct Trace(Vec<String>);

    impl Visitor for Trace {
        fn enter(&mut self, node: &'static str, parent: &'static str, field: &'static str) {
            self.0.push(format!("+{node} {parent}.{field}"));
        }

        fn leave(&mut self, node: &'static str) {
            self.0.push(format!("-{node}"));
        }

        fn text(&mut self, node: &'static str, field: &'static str, value: &str) {
            if !value.is_empty() {
                self.0.push(format!("{node}.{field}={value}"));
            }
        }

        fn number(&mut self, node: &'static str, field: &'static str, value: i64) {
            if value != 0 && field != "location" {
                self.0.push(format!("{node}.{field}={value}"));
            }
        }
    }

    fn trace(sql: &str) -> Vec<String> {
        let mut trace = Trace::default();
        walk(&parse(sql).unwrap(), &mut trace);
        trace.0
    }

    #[test]
    fn statements_are_parsed_and_printed() {
        let statements = parse("select 1; SELECT a from t where b = $1").unwrap();
        assert_eq!(statements.len(), 2);
        assert_eq!(
            to_sql(&statements).as_deref(),
            Ok("SELECT 1; SELECT a FROM t WHERE b = $1")
        );
        assert!(parse("SELEKT 1").is_err());
        assert_eq!(parse("").unwrap(), []);
    }

    #[test]
    fn a_walk_reaches_every_node() {
        assert_eq!(
            trace("SELECT a FROM t WHERE b = $2"),
            [
                "+SelectStmt .",
                "+ResTarget SelectStmt.target_list",
                "+ColumnRef ResTarget.val",
                "+String ColumnRef.fields",
                "String.sval=a",
                "-String",
                "-ColumnRef",
                "-ResTarget",
                "+RangeVar SelectStmt.from_clause",
                "RangeVar.relname=t",
                "RangeVar.inh=1",
                "RangeVar.relpersistence=p",
                "-RangeVar",
                "+AExpr SelectStmt.where_clause",
                "AExpr.kind=1",
                "+String AExpr.name",
                "String.sval==",
                "-String",
                "+ColumnRef AExpr.lexpr",
                "+String ColumnRef.fields",
                "String.sval=b",
                "-String",
                "-ColumnRef",
                "+ParamRef AExpr.rexpr",
                "ParamRef.number=2",
                "-ParamRef",
                "-AExpr",
                "SelectStmt.limit_option=1",
                "SelectStmt.op=1",
                "-SelectStmt",
            ]
        );

        // Wherever a statement holds a table, the walk gets to it.
        let tables = |sql: &str| -> Vec<String> {
            let names = trace(sql).into_iter();
            let mut tables: Vec<String> = names
                .filter_map(|line| Some(line.strip_prefix("RangeVar.relname=")?.to_string()))
                .collect();
            tables.sort();
            tables
        };
        assert_eq!(
            tables(
                "WITH x AS (DELETE FROM a RETURNING *) \
                 SELECT (SELECT 1 FROM b) FROM c JOIN d ON EXISTS (TABLE e) \
                 UNION SELECT 1 FROM f FOR UPDATE OF g; \
                 CREATE TABLE h (LIKE i, j int REFERENCES k) INHERITS (l)"
            ),
            ["a", "b", "c", "d", "e", "f", "g", "h", "i", "k", "l"]
        );
    }

    /// SQL that nests: SELECT, then `open` once for each level, `inner`, and
    /// `close` once for each level.
    fn nested(depth: usize, [open, inner, close]: [&str; 3]) -> String {
        format!(
            "SELECT {}{}{}",
            open.repeat(depth),
            inner,
            close.repeat(depth)
        )
    }

    /// The ways SQL nests, as `nested` takes them. The `1` in `inner` can be
    /// any expression.
    const NESTS: &[[&str; 3]] = &[
        // Brackets.
        ["f(", "1", ")"],
        ["ARRAY[", "1", "]"],
        ["(SELECT ", "1", ")"],
        ["CASE WHEN ", "1", " THEN 1 END"],
        // Operators.
        ["", "1", " + 1"],
        ["- ", "f(1)", ""],
        ["NOT ", "1", ""],
        // Set operations, joins and function bodies.
        ["", "1", " UNION SELECT 1"],
        ["", "1 FROM a", " JOIN b ON a.id = b.id"],
        ["1; CREATE FUNCTION f() BEGIN ATOMIC SELECT ", "1", "; END"],
        // The most levels for a token: a query, a column, an OR and an AND.
        ["(SELECT x OR a AND ", "1", ")"],
        // AND and JOIN where they part nothing: in a BETWEEN, and as names.
        ["(SELECT NOT NOT NOT NOT x BETWEEN 1 AND ", "1", ")"],
        ["NOT NOT NOT NOT NOT NOT t.and(", "1", ")"],
        ["NOT NOT NOT NOT NOT NOT join(", "1", ")"],
    ];

    /// The deepest of a shape that `fits`.
    fn deepest(shape: [&str; 3], fits: impl Fn(&str) -> bool) -> String {
        let depths: Vec<usize> = (1..=MAX_NESTING).collect();
        let depth = depths.partition_point(|depth| fits(&nested(*depth, shape)));
        assert!(depth > 0, "{:?}", shape);
        nested(depth, shape)
    }

    /// How many levels the tree of this SQL has.
    fn levels(sql: &str) -> usize {
        let mut level = 0;
        let levels = trace(sql).into_iter().map(|line| {
            level += line.starts_with('+') as usize;
            level -= line.starts_with('-') as usize;
            level
        });
        levels.max().unwrap()
    }

    fn nests(sql: &str) -> usize {
        nesting(&tokens(sql).unwrap())
    }

    /// `check`, on a thread with the stack of a tokio worker.
    fn on_a_worker_stack(check: impl FnOnce() + Send + 'static) {
        let thread = std::thread::Builder::new().stack_size(2 << 20);
        thread.spawn(check).unwrap().join().unwrap();
    }

    #[test]
    fn a_level_of_a_tree_takes_nesting() {
        for &shape in NESTS {
            // What one more level of the shape adds.
            let added = |measure: fn(&str) -> usize| {
                measure(&nested(2, shape)) - measure(&nested(1, shape))
            };
            let (levels, nesting) = (added(levels), added(nests));
            assert!(
                0 < levels && levels <= 5 * nesting,
                "{:?}: {} levels, {} nesting",
                shape,
                levels,
                nesting
            );
        }
    }

    #[test]
    fn nesting_too_deep_to_read_is_an_error() {
        on_a_worker_stack(|| {
            for &shape in NESTS {
                let sql = nested(4096, shape);
                assert_eq!(parse(&sql), Err(too_deep()), "{:?}", shape);
                assert_eq!(fingerprint(&sql), Err(too_deep()), "{:?}", shape);
            }
        });
    }

    #[test]
    fn the_deepest_nesting_fits_the_stack() {
        on_a_worker_stack(|| {
            for &shape in NESTS {
                let sql = deepest(shape, |sql| nests(sql) <= MAX_NESTING);
                // Read or not, the parser's C code ran on all of it.
                assert_ne!(parse(&sql).err(), Some(too_deep()), "{:?}", shape);
                assert_ne!(fingerprint(&sql).err(), Some(too_deep()), "{:?}", shape);
            }
        });
    }

    #[test]
    fn long_sql_that_nests_little_is_read() {
        on_a_worker_stack(|| {
            for sql in [
                format!("INSERT INTO t VALUES (1, 'a'){}", ", (1, 'a')".repeat(1000)),
                format!("SELECT * FROM t WHERE id IN (1{})", ", 1".repeat(1000)),
                format!("SELECT 1 WHERE a = 1{}", " AND b = 2 OR a = 1".repeat(1000)),
                format!("SELECT CASE{} END", " WHEN a = 1 THEN 2".repeat(1000)),
                "SELECT 1 FROM a JOIN b ON a.id = b.id UNION SELECT 2; ".repeat(1000),
                format!("SELECT 1 FROM a{}", " JOIN b ON a.id = b.id".repeat(40)),
            ] {
                assert!(most_tokens(&sql) > MAX_NESTING);
                assert!(parse(&sql).is_ok(), "{:.60}", sql);
                assert!(fingerprint(&sql).is_ok(), "{:.60}", sql);
            }
        });
    }

    #[test]
    fn many_signs_in_a_row_are_an_error() {
        let read = |signs: String| parse(&format!("SELECT '{signs}'")).is_ok();
        assert!(read("+-".repeat(MAX_NESTING / 2)));
        assert!(!read("+-".repeat(MAX_NESTING / 2 + 1)));
        // Dashes start a comment, which the lexer reads once.
        assert!(read("-".repeat(10_000)));
    }

    #[test]
    fn queries_that_differ_in_values_share_a_fingerprint() {
        let shape = |sql: &str| fingerprint(sql).unwrap();
        let read = "SELECT * FROM t WHERE id = 1";
        for same in [
            "select * from t where id = 2",
            "SELECT * FROM t WHERE id = $1",
            "SELECT * FROM t WHERE id = 'a' -- one",
        ] {
            assert_eq!(shape(read), shape(same), "{}", same);
        }
        // What a query reads, writes and locks is part of its shape.
        for other in [
            "SELECT * FROM u WHERE id = 1",
            "SELECT * FROM t WHERE id = 1 FOR UPDATE",
            "SELECT * INTO u FROM t WHERE id = 1",
            "DELETE FROM t WHERE id = 1",
            "WITH w AS (DELETE FROM t WHERE id = 1 RETURNING *) SELECT * FROM w",
            "SELECT * FROM t WHERE id = 1; COMMIT",
        ] {
            assert_ne!(shape(read), shape(other), "{}", other);
        }
        assert!(fingerprint("SELEKT 1").is_err());
    }

    #[test]
    fn a_fingerprint_covers_the_deepest_tree() {
        on_a_worker_stack(|| {
            for &[open, inner, close] in NESTS {
                // The deepest tree that is read, with a lock at its bottom.
                let inner = inner.replace('1', "(SELECT 1 FOR UPDATE)");
                let locks = deepest([open, &inner, close], |sql| parse(sql).is_ok());
                let reads = locks.replace(" FOR UPDATE", "");
                assert_ne!(
                    fingerprint(&locks).unwrap(),
                    fingerprint(&reads).unwrap(),
                    "{}",
                    locks
                );
            }
        });
    }

    #[test]
    fn the_deepest_tree_is_walked_and_printed() {
        on_a_worker_stack(|| {
            for &shape in NESTS {
                let sql = deepest(shape, |sql| parse(sql).is_ok());
                assert!(levels(&sql) > 40, "{:?}", shape);
                // The printer adds brackets, which nest nothing.
                let printed = to_sql(&parse(&sql).unwrap()).unwrap();
                assert_eq!(to_sql(&parse(&printed).unwrap()), Ok(printed));
            }
        });
    }
}
