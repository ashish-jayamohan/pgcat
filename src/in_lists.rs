//! IN lists as arrays: `col IN ($1, $2, $3)` goes to the server as
//! `col = ANY($1)`, so a statement is one entry of the statement cache
//! however long its lists are. The client keeps its own parameters: the
//! values of its Binds are packed into the array, and a Describe is answered
//! with one type for each of them.

use std::iter::repeat;

use parking_lot::Mutex;

use crate::messages::BindParams;
use crate::sql::{self, ast::KeywordKind, ast::ScanToken, ast::Token};

/// The types a list can be declared as, each with its array type.
const ARRAYS: [(i32, i32); 21] = [
    (0, 0),       // not declared: the server's to tell
    (16, 1000),   // bool
    (17, 1001),   // bytea
    (20, 1016),   // int8
    (21, 1005),   // int2
    (23, 1007),   // int4
    (25, 1009),   // text
    (26, 1028),   // oid
    (700, 1021),  // float4
    (701, 1022),  // float8
    (869, 1041),  // inet
    (1042, 1014), // bpchar
    (1043, 1015), // varchar
    (1082, 1182), // date
    (1083, 1183), // time
    (1114, 1115), // timestamp
    (1184, 1185), // timestamptz
    (1186, 1187), // interval
    (1700, 1231), // numeric
    (2950, 2951), // uuid
    (3802, 3807), // jsonb
];
const TEXT: i32 = 25;

/// Why a Bind's values can't be packed.
pub const WRONG_COUNT: &str =
    "bind message supplies the wrong number of parameters for its prepared statement";
pub const WRONG_FORMAT: &str = "normalize_in_lists: the values of an IN list must all be text, or all binary of a type the client declared or was told by Describe";

/// How many of the client's parameters each parameter of a rewritten
/// statement takes: one, or a list's.
#[derive(Debug)]
pub struct InLists(Vec<usize>);

/// The types of a statement's parameters as a server last described them:
/// binary values are packed by the type of their array. Kept on the pool's
/// cached statement, as a client may send its statement again and bind the
/// types it was told before. A clone starts empty, as the copy can be given
/// other SQL.
#[derive(Debug, Default)]
pub struct Described(pub Mutex<Vec<i32>>);

impl Clone for Described {
    fn clone(&self) -> Described {
        Described::default()
    }
}

/// Rewrite the lists of `query` that hold nothing but parameters, whose types
/// the client declared as `types`. `None` if there's no such list. Returns
/// the SQL, the types to declare, and what to do with the client's values.
///
/// Only `column [NOT] IN ($a, $a+1, ...)` is rewritten, each parameter used
/// nowhere else and all declared as one type, or none. Two parameters or
/// more: `position(a IN ($1))` is no list.
pub fn normalize(query: &str, types: &[i32]) -> Option<(String, Vec<i32>, InLists)> {
    let mut tokens = sql::tokens(query).ok()?;
    tokens.retain(|token| !is(token, Token::SqlComment) && !is(token, Token::CComment));
    let at = |index: usize, kind| tokens.get(index).is_some_and(|token| is(token, kind));
    // A parameter's number: 0 if Postgres has no such parameter.
    let number = |index: usize| {
        let token = tokens.get(index).filter(|token| is(token, Token::Param))?;
        let digits = &query[token.start as usize + 1..token.end as usize];
        Some(digits.parse::<u16>().unwrap_or(0) as usize)
    };
    let declared = |param: usize| types.get(param - 1).copied().unwrap_or(0);

    let numbers: Vec<usize> = (0..tokens.len()).filter_map(number).collect();
    let params = types.len().max(*numbers.iter().max()?);
    if numbers.contains(&0) {
        return None;
    }
    let mut uses = vec![0; params + 1];
    for number in numbers {
        uses[number] += 1;
    }

    // The lists: the tokens of each, and how many parameters the one that
    // starts with a parameter has.
    let mut lists = Vec::new();
    let mut lens = vec![1; params + 1];
    for open in 1..tokens.len() {
        if !at(open - 1, Token::InP) || !at(open, Token::Ascii40) {
            continue;
        }
        let Some(first) = number(open + 1) else {
            continue;
        };
        let mut len = 1;
        while at(open + 2 * len, Token::Ascii44) && number(open + 2 * len + 1) == Some(first + len)
        {
            len += 1;
        }
        let negated = open >= 2 && at(open - 2, Token::Not);
        let (start, close) = (open - 1 - negated as usize, open + 2 * len);
        let element = declared(first);
        if len >= 2
            && at(close, Token::Ascii41)
            && column(&tokens[..start])
            && (first..first + len).all(|param| uses[param] == 1 && declared(param) == element)
            && array_of(element).is_some()
        {
            lists.push((start..close + 1, first, negated));
            lens[first] = len;
        }
    }
    if lists.is_empty() {
        return None;
    }

    // The server's parameters, in the order of the client's.
    let (mut taken, mut types, mut renumbered) = (vec![], vec![], vec![0; params + 1]);
    let mut param = 1;
    while param <= params {
        let (len, element) = (lens[param], declared(param));
        types.push(match len {
            1 => element,
            _ => array_of(element).unwrap_or(0),
        });
        taken.push(len);
        renumbered[param..param + len].fill(taken.len());
        param += len;
    }

    // The client's SQL, but for the lists and the parameters' numbers.
    let mut rewritten = String::with_capacity(query.len());
    let mut lists = lists.into_iter().peekable();
    let (mut copied, mut index) = (0, 0);
    while index < tokens.len() {
        let list = lists.next_if(|(list, ..)| list.start == index);
        let (replaced, with) = match (list, number(index)) {
            (Some((list, first, negated)), _) => {
                let operator = if negated { "<> ALL" } else { "= ANY" };
                (list, format!("{}(${})", operator, renumbered[first]))
            }
            (None, Some(number)) => (index..index + 1, format!("${}", renumbered[number])),
            (None, None) => {
                index += 1;
                continue;
            }
        };
        rewritten.push_str(&query[copied..tokens[replaced.start].start as usize]);
        rewritten.push_str(&with);
        copied = tokens[replaced.end - 1].end as usize;
        index = replaced.end;
    }
    rewritten.push_str(&query[copied..]);

    Some((rewritten, types, InLists(taken)))
}

fn is(token: &ScanToken, kind: Token) -> bool {
    token.token == kind as i32
}

/// Whether the tokens end with a column's name that starts a condition. `=`
/// binds less tightly than IN: after another operator (`a = b IN (...)`), or
/// with another expression in the column's place, the rewritten SQL may not
/// parse as the client's does.
fn column(tokens: &[ScanToken]) -> bool {
    let name = |token: &ScanToken| {
        let words = [KeywordKind::UnreservedKeyword, KeywordKind::ColNameKeyword];
        is(token, Token::Ident) || words.iter().any(|kind| *kind as i32 == token.keyword_kind)
    };
    let before = [
        Token::Where,
        Token::And,
        Token::Or,
        Token::Not,
        Token::On,
        Token::Having,
        Token::When,
        Token::Ascii40,
    ];
    // `table.column`, from its end.
    let mut rest = tokens;
    loop {
        match rest {
            [start @ .., dot, last] if name(last) && is(dot, Token::Ascii46) => rest = start,
            [.., first, last] if name(last) => return before.iter().any(|kind| is(first, *kind)),
            _ => return false,
        }
    }
}

fn array_of(element: i32) -> Option<i32> {
    let found = ARRAYS.iter().find(|(known, _)| *known == element);
    found.map(|(_, array)| *array)
}

/// The type of an array's values: `text` for an array pgcat doesn't know,
/// which any type can be written as.
fn element_of(array: i32) -> i32 {
    let found = ARRAYS.iter().find(|(_, known)| *known == array);
    found.map_or(TEXT, |(element, _)| *element)
}

impl InLists {
    /// The values of a Bind of the client's statement, for the rewritten one,
    /// whose parameters have these `types`: each list's as one array. `Err`
    /// is why they can't be.
    pub fn pack(&self, params: &BindParams, types: &[i32]) -> Result<BindParams, &'static str> {
        if params.len() != self.0.iter().sum::<usize>() {
            return Err(WRONG_COUNT);
        }

        let mut packed = BindParams::default();
        let mut next = 0;
        for (index, &len) in self.0.iter().enumerate() {
            let format = params.format(next);
            let values: Vec<_> = (next..next + len)
                .map(|param| params.value(param))
                .collect();
            let same = (next..next + len).all(|param| params.format(param) == format);
            next += len;

            let array = types.get(index).copied().unwrap_or(0);
            let (format, value) = match (format, element_of(array)) {
                _ if len == 1 => (format, values[0].map(<[u8]>::to_vec)),
                _ if !same => return Err(WRONG_FORMAT),
                // Binary text is the text: of a type pgcat has no array for too.
                (0, _) | (_, TEXT) => (0, Some(text_array(&values))),
                (_, 0) => return Err(WRONG_FORMAT),
                (_, element) => (format, Some(binary_array(element, &values))),
            };
            packed.push(format, value);
        }
        packed.set_result_formats(params.result_formats().to_vec());
        Ok(packed)
    }

    /// The types of the client's parameters, from the `types` a server
    /// described the rewritten statement's as: for each value of a list, the
    /// type of the array's.
    pub fn expand(&self, types: &[i32]) -> Vec<i32> {
        let params = self.0.iter().zip(types);
        let expanded = params.flat_map(|(&len, &described)| {
            let each = match len {
                1 => described,
                _ => element_of(described),
            };
            repeat(each).take(len)
        });
        expanded.collect()
    }
}

/// An array's text: `{"a","b",NULL}`.
fn text_array(values: &[Option<&[u8]>]) -> Vec<u8> {
    let mut array = vec![b'{'];
    for value in values {
        if array.len() > 1 {
            array.push(b',');
        }
        let Some(value) = value else {
            array.extend(b"NULL");
            continue;
        };
        array.push(b'"');
        for &byte in *value {
            if byte == b'"' || byte == b'\\' {
                array.push(b'\\');
            }
            array.push(byte);
        }
        array.push(b'"');
    }
    array.push(b'}');
    array
}

/// An array as `array_send` writes it: one dimension, counted from 1.
fn binary_array(element: i32, values: &[Option<&[u8]>]) -> Vec<u8> {
    let mut array = Vec::new();
    let has_null = values.contains(&None);
    for field in [1, has_null as i32, element, values.len() as i32, 1] {
        array.extend(field.to_be_bytes());
    }
    for value in values {
        let len = value.map_or(-1, |value| value.len() as i32);
        array.extend(len.to_be_bytes());
        array.extend(value.unwrap_or_default());
    }
    array
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rewritten(query: &str, types: &[i32]) -> Option<(String, Vec<i32>)> {
        normalize(query, types).map(|(query, types, _)| (query, types))
    }

    fn params(values: &[(i16, Option<&[u8]>)]) -> BindParams {
        let mut params = BindParams::default();
        for (format, value) in values {
            params.push(*format, value.map(<[u8]>::to_vec));
        }
        params
    }

    #[test]
    fn lists_of_any_length_are_one_statement() {
        let short = rewritten("SELECT * FROM t WHERE id IN ($1, $2)", &[]);
        let long = rewritten("SELECT * FROM t WHERE id IN ($1, $2, $3, $4)", &[]);
        assert_eq!(short, long);
        assert_eq!(
            short,
            Some(("SELECT * FROM t WHERE id = ANY($1)".to_string(), vec![0]))
        );
    }

    #[test]
    fn the_other_parameters_are_renumbered() {
        assert_eq!(
            rewritten(
                "SELECT $1 FROM t WHERE t.a IN ($2,$3) AND b = $4 OR \"c\" NOT IN ($5, /* x */ $6) AND d > $7",
                &[25, 23, 23, 0, 0, 0, 20],
            ),
            Some((
                "SELECT $1 FROM t WHERE t.a = ANY($2) AND b = $3 OR \"c\" <> ALL($4) AND d > $5"
                    .to_string(),
                vec![25, 1007, 0, 0, 20],
            ))
        );
    }

    #[test]
    fn what_may_not_mean_the_same_is_left_alone() {
        for query in [
            // One value: `position(a IN ($1))` looks the same.
            "SELECT * FROM t WHERE id IN ($1)",
            // Not only parameters.
            "SELECT * FROM t WHERE id IN ($1, 2)",
            "SELECT * FROM t WHERE id IN ($1::int, $2)",
            "SELECT * FROM t WHERE (a, b) IN (($1, $2), ($3, $4))",
            // Not in order, or used twice.
            "SELECT * FROM t WHERE id IN ($2, $1)",
            "SELECT * FROM t WHERE id IN ($1, $2) OR other = $2",
            // `=` binds less tightly than IN.
            "SELECT * FROM t WHERE flag = id IN ($1, $2)",
            "SELECT id IN ($1, $2) FROM t",
            "SELECT * FROM t WHERE lower(name) IN ($1, $2)",
            // Text, not SQL.
            "SELECT 'id IN ($1, $2)' FROM t WHERE id = $1",
        ] {
            assert_eq!(rewritten(query, &[]), None, "{}", query);
        }
        // Types that differ, or one pgcat has no array type for.
        let query = "SELECT * FROM t WHERE id IN ($1, $2)";
        assert_eq!(rewritten(query, &[23, 20]), None);
        assert_eq!(rewritten(query, &[23]), None);
        assert_eq!(rewritten(query, &[16400, 16400]), None);
    }

    #[test]
    fn text_values_are_packed_as_an_array_literal() {
        let (_, _, lists) = normalize("SELECT 1 WHERE a = $1 AND b IN ($2, $3, $4)", &[]).unwrap();
        let packed = lists
            .pack(
                &params(&[
                    (0, Some(b"x")),
                    (0, Some(br#"a"b\c"#)),
                    (0, None),
                    (0, Some(b"")),
                ]),
                &[],
            )
            .unwrap();
        assert_eq!(packed.len(), 2);
        assert_eq!(packed.value(0), Some(&b"x"[..]));
        assert_eq!(packed.value(1), Some(&br#"{"a\"b\\c",NULL,""}"#[..]));
        assert_eq!(packed.format(1), 0);
    }

    #[test]
    fn binary_values_need_their_type() {
        let query = "SELECT 1 WHERE b IN ($1, $2)";
        let values = params(&[(1, Some(&[0, 0, 0, 7])), (1, None)]);

        let (_, types, declared) = normalize(query, &[23, 23]).unwrap();
        assert_eq!(types, vec![1007]);
        let packed = declared.pack(&values, &types).unwrap();
        let array = [
            &[0, 0, 0, 1][..], // dimensions
            &[0, 0, 0, 1],     // has a NULL
            &[0, 0, 0, 23],    // int4
            &[0, 0, 0, 2],     // values
            &[0, 0, 0, 1],     // from 1
            &[0, 0, 0, 4],
            &[0, 0, 0, 7],
            &[255, 255, 255, 255],
        ]
        .concat();
        assert_eq!((packed.format(0), packed.value(0)), (1, Some(&array[..])));

        // Not declared: not known until a server describes the statement.
        let (_, types, undeclared) = normalize(query, &[]).unwrap();
        assert_eq!(undeclared.pack(&values, &types).unwrap_err(), WRONG_FORMAT);
        assert_eq!(undeclared.expand(&[1016]), vec![20, 20]);
        let packed = undeclared.pack(&values, &[1016]).unwrap();
        assert_eq!(packed.value(0).unwrap()[8..12], [0, 0, 0, 20]);
    }

    #[test]
    fn a_bind_that_does_not_fit_is_refused() {
        let (_, _, lists) = normalize("SELECT 1 WHERE b IN ($1, $2) AND c = $3", &[]).unwrap();
        let value = Some(&b"1"[..]);
        let two = params(&[(0, value), (0, value)]);
        assert_eq!(lists.pack(&two, &[]).unwrap_err(), WRONG_COUNT);
        let mixed = params(&[(0, value), (1, value), (0, value)]);
        assert_eq!(lists.pack(&mixed, &[1007, 0]).unwrap_err(), WRONG_FORMAT);
    }

    #[test]
    fn a_describe_gets_a_type_for_each_value() {
        let query = "SELECT 1 WHERE a = $1 AND b IN ($2, $3) AND c NOT IN ($4, $5, $6)";
        let (_, _, lists) = normalize(query, &[0, 0, 0, 25, 25, 25]).unwrap();
        assert_eq!(
            lists.expand(&[23, 1016, 1009]),
            vec![23, 20, 20, 25, 25, 25]
        );
        // An enum's array: its values are described as text, and sent as text
        // whatever the format, as the server takes no `text[]` for it.
        let (_, _, lists) = normalize("SELECT 1 WHERE b IN ($1, $2)", &[]).unwrap();
        assert_eq!(lists.expand(&[16401]), vec![25, 25]);
        let labels = params(&[(1, Some(b"sad")), (1, Some(b"ok"))]);
        let packed = lists.pack(&labels, &[16401]).unwrap();
        assert_eq!(
            (packed.format(0), packed.value(0)),
            (0, Some(&br#"{"sad","ok"}"#[..]))
        );
    }
}
