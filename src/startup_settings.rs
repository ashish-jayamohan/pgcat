//! The settings a client asks for when it connects: startup parameters other
//! than `user` and `database`, and the `-c name=value` switches in `options`.
//! Postgres makes them the session's defaults. pgcat's server connections
//! were opened before, and are shared, so it sets them on each one it gives
//! the client.

use std::collections::BTreeMap;

use crate::server::ServerParameters;

/// Startup parameters that are part of the protocol, not settings: Postgres
/// reads every other one as a setting.
const NOT_SETTINGS: [&str; 4] = ["user", "database", "options", "replication"];

/// pgcat decides who the session is: a client can't start as someone else.
const CONTROLLED: [&str; 2] = ["role", "session_authorization"];

/// Settings pgcat ignores, and why.
const IGNORED: [(&str, &str); 12] = [
    // Postgres reads these only when the session starts: a SET on a server
    // connection that's already open fails, or does nothing.
    ("ignore_system_indexes", AT_START),
    ("jit_debugging_support", AT_START),
    ("jit_profiling_support", AT_START),
    ("local_preload_libraries", AT_START),
    ("log_connections", AT_START),
    ("log_disconnections", AT_START),
    ("post_auth_delay", AT_START),
    ("session_preload_libraries", AT_START),
    // They're for one transaction: set_config runs in one that's begun.
    ("transaction_deferrable", ONE_TRANSACTION),
    ("transaction_isolation", ONE_TRANSACTION),
    ("transaction_read_only", ONE_TRANSACTION),
    // It acts while the server connection waits in the pool, for any client.
    ("idle_session_timeout", IN_THE_POOL),
];
const AT_START: &str = "Postgres reads it only when a session starts, \
                        and pgcat's server connections are already started";
const ONE_TRANSACTION: &str = "it's for one transaction only";
const IN_THE_POOL: &str = "it would act on the server connection while it's in the pool";

/// Postgres's longest name (NAMEDATALEN - 1): a longer one is cut in `RESET`.
const MAX_NAME: usize = 63;

/// What the client connected with, beyond who it is.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StartupSettings {
    /// The parameters pgcat tracks (`ServerParameters`), by their reported
    /// names. They're synced at checkout with the others pgcat tracks.
    pub tracked: Vec<(String, String)>,

    /// The other settings, by their lowercase names. Set at every checkout.
    pub other: Vec<(String, String)>,

    /// Those of `other` sent as startup parameters of their own, not in
    /// `options`. Drivers send some a server may not have, and pgcat used to
    /// ignore them all, so the server refusing one leaves it out, with a
    /// warning, instead of ending the session.
    pub lenient: Vec<String>,

    /// What pgcat ignored, for the log.
    pub ignored: Vec<String>,
}

impl StartupSettings {
    /// Read the client's startup parameters as Postgres does: the switches in
    /// `options` first, then the other parameters, which win. `tenant` is the
    /// pool's tenant parameter, which pgcat sets itself. The error is a
    /// SQLSTATE and a message, for a FATAL.
    pub fn read(
        parameters: &std::collections::HashMap<String, String>,
        tenant: Option<&str>,
    ) -> Result<StartupSettings, (&'static str, String)> {
        let mut startup = StartupSettings::default();
        // The value, and whether it's a startup parameter of its own.
        let mut settings = BTreeMap::new();
        if let Some(options) = parameters.get("options") {
            let (parsed, ignored) = parse_options(options)?;
            for (name, value) in parsed {
                settings.insert(name.to_lowercase(), (value, false));
            }
            startup.ignored = ignored;
        }
        for (name, value) in parameters {
            if NOT_SETTINGS.contains(&name.as_str()) || name.starts_with("_pq_.") {
                continue;
            }
            settings.insert(name.to_lowercase(), (value.clone(), true));
        }

        for (name, (value, lenient)) in settings {
            if CONTROLLED.contains(&name.as_str())
                || tenant.is_some_and(|tenant| tenant.eq_ignore_ascii_case(&name))
            {
                return Err((
                    "0A000",
                    format!("pgcat sets \"{name}\" itself: it can't be a startup parameter"),
                ));
            }
            if let Some((_, why)) = IGNORED.iter().find(|(ignored, _)| *ignored == name) {
                startup.ignored.push(format!("\"{name}\": {why}"));
                continue;
            }
            // Names Postgres has, and placeholders like `app.user_id`, are
            // plain ASCII: pgcat writes them in its statements as they are.
            let plain = name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.' || b == b'$');
            if !plain || name.is_empty() || name.len() > MAX_NAME {
                let error = format!("pgcat can't set a setting named \"{name}\"");
                if !lenient {
                    return Err(("42602", error));
                }
                startup.ignored.push(error);
                continue;
            }
            match ServerParameters::tracked_name(&name) {
                Some(tracked) => startup.tracked.push((tracked.to_string(), value)),
                None => {
                    if lenient {
                        startup.lenient.push(name.clone());
                    }
                    startup.other.push((name, value));
                }
            }
        }
        Ok(startup)
    }

    /// Leave out `name`, a setting the server refused.
    pub fn remove(&mut self, name: &str) {
        self.other.retain(|(other, _)| other != name);
        self.lenient.retain(|other| other != name);
    }

    /// The values RESET returns to, as on Postgres: all the client's startup
    /// settings, but `application_name` when the server connection keeps
    /// pgcat's.
    pub fn defaults(
        &self,
        sync_application_name: bool,
        server_major: Option<u32>,
    ) -> Vec<(&str, &str)> {
        self.tracked
            .iter()
            .filter(|(name, _)| sync_application_name || name != "application_name")
            .chain(&self.other)
            // Left out at checkout too.
            .filter(|(name, value)| {
                name != "extra_float_digits" || !same_float_output(value, server_major)
            })
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .collect()
    }
}

/// Postgres's switches that take an argument, and those that don't: what
/// its getopt reads in `options`.
const SWITCHES_WITH_ARGUMENT: &str = "BcCDdfhkNprStvW-";
const SWITCHES: &str = "bEeFijlnOPsT";

/// The settings in an `options` startup parameter, and what's ignored in it:
/// split into arguments at unescaped whitespace, a backslash escaping the
/// character after it, then read as Postgres reads its switches. `-c
/// name=value`, `-cname=value` and `--name=value` are settings, with dashes
/// in the name read as underscores. Postgres's other switches (`-e`, `-B 64`,
/// ...) are ignored: they're mostly for the server as a whole.
#[allow(clippy::type_complexity)] // Settings and ignored switches, or the bad argument.
pub fn parse_options(
    options: &str,
) -> Result<(Vec<(String, String)>, Vec<String>), (&'static str, String)> {
    let mut settings = Vec::new();
    let mut ignored = Vec::new();
    let mut arguments = split_options(options).into_iter();
    while let Some(argument) = arguments.next() {
        // Postgres's getopt ends the switches at `--`.
        if argument == "--" {
            match arguments.next() {
                Some(argument) => return Err(invalid(&argument)),
                None => break,
            }
        }
        let Some(switches) = argument.strip_prefix('-').filter(|s| !s.is_empty()) else {
            return Err(invalid(&argument));
        };
        // Switches can be grouped, as in `-ec geqo=off`.
        for (at, switch) in switches.char_indices() {
            if SWITCHES.contains(switch) {
                ignored.push(format!("-{switch} in options"));
                continue;
            }
            if !SWITCHES_WITH_ARGUMENT.contains(switch) {
                return Err(invalid(&argument));
            }
            let rest = &switches[at + switch.len_utf8()..];
            let value = match (rest.is_empty(), switch) {
                (false, _) => rest.to_string(),
                (true, _) => match arguments.next() {
                    Some(value) => value,
                    None if switch == 'c' => {
                        return Err(("42601", "-c requires a value".to_string()))
                    }
                    None => return Err(invalid(&argument)),
                },
            };
            if switch != 'c' && switch != '-' {
                ignored.push(format!("-{switch} {value} in options"));
                break;
            }
            match value.split_once('=') {
                Some((name, value)) => settings.push((name.replace('-', "_"), value.to_string())),
                None => {
                    let switch = if switch == 'c' { "-c " } else { "--" };
                    return Err(("42601", format!("{switch}{value} requires a value")));
                }
            }
            break;
        }
    }
    Ok((settings, ignored))
}

/// Postgres's error for an argument that isn't a switch.
fn invalid(argument: &str) -> (&'static str, String) {
    (
        "42601",
        format!("invalid command-line argument for server process: {argument}"),
    )
}

/// `options` split as Postgres splits it (`pg_split_opts`).
fn split_options(options: &str) -> Vec<String> {
    let mut arguments = Vec::new();
    let mut chars = options.chars().peekable();
    loop {
        while chars.peek().is_some_and(|c| is_space(*c)) {
            chars.next();
        }
        if chars.peek().is_none() {
            return arguments;
        }
        let mut argument = String::new();
        while let Some(c) = chars.next() {
            match c {
                '\\' => argument.extend(chars.next()),
                c if is_space(c) => break,
                c => argument.push(c),
            }
        }
        arguments.push(argument);
    }
}

/// C's `isspace`.
fn is_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\x0b' | '\x0c' | '\r')
}

/// `value` as an expression of only ASCII letters and digits, which Postgres
/// reads the same in any client encoding, and with any
/// `standard_conforming_strings` or `backslash_quote`. pgcat reads each byte
/// of the startup packet as a char: they're sent back as those bytes, read
/// in the database's encoding, as Postgres reads startup parameters.
fn literal(value: &str) -> String {
    let bytes: Vec<u8> = match value.chars().all(|c| u32::from(c) <= 0xff) {
        true => value.chars().map(|c| u32::from(c) as u8).collect(),
        false => value.bytes().collect(),
    };
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!(
        "pg_catalog.convert_from(pg_catalog.decode('{hex}', 'hex'), \
        pg_catalog.getdatabaseencoding())"
    )
}

/// Whether statements the client sent, whose reply had a SET tag, may have
/// changed one of its startup settings, `names`: they name it, or say
/// DEFAULT, DISCARD or set_config, or are `SET SCHEMA`, `SET SESSION
/// CHARACTERISTICS` or `SET XML OPTION`, which set settings by other names.
/// A SET LOCAL of another setting doesn't make pgcat set them all again.
/// RESET and DISCARD ALL count by their tags.
pub fn may_change(sent: &[u8], names: &[(String, String)]) -> bool {
    let sent = sent.to_ascii_lowercase();
    let word_byte = |b: &u8| b.is_ascii_alphanumeric() || *b == b'_';
    let says = |word: &[u8]| {
        sent.windows(word.len()).enumerate().any(|(at, window)| {
            window == word
                && !at
                    .checked_sub(1)
                    .and_then(|at| sent.get(at))
                    .is_some_and(word_byte)
                && !sent.get(at + word.len()).is_some_and(word_byte)
        })
    };
    [
        "default",
        "discard",
        "set_config",
        "schema",
        "characteristics",
        "xml",
    ]
    .iter()
    .any(|word| says(word.as_bytes()))
        || names.iter().any(|(name, _)| says(name.as_bytes()))
}

/// The ParameterStatus Postgres sends for a reported setting given at
/// startup, for the ones pgcat can write as Postgres would.
pub fn reported(name: &str, value: &str) -> Option<(&'static str, String)> {
    let value = value.trim().to_ascii_lowercase();
    match name {
        "intervalstyle" => ["postgres", "postgres_verbose", "sql_standard", "iso_8601"]
            .contains(&value.as_str())
            .then_some(("IntervalStyle", value)),
        "default_transaction_read_only" => match value.as_str() {
            "on" | "true" | "yes" | "1" => Some(("default_transaction_read_only", "on".into())),
            "off" | "false" | "no" | "0" => Some(("default_transaction_read_only", "off".into())),
            _ => None,
        },
        _ => None,
    }
}

/// Whether statements the client sent, whose reply had a SET tag, may have
/// returned a setting to the server connection's default: a statement
/// starting with SET that says `TO DEFAULT` (or `= DEFAULT`), or `SET TIME
/// ZONE LOCAL`. Words, not parts of one, so `default_transaction_isolation`
/// doesn't count; nor does `UPDATE t SET c = DEFAULT`.
pub fn says_default(sent: &[u8]) -> bool {
    let sent = sent.to_ascii_lowercase();
    sent.split(|b| *b == b';' || *b == 0).any(|statement| {
        let words: Vec<&[u8]> = statement
            .split(|b| !(b.is_ascii_alphanumeric() || *b == b'_'))
            .filter(|word| !word.is_empty())
            .collect();
        words.first() == Some(&&b"set"[..])
            && (words.contains(&&b"default"[..])
                || words
                    .windows(3)
                    .any(|three| three == [&b"time"[..], &b"zone"[..], &b"local"[..]]))
    })
}

/// The statement that returns the client's startup settings, `defaults`, to
/// those the server connection's default replaced: those whose value isn't
/// the session's own (`SET` and pgcat set them for the session). Not
/// placeholders like `app.user_id`: `pg_settings` doesn't show them, so
/// nothing tells a reset one from one the client set to ''. Run outside any
/// transaction. Its operators are pg_catalog's, whatever the client's
/// search_path.
pub fn restore_query(defaults: &[(&str, &str)]) -> Option<String> {
    if defaults.is_empty() {
        return None;
    }
    let values: Vec<String> = defaults
        .iter()
        .map(|(name, value)| format!("({}, {})", literal(&name.to_lowercase()), literal(value)))
        .collect();
    Some(format!(
        "SELECT pg_catalog.set_config(d.name, d.value, false) IS NULL \
         FROM (VALUES {}) AS d(name, value) \
         JOIN pg_catalog.pg_settings s ON pg_catalog.lower(s.name) OPERATOR(pg_catalog.=) d.name \
         WHERE s.source OPERATOR(pg_catalog.<>) 'session'",
        values.join(", ")
    ))
}

/// Whether the server shows floats the same with the client's
/// `extra_float_digits`: on Postgres 12 and later any value above 0 means
/// the shortest exact text, as the default 1 does, so pgjdbc's 2 or 3 costs
/// no statement.
pub fn same_float_output(value: &str, server_major: Option<u32>) -> bool {
    let positive = value.trim().parse::<i32>().is_ok_and(|digits| digits > 0);
    positive && server_major.is_some_and(|major| major >= 12)
}

/// `name` as a quoted identifier.
fn identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The statement that takes a server connection from the settings `applied`
/// for the last client to the settings `wanted` by this one, if it needs
/// one: those no longer wanted are reset. The wanted ones are set with
/// `set_config`, which reads a value as a startup parameter would be read,
/// unless they're applied already and `known` to have been kept. Only
/// whether each is NULL comes back: a value the client's encoding can't
/// show would fail the statement.
pub fn apply_query(
    applied: &[(String, String)],
    wanted: &[(String, String)],
    known: bool,
) -> Option<String> {
    if known && applied == wanted {
        return None;
    }
    let mut query = String::new();
    for (name, _) in applied {
        if !wanted.iter().any(|(wanted, _)| wanted == name) {
            query.push_str(&format!("RESET {};", identifier(name)));
        }
    }
    if !wanted.is_empty() {
        let calls: Vec<String> = wanted
            .iter()
            .map(|(name, value)| {
                format!(
                    "pg_catalog.set_config({}, {}, false) IS NULL",
                    literal(name),
                    literal(value)
                )
            })
            .collect();
        query.push_str(&format!("SELECT {};", calls.join(", ")));
    }
    (!query.is_empty()).then_some(query)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn pairs(list: &[(&str, &str)]) -> Vec<(String, String)> {
        list.iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect()
    }

    fn startup(list: &[(&str, &str)]) -> HashMap<String, String> {
        pairs(list).into_iter().collect()
    }

    #[test]
    fn reported_settings_are_written_as_postgres_writes_them() {
        assert_eq!(
            reported("intervalstyle", "ISO_8601"),
            Some(("IntervalStyle", "iso_8601".to_string()))
        );
        assert_eq!(
            reported("default_transaction_read_only", "True"),
            Some(("default_transaction_read_only", "on".to_string()))
        );
        assert_eq!(reported("intervalstyle", "bogus"), None);
        assert_eq!(reported("work_mem", "4MB"), None);
    }

    #[test]
    fn test_options_are_read_as_postgres_reads_them() {
        let parse_options = |options: &str| parse_options(options).map(|(settings, _)| settings);
        assert_eq!(
            parse_options("-c geqo=off  -c statement_timeout=5min").unwrap(),
            pairs(&[("geqo", "off"), ("statement_timeout", "5min")])
        );
        assert_eq!(
            parse_options("--work-mem=7MB -cgeqo=off\t--search_path=a,\\ b").unwrap(),
            pairs(&[
                ("work_mem", "7MB"),
                ("geqo", "off"),
                ("search_path", "a, b")
            ])
        );
        assert_eq!(
            parse_options(r"-c application_name=a\\b\ c\=d -c x.y=").unwrap(),
            pairs(&[("application_name", r"a\b c=d"), ("x.y", "")])
        );
        assert_eq!(parse_options("   ").unwrap(), pairs(&[]));
    }

    #[test]
    fn test_options_postgres_refuses_are_refused() {
        let refused = |options: &str| parse_options(options).unwrap_err();
        assert_eq!(
            refused("-c work_mem"),
            ("42601", "-c work_mem requires a value".into())
        );
        assert_eq!(
            refused("--work-mem"),
            ("42601", "--work-mem requires a value".into())
        );
        assert_eq!(refused("-c"), ("42601", "-c requires a value".into()));
        assert_eq!(
            refused("foo"),
            (
                "42601",
                "invalid command-line argument for server process: foo".into()
            )
        );
        assert_eq!(refused("-- -c geqo=off").1, invalid("-c").1);
        assert!(parse_options("-c geqo=off --").is_ok());
        assert_eq!(refused("-x").1, invalid("-x").1);
        assert_eq!(refused("-B").1, invalid("-B").1);
    }

    #[test]
    fn test_postgres_other_switches_are_ignored() {
        let (settings, ignored) =
            parse_options("-e -B 100 -ec geqo=off -S1MB --work-mem=2MB").unwrap();
        assert_eq!(settings, pairs(&[("geqo", "off"), ("work_mem", "2MB")]));
        assert_eq!(
            ignored,
            vec![
                "-e in options",
                "-B 100 in options",
                "-e in options",
                "-S 1MB in options"
            ]
        );
    }

    #[test]
    fn test_startup_parameters_win_over_options() {
        let settings = StartupSettings::read(
            &startup(&[
                ("user", "u"),
                ("database", "d"),
                ("options", "-c DateStyle=German -c geqo=off -c work_mem=1MB"),
                ("work_mem", "2MB"),
                ("TimeZone", "UTC"),
                ("_pq_.something", "x"),
                ("replication", "false"),
            ]),
            None,
        )
        .unwrap();
        assert_eq!(
            settings.tracked,
            pairs(&[("DateStyle", "German"), ("TimeZone", "UTC")])
        );
        assert_eq!(
            settings.other,
            pairs(&[("geqo", "off"), ("work_mem", "2MB")])
        );
        // Only work_mem was a startup parameter of its own.
        assert_eq!(settings.lenient, vec!["work_mem"]);
    }

    #[test]
    fn test_settings_pgcat_controls_are_refused() {
        let refused = |options: &str, tenant: Option<&str>| {
            StartupSettings::read(&startup(&[("options", options)]), tenant).unwrap_err()
        };
        assert_eq!(refused("-c role=other", None).0, "0A000");
        assert_eq!(refused("-c session_authorization=other", None).0, "0A000");
        assert_eq!(
            refused("-c app.Tenant=other", Some("app.tenant")).0,
            "0A000"
        );
        assert!(StartupSettings::read(&startup(&[("options", "-c app.tenant=x")]), None).is_ok());
    }

    #[test]
    fn test_settings_postgres_reads_only_at_start_are_ignored() {
        let settings = StartupSettings::read(
            &startup(&[
                ("options", "-c log_connections=on -c geqo=off"),
                ("session_preload_libraries", "auto_explain"),
            ]),
            None,
        )
        .unwrap();
        assert_eq!(settings.other, pairs(&[("geqo", "off")]));
        assert_eq!(settings.ignored.len(), 2);
    }

    #[test]
    fn test_apply_query() {
        let a = pairs(&[("geqo", "off"), ("work_mem", "1MB")]);
        let b = pairs(&[("geqo", "it's\\")]);
        assert_eq!(apply_query(&a, &a, true), None);
        assert_eq!(apply_query(&[], &[], false), None);
        let set = |name: &str, value: &str| {
            format!(
                "pg_catalog.set_config({}, {}, false) IS NULL",
                literal(name),
                literal(value)
            )
        };
        assert_eq!(
            apply_query(&a, &a, false).unwrap(),
            format!("SELECT {}, {};", set("geqo", "off"), set("work_mem", "1MB"))
        );
        assert_eq!(
            apply_query(&a, &b, true).unwrap(),
            format!("RESET \"work_mem\";SELECT {};", set("geqo", "it's\\"))
        );
        assert_eq!(
            apply_query(&a, &[], true).unwrap(),
            "RESET \"geqo\";RESET \"work_mem\";"
        );
    }

    #[test]
    fn test_values_are_written_in_ascii_letters_and_digits() {
        let read = |hex: &str| {
            format!(
                "pg_catalog.convert_from(pg_catalog.decode('{hex}', 'hex'), \
                pg_catalog.getdatabaseencoding())"
            )
        };
        // The bytes C3 81 of a UTF-8 "\u{c1}", read by pgcat as two chars.
        assert_eq!(literal("\u{c3}\u{81}\\'"), read("c3815c27"));
        assert_eq!(literal("\u{3042}"), read("e38182"));
        assert_eq!(literal(""), read(""));
    }

    #[test]
    fn test_names_pgcat_cannot_write_are_refused_in_options_and_ignored_otherwise() {
        let long = "x.".to_string() + &"y".repeat(62);
        for name in [long.as_str(), "a\u{c1}", "a\"b", "a b"] {
            let options = format!("-c {}=1", name.replace(' ', "\\ "));
            let error = StartupSettings::read(&startup(&[("options", &options)]), None);
            assert_eq!(error.unwrap_err().0, "42602", "{name}");
            let settings = StartupSettings::read(&startup(&[(name, "1")]), None).unwrap();
            assert_eq!(settings.other, pairs(&[]), "{name}");
            assert_eq!(settings.ignored.len(), 1, "{name}");
        }
        let longest = "x.".to_string() + &"y".repeat(61);
        let settings = StartupSettings::read(&startup(&[(&longest, "1")]), None).unwrap();
        assert_eq!(settings.other.len(), 1);
    }

    #[test]
    fn test_settings_acting_in_the_pool_or_for_one_transaction_are_ignored() {
        let settings = StartupSettings::read(
            &startup(&[
                (
                    "options",
                    "-c idle_session_timeout=1000 -c transaction_isolation=serializable",
                ),
                ("transaction_read_only", "on"),
            ]),
            None,
        )
        .unwrap();
        assert_eq!(settings.other, pairs(&[]));
        assert_eq!(settings.ignored.len(), 3);
    }

    #[test]
    fn test_only_statements_that_may_change_a_startup_setting_count() {
        let names = pairs(&[("work_mem", "1MB"), ("app.user_id", "42")]);
        for sent in [
            "SET work_mem = '2MB'",
            "set Work_Mem to default",
            "SET app.user_id = 7",
            "SET geqo TO DEFAULT",
            "SET SCHEMA 'public'",
            "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
            "SET XML OPTION CONTENT",
            "SELECT set_config('x', 'y', false); SET LOCAL geqo = off",
            "DISCARD ALL",
        ] {
            assert!(may_change(sent.as_bytes(), &names), "{sent}");
        }
        for sent in [
            "SET LOCAL statement_timeout = '5s'",
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            "SET LOCAL default_transaction_isolation = 'serializable'",
            "SET LOCAL my_work_mem_x = 1",
            "SET calls.allowed = 1",
            "SELECT 1 UNION ALL SELECT 2; SET LOCAL geqo = off",
        ] {
            assert!(!may_change(sent.as_bytes(), &names), "{sent}");
        }
    }

    #[test]
    fn test_extra_float_digits_above_zero_show_the_same_on_postgres_12() {
        assert!(same_float_output("3", Some(14)));
        assert!(same_float_output("2", Some(12)));
        assert!(!same_float_output("0", Some(14)));
        assert!(!same_float_output("-1", Some(14)));
        assert!(!same_float_output("3", Some(11)));
        assert!(!same_float_output("3", None));
    }

    #[test]
    fn test_only_a_set_to_default_says_default() {
        assert!(says_default(b"SET work_mem TO DEFAULT"));
        assert!(says_default(b"set work_mem=default"));
        assert!(says_default(b"SET TIME ZONE LOCAL"));
        assert!(!says_default(
            b"SET default_transaction_isolation = 'serializable'"
        ));
        assert!(!says_default(b"INSERT INTO t DEFAULT VALUES"));
        assert!(!says_default(b"SELECT default_x FROM t"));
        assert!(!says_default(b"UPDATE t SET c = DEFAULT"));
        assert!(!says_default(
            b"INSERT INTO t VALUES (1) ON CONFLICT DO UPDATE SET c = DEFAULT"
        ));
        assert!(says_default(b"SELECT 1; SET work_mem TO DEFAULT"));
        assert!(!says_default(b"SET work_mem = '1MB'"));
    }

    #[test]
    fn test_restore_query_uses_pg_catalog_operators_and_hex_values() {
        assert_eq!(restore_query(&[]), None);
        let query = restore_query(&[("work_mem", "5MB")]).unwrap();
        assert!(query.contains("OPERATOR(pg_catalog.=)"));
        assert!(!query.contains("5MB"));
        assert!(query.contains(&literal("5MB")));
    }
}
