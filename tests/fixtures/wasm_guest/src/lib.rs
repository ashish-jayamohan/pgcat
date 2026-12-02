//! The module the wasm tests load. What it does depends on the statement.

#[cfg(not(feature = "router"))]
mod plugin {
    wit_bindgen::generate!({ path: "../../../wit", world: "plugin" });

    use pgcat::plugin::types::{Decision, Hooks, Plan};

    /// What `SELECT 9001` is rewritten to: it tells the builds apart.
    const REWRITE: &str = match cfg!(feature = "v2") {
        true => "SELECT 9102",
        false => "SELECT 9101",
    };

    fn plan(state: &str, hooks: Hooks) -> Option<Plan> {
        Some(Plan {
            state: state.as_bytes().to_vec(),
            hooks,
            appended_param_types: Vec::new(),
        })
    }

    fn decide(session: Session, statement: Statement) -> Verdict {
        let allow = |plan| Verdict { decision: Decision::Allow, plan };
        let rewrite = |sql: &str| Verdict { decision: Decision::Rewrite(sql.into()), plan: None };

        match statement.sql.as_str() {
            "SELECT 9001" => rewrite(REWRITE),
            "SELECT 9002" => Verdict {
                decision: Decision::Deny("wasm guest refused the statement".into()),
                plan: None,
            },
            // Never returns: pgcat's fuel stops it.
            "SELECT 9003" => loop {
                std::hint::black_box(());
            },
            // More memory than any test allows.
            "SELECT 9004" => rewrite(&"x".repeat(vec![0u8; 1 << 30].len())),
            "SELECT 9005" => panic!("wasm guest panicked"),
            "SELECT 9006" => rewrite("NOT SQL"),
            "SELECT 9007" => rewrite(&format!(
                "SELECT '{}'",
                session.tenant.as_deref().unwrap_or("none")
            )),
            "SELECT 9009" => allow(plan("mask", Hooks::ROWS)),
            "SELECT 9010, $1" => allow(plan("", Hooks::BEFORE_CHECKOUT | Hooks::BIND)),
            // A parameter of its own, after the client's: text (OID 25).
            "SELECT 9011, $1" => Verdict {
                decision: Decision::Rewrite("SELECT 9011, $1, $2".into()),
                plan: Some(Plan {
                    state: b"appended".to_vec(),
                    hooks: Hooks::BIND,
                    appended_param_types: vec![25],
                }),
            },
            "SELECT 9008" => allow(plan("short", Hooks::ROWS)),
            _ => allow(None),
        }
    }

    struct Guest_;

    impl Guest for Guest_ {
        fn on_query(session: Session, statement: Statement) -> Verdict {
            decide(session, statement)
        }

        fn on_parse(session: Session, statement: Statement) -> Verdict {
            decide(session, statement)
        }

        fn before_checkout(_: Session, _: Vec<u8>, params: Vec<Param>) -> Result<(), String> {
            match params.iter().any(|param| param.value.as_deref() == Some(b"forbidden")) {
                true => Err("wasm guest refused the parameter".into()),
                false => Ok(()),
            }
        }

        fn on_bind(
            _: Session,
            state: Vec<u8>,
            mut params: Vec<Param>,
        ) -> Result<Option<Vec<Param>>, String> {
            if state == b"appended" {
                params.push(Param { format: 0, value: Some(state) });
                return Ok(Some(params));
            }
            for param in &mut params {
                if param.value.as_deref() == Some(b"swap") {
                    param.value = Some(b"swapped".to_vec());
                    return Ok(Some(params));
                }
            }
            Ok(None)
        }

        fn on_rows(_: Session, state: Vec<u8>, batch: Batch) -> Result<Vec<Row>, String> {
            let masked = |row: Row| row.into_iter().map(|value| value.map(|_| b"***".to_vec()));
            Ok(batch
                .rows
                .into_iter()
                .map(|row| match state.as_slice() {
                    b"short" => Vec::new(),
                    _ => masked(row).collect(),
                })
                .collect())
        }
    }

    export!(Guest_);
}

#[cfg(feature = "router")]
mod router {
    wit_bindgen::generate!({ path: "../../../wit", world: "router" });

    struct Guest_;

    impl Guest for Guest_ {
        /// Integers by their remainder, text by its length; `nowhere` has no
        /// shard, `far` one past the last, and `loop` never returns.
        fn shard(key: Key, shards: u32) -> Option<u32> {
            Some(match key {
                Key::Int(key) => key.rem_euclid(shards.into()) as u32,
                Key::Uuid(key) => u32::from(key[0]) % shards,
                Key::Text(key) => match key.as_str() {
                    "nowhere" => return None,
                    "far" => shards,
                    "loop" => loop {
                        std::hint::black_box(());
                    },
                    key => key.len() as u32 % shards,
                },
            })
        }
    }

    export!(Guest_);
}
