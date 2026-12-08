# Wasm modules

A pgcat built with the `wasm` feature (`cargo build --release --features wasm`) runs `.wasm`
modules in two places:

- `[plugins.wasm]`: a pool's statements go through the module, which allows, refuses or rewrites
  each, and can ask for its Binds and its rows.
- `[pools.<pool_name>.sharding_function.wasm]`: the module says which shard a sharding key is on.

A pgcat built without the feature refuses a config that has either.

## What a module is

A component (the WebAssembly Component Model) that exports a world of
[`wit/pgcat.wit`](../wit/pgcat.wit): `plugin` or `router`. That file is the contract: every
function, its arguments and what it returns are described there.

A module is not trusted:

- It imports nothing: no clock, no files, no network. A module that imports anything isn't loaded.
- Every call runs in a new instance. A module keeps nothing between calls. What a statement's later
  hooks need goes in its plan's `state` (at most 64 KiB), which pgcat hands back to them.
- A call has `fuel` (about one unit per instruction) and `memory_bytes`. One that runs out of
  either, or crashes, fails its own call and nothing else.

`[plugins.wasm]` hooks run off the async worker threads and obey the pool's `plugin_hook_timeout`:
a call that exceeds it is interrupted and fails its statement with `PH001`. `sharding_function.wasm`
is bounded by `fuel` and `memory_bytes`. Each call running at once can use `memory_bytes`, so size
both for your traffic.

## Statement hooks

```toml
[plugins.wasm]                # every pool, or [pools.<pool_name>.plugins.wasm] for one
path = "/etc/pgcat/policy.wasm"
sha256 = "77a63f82..."        # of the file, in hex
fuel = 10000000               # default
memory_bytes = 67108864       # default: 64 MiB
```

The section turns the module on: there is no `enabled`. A pool has one module, and needs
`query_parser_enabled`.

| The module | The client gets |
|---|---|
| allows | the statement's result |
| rewrites | the result of the SQL it returned |
| denies, or a later hook returns an error | an error with the module's message, SQLSTATE `42501` |
| times out (`plugin_hook_timeout`) | an error with SQLSTATE `PH001`, and the running call is interrupted |
| fails: out of fuel or memory, a crash, a rewrite that isn't SQL | an error such as `plugin error: the wasm module ran out of fuel`: SQLSTATE `42501` from `on-query` and `on-parse`, as for every plugin, and `XX000` from the later hooks. The details are in pgcat's log. |

Either way the session goes on.

The module reads and writes SQL text. A rewrite can add parameters after the client's
(`appended-param-types`); `on-bind` supplies their values.

**Changing the module.** Put the new file in place, change `path` or `sha256`, and `RELOAD`
(or `pgcatctl push --bundle`, see [the control plane](control-plane.md)). Sessions stay open. A
statement keeps the module that planned it, so a prepared statement uses the new module when it is
planned again, never halfway through. A reload whose `sha256` doesn't match the file keeps the
config pgcat had.

## Shard routing

```toml
[pools.sharded_db.sharding_function.wasm]
path = "/etc/pgcat/router.wasm"
sha256 = "eb4b391a..."
```

The module exports `shard(key, shards) -> option<u32>`. `fuel` and `memory_bytes` apply as above.

- The answer must depend only on the key and the number of shards. Every pgcat instance, and
  every call, has to send a key to the same shard.
- A key the module returns no shard for, or a shard that doesn't exist, or a call that fails, has
  no shard. Its statement is refused with SQLSTATE `0A000` and the session goes on.
  `SET SHARDING KEY` to such a key is refused, and the session stays on the shard it had.
- A pool with one shard uses it, whatever the module says.
- While a pool [moves to new shards](../CONFIG.md#moving-a-pool-to-new-shards), a row whose key
  has no shard among the new ones fails the move.

## Building one

[`tests/fixtures/wasm_guest`](../tests/fixtures/wasm_guest) is a module in Rust that exports both
worlds, with `wit-bindgen`. Build it for `wasm32-unknown-unknown`, then make the core module a
component (`wasm-tools component new`, or the `wit-component` crate as
`tests/fixtures/wasm_guest_build.rs` does). Any language that builds components works.

`cargo run --features wasm --example wasm_guest` builds the test module and prints each build's
file and SHA-256.
