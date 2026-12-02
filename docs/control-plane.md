# The control plane

Several pgcat instances in front of the same databases are run as one with `pgcatctl`, which talks
to an HTTP API each instance serves. It does three things:

- `status`: what every instance runs.
- `push`: every instance runs a config file, and the [`.wasm` modules](wasm-modules.md) it names,
  once all of them accept it.
- `cutover`: a pool one instance [moves to new shards](../CONFIG.md#moving-a-pool-to-new-shards)
  is cut over on every instance at once.

The instances don't talk to each other. `pgcatctl` is run by a person or a deploy job, from a
machine that reaches all of them.

## Turning it on

```toml
[general]
control_port = 9931
control_token = "a long random string"
control_bundle_dir = "/var/lib/pgcat/bundles"   # only to push .wasm files
```

It is off unless `control_port` is set. Every request needs the token: whoever has it can replace
the config file. Without [`tls_certificate`](../CONFIG.md#tls_certificate) the API listens on the
loopback interface only, as the token would cross the network in the clear; with it, the API is
HTTPS on `host`.

Each instance needs:

- The same config file as the others: `pgcatctl` sends one file to all of them. So they listen on
  the same ports, and each gets its [`node_id`](../CONFIG.md#node_id) from `--node-id` (or the
  environment variable `NODE_ID`): the file's is ignored then. An instance started without it
  refuses a file with another `node_id` than it has.
- A config file pgcat can replace: it writes the new file next to it and renames it. The file
  ends up readable by pgcat's user only (mode `0600`), as it has passwords.

## pgcatctl

```
pgcatctl --nodes https://pgcat-1:9931,https://pgcat-2:9931 --token <control_token> <command>
```

`--nodes`, `--token` and `--ca-file` (authorities that sign the instances' certificates) can be
given as `PGCATCTL_NODES`, `PGCATCTL_TOKEN` and `PGCATCTL_CA_FILE`. An `http://` node has to be on
the loopback interface. Every command needs an answer from every node: list all of them, each
time.

| Command | |
|---|---|
| `status` | A line of JSON for each node: `node_id`, `version`, the SHA-256 of the `config` it runs and of the one it has `staged`, the databases it holds the clients of (`fenced`), and those it moves to new shards (`reshards`, with the state of each old shard). |
| `push <config> [--bundle <file.wasm>]...` | Every node checks the file; if one refuses it, none runs it. Then they run it, one after the other. A bundle is kept as `<control_bundle_dir>/<sha256>.wasm`: that is the `path` the config names it by. |
| `cutover <database> <config>` | See below. |

Why a node refuses a config is in that node's log. `push` is refused while a node is resharding.

## Cutting a pool over on every instance

Steps 1 to 4 of [Moving a pool to new shards](../CONFIG.md#moving-a-pool-to-new-shards) are the
same, with two differences: `push` the config that has the `reshard` section instead of `RELOAD`,
so every instance has it, and run `RESHARD START` on one instance only. Then:

5. Write the config the instances run from then on: the new shards as the pool's `shards`, no
   `reshard` section, nothing else changed in the pool.
6. `pgcatctl cutover <pool> <that config>`.

What it does: every instance checks the config, and holds the pool's clients (a fence). The
instance that moves the rows cuts over, and puts the config in place. Then every instance runs the
config and lets its clients go on, on the new shards. Clients usually wait for a fraction of a
second. A cutover gives up, and they go on, on the old shards, if they take more than 5 seconds to
give back the servers they hold, or the cutover itself more than 5 seconds.

An instance with `control_port` set refuses the admin command `RESHARD CUTOVER`: it would move
that instance's clients only.

**If it fails**, it says where the pool is:

| It ends with | The pool is | Do |
|---|---|---|
| `<pool> stays on its old shards` | on the old shards everywhere; clients go on, except on a node it lists as `still fenced` | Fix what it names, and run it again. |
| `<pool> is cut over, and not every node follows yet` | on the new shards; clients of the nodes that don't follow are held | Fix the node it names, and run it again. |
| `whether <pool> was cut over isn't known` | held everywhere | Run it again. |

Running it again is always safe: it does what is left to do.

**Fences.** A fenced pool's clients wait instead of getting a server. A fence holds through
`RELOAD`, `RESUME` and a restart: it is kept in `<config file>.fenced`, which stays behind as `{}`.
A pgcat that finds fences there and has no `control_port` doesn't start, as nothing would lift
them. Lifting a fence also resumes a pool paused with `PAUSE`.

A fence that outlives its cutover (the `pgcatctl` that asked for it died) is lifted by:

- the next `pgcatctl cutover` of that pool that succeeds, or
- `pgcatctl cutover` when no instance moves the pool any more (after `RESHARD ABORT`, say), if
  every instance runs the same config: it answers that there is nothing to cut over, and the
  clients go on. If they don't run one config, `push` one first.
- `POST /unfence` with the pool's name as the body, on that instance. Never while a cutover runs.

## The API

Every request carries `Authorization: Bearer <control_token>`. `pgcatctl` is its only intended
client; the requests are here to tell what a log line or a firewall rule is about.

| Request | Body | |
|---|---|---|
| `GET /status` | | What `pgcatctl status` prints. |
| `PUT /bundle` | a `.wasm` file | Keeps it; answers its path. |
| `PUT /config` | a config file | Checks and stages it; answers its SHA-256. `422` if it isn't valid. |
| `POST /apply/<sha256>` | | Runs the staged config. `409` if a resharding keeps a pool of it from running. |
| `POST /fence/<run>` | a pool's name | Holds its clients for that cutover run. |
| `POST /unfence/<run>` | a pool's name | Lifts that run's fence. |
| `POST /unfence` | a pool's name | Lifts every fence of the pool. |
| `POST /cutover/<sha256>/<run>` | a pool's name | Cuts the pool over under that run's fence, and puts the staged config in place. |
