//! Runs `.wasm` modules: components that export a world of `wit/pgcat.wit`,
//! as a pool's `[plugins.wasm]` or its `sharding_function`.
//!
//! A module isn't trusted. It imports nothing, so all it can do is compute,
//! and every call runs in a new instance with its own fuel and memory: one
//! that loops, grows or crashes fails its call, and nothing else.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};

use log::{error, warn};
use once_cell::sync::Lazy;
use parking_lot::Mutex;
use serde::{de::Error as _, Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};
use wasmtime::component::{Component, InstancePre, Linker};
use wasmtime::{Config, Engine, Store, StoreLimits, StoreLimitsBuilder, Trap, UpdateDeadline};

use crate::sharding::Key;

/// The `plugin` world.
pub mod plugin {
    wasmtime::component::bindgen!({ path: "wit", world: "plugin" });
}

/// The `router` world.
pub mod router {
    wasmtime::component::bindgen!({ path: "wit", world: "router" });
}

/// A module of statement hooks.
pub type Plugin = Module<plugin::PluginPre<StoreLimits>>;

/// A module that routes sharding keys.
pub type Router = Module<router::RouterPre<StoreLimits>>;

/// The stack a call may use.
const STACK: usize = 512 << 10;

static ENGINE: Lazy<Engine> = Lazy::new(|| {
    let mut config = Config::new();
    // Nothing else stops a module that loops.
    config.consume_fuel(true);
    // Epoch interruption lets timed-out or cancelled async hook calls stop
    // promptly on their blocking thread instead of running until fuel runs out.
    config.epoch_interruption(true);
    config.max_wasm_stack(STACK);
    // Off, like everything a module doesn't need: less engine to trust.
    config.wasm_gc(false);
    Engine::new(&config).expect("the wasm engine's configuration is valid")
});

/// The compiled code of the modules in use, by SHA-256: a reload compiles
/// only what it hasn't seen.
static COMPILED: Lazy<Mutex<HashMap<String, Weak<Component>>>> = Lazy::new(Default::default);

/// A world of `wit/pgcat.wit`: a component that doesn't export it isn't one.
pub trait World: Sized {
    fn of(component: InstancePre<StoreLimits>) -> wasmtime::Result<Self>;
}

impl World for plugin::PluginPre<StoreLimits> {
    fn of(component: InstancePre<StoreLimits>) -> wasmtime::Result<Self> {
        Self::new(component)
    }
}

impl World for router::RouterPre<StoreLimits> {
    fn of(component: InstancePre<StoreLimits>) -> wasmtime::Result<Self> {
        Self::new(component)
    }
}

/// Where a module is, and what each call of it may use.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Source {
    /// The component's file.
    pub path: PathBuf,

    /// The file's SHA-256, in hex. A module that changes has another: the
    /// config changes with it, so a reload sees it.
    pub sha256: String,

    /// The fuel of a call: an instruction burns about one unit.
    #[serde(default = "Source::default_fuel")]
    pub fuel: u64,

    /// The most memory a call may use, in bytes.
    #[serde(default = "Source::default_memory_bytes")]
    pub memory_bytes: usize,
}

impl Source {
    pub fn default_fuel() -> u64 {
        10_000_000
    }

    pub fn default_memory_bytes() -> usize {
        64 << 20
    }

    fn load<W: World>(self) -> Result<Module<W>, String> {
        let at = |why: String| format!("{}: {}", self.path.display(), why);
        let bytes = std::fs::read(&self.path).map_err(|err| at(err.to_string()))?;
        let sha256 = format!("{:x}", Sha256::digest(&bytes));
        if sha256 != self.sha256 {
            return Err(at(format!("its sha256 is {sha256}, not {}", self.sha256)));
        }

        let compiled = compiled(sha256, &bytes).map_err(at)?;
        // No imports are linked: a module that wants any doesn't load.
        let world = Linker::new(&ENGINE)
            .instantiate_pre(&compiled)
            .and_then(W::of)
            .map_err(|err| at(format!("{err:#}")))?;
        Ok(Module(Arc::new(Loaded {
            source: self,
            world,
            _compiled: compiled,
        })))
    }
}

/// The compiled code of the component `bytes`, whose SHA-256 is `sha256`.
fn compiled(sha256: String, bytes: &[u8]) -> Result<Arc<Component>, String> {
    compiled_with(sha256, || {
        Component::new(&ENGINE, bytes).map_err(|err| format!("{err:#}"))
    })
}

fn compiled_with(
    sha256: String,
    compile: impl FnOnce() -> Result<Component, String>,
) -> Result<Arc<Component>, String> {
    {
        let mut compiled = COMPILED.lock();
        compiled.retain(|_, component| component.strong_count() > 0);
        if let Some(component) = compiled.get(&sha256).and_then(Weak::upgrade) {
            return Ok(component);
        }
    }
    // Compile outside the lock so concurrent loads do not stall behind one
    // module's compilation. If another thread compiled the same bytes in the
    // meantime, keep its component so callers still share one copy.
    let component = Arc::new(compile()?);
    let mut compiled = COMPILED.lock();
    if let Some(existing) = compiled.get(&sha256).and_then(Weak::upgrade) {
        return Ok(existing);
    }
    compiled.insert(sha256, Arc::downgrade(&component));
    Ok(component)
}

/// A loaded module of the world `W`. A config has it as its [`Source`], and
/// reading the config loads it: one whose module doesn't load doesn't parse.
/// Two are equal if their sources are.
pub struct Module<W>(Arc<Loaded<W>>);

struct Loaded<W> {
    source: Source,
    world: W,
    /// Kept in `COMPILED` for as long as a config or a statement uses it.
    _compiled: Arc<Component>,
}

/// Marks an async wasm call as cancelled and advances the engine epoch when
/// dropped unless disarmed, so a timed-out or cancelled future stops the
/// blocking thread promptly.
struct CancelGuard(Option<Arc<AtomicBool>>);

impl CancelGuard {
    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for CancelGuard {
    fn drop(&mut self) {
        if let Some(cancelled) = self.0.take() {
            cancelled.store(true, Ordering::SeqCst);
            ENGINE.increment_epoch();
        }
    }
}

impl<W> Module<W> {
    /// Calls the module, in a new instance, within its fuel and memory.
    /// `Err` is why the call failed, in words a client may read.
    pub fn call<T>(
        &self,
        call: impl FnOnce(&W, &mut Store<StoreLimits>) -> wasmtime::Result<T>,
    ) -> Result<T, String> {
        self.call_with_cancel(None, call)
    }

    /// Calls the module on tokio's blocking thread pool so it does not stall
    /// async workers. Dropping the returned future interrupts the running call
    /// via wasmtime's epoch mechanism instead of letting it run in the
    /// background.
    pub async fn call_async<T, F>(&self, call: F) -> Result<T, String>
    where
        W: Send + Sync + 'static,
        T: Send + 'static,
        F: FnOnce(&W, &mut Store<StoreLimits>) -> wasmtime::Result<T> + Send + 'static,
    {
        let module = self.clone();
        let cancelled = Arc::new(AtomicBool::new(false));
        let guard = CancelGuard(Some(cancelled.clone()));
        let result =
            tokio::task::spawn_blocking(move || module.call_with_cancel(Some(cancelled), call))
                .await;
        guard.disarm();
        match result {
            Ok(result) => result,
            Err(err) => {
                error!(
                    "wasm module {} task failed: {err}",
                    self.0.source.path.display()
                );
                Err("the wasm module failed".into())
            }
        }
    }

    fn call_with_cancel<T>(
        &self,
        cancelled: Option<Arc<AtomicBool>>,
        call: impl FnOnce(&W, &mut Store<StoreLimits>) -> wasmtime::Result<T>,
    ) -> Result<T, String> {
        let Loaded { source, world, .. } = &*self.0;
        let limits = StoreLimitsBuilder::new()
            .memory_size(source.memory_bytes)
            .memories(1)
            .instances(4)
            .tables(4)
            .table_elements(1 << 20)
            .build();
        let mut store = Store::new(&ENGINE, limits);
        store.limiter(|limits| limits);
        // What it returns is copied out: no more than its memory holds,
        // however often it returns the same bytes.
        store.set_hostcall_fuel(source.memory_bytes);

        // Arm the epoch deadline before checking the cancellation flag so an
        // epoch bump from a concurrent cancellation cannot be missed.
        store.set_epoch_deadline(1);
        match cancelled {
            Some(ref flag) => {
                let cb_flag = flag.clone();
                store.epoch_deadline_callback(move |_| {
                    if cb_flag.load(Ordering::Acquire) {
                        Ok(UpdateDeadline::Interrupt)
                    } else {
                        Ok(UpdateDeadline::Continue(1))
                    }
                });
                if flag.load(Ordering::SeqCst) {
                    // These interrupted errors are only produced after the caller dropped
                    // the future, so nothing reads them.
                    return Err("the wasm module was interrupted".into());
                }
            }
            None => {
                store.epoch_deadline_callback(|_| Ok(UpdateDeadline::Continue(1)));
            }
        }

        let called = store.set_fuel(source.fuel).and_then(|()| {
            // The engine counts the module's stack, not what's left of the
            // thread's: make sure of it.
            stacker::maybe_grow(2 * STACK, 4 * STACK, || call(world, &mut store))
        });
        called.map_err(|err| {
            // This interrupted error is only produced after the caller dropped
            // the future, so nothing reads it.
            if cancelled
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::Acquire))
                && matches!(err.downcast_ref(), Some(Trap::Interrupt))
            {
                warn!("wasm module {}: interrupted", source.path.display());
                return "the wasm module was interrupted".into();
            }
            warn!(
                "wasm module {}: {}",
                source.path.display(),
                err.root_cause()
            );
            let why = match err.downcast_ref() {
                Some(Trap::OutOfFuel) => "ran out of fuel",
                Some(_) => "crashed",
                None => "failed",
            };
            format!("the wasm module {why}")
        })
    }
}

impl Router {
    /// The shard of `key` among `shards`, if the module gives it one of them.
    pub fn shard(&self, key: &Key, shards: usize) -> Option<usize> {
        let key = match key {
            Key::Int(key) => router::Key::Int(*key),
            Key::Uuid(key) => router::Key::Uuid(key.as_bytes().to_vec()),
            Key::Text(key) => router::Key::Text(key.clone()),
        };
        let shard = self.call(|router, store| {
            let router = router.instantiate(&mut *store)?;
            let shard = router.call_shard(store, &key, shards as u32)?;
            match shard {
                Some(shard) if shard as usize >= shards => {
                    wasmtime::bail!("shard {shard} isn't one of the pool's {shards}")
                }
                shard => Ok(shard),
            }
        });
        shard.ok().flatten().map(|shard| shard as usize)
    }
}

impl<W> Clone for Module<W> {
    fn clone(&self) -> Self {
        Module(self.0.clone())
    }
}

impl<W> PartialEq for Module<W> {
    fn eq(&self, other: &Self) -> bool {
        self.0.source == other.0.source
    }
}

impl<W> Eq for Module<W> {}

impl<W> Hash for Module<W> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.source.hash(state)
    }
}

impl<W> std::fmt::Debug for Module<W> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.source.fmt(f)
    }
}

impl<W> Serialize for Module<W> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.source.serialize(serializer)
    }
}

impl<'de, W: World> Deserialize<'de> for Module<W> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut source = Source::deserialize(deserializer)?;
        // Written in either case, it's the same module: the same config.
        source.sha256.make_ascii_lowercase();
        source.load().map_err(D::Error::custom)
    }
}

/// The module the tests load: see `tests/fixtures/wasm_guest`.
#[cfg(test)]
#[path = "../tests/fixtures/wasm_guest_build.rs"]
pub(crate) mod guest;

/// The config of the test module's `build`: what a section naming it says.
#[cfg(test)]
pub(crate) fn test_source(build: &'static str) -> String {
    let (path, sha256) = guest::component(build);
    format!("path = {path:?}\nsha256 = {sha256:?}\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn load<W: World>(source: &str) -> Result<Module<W>, String> {
        toml::from_str(source).map_err(|err| err.to_string())
    }

    #[test]
    fn a_config_holds_its_module_loaded() {
        let source = test_source("plugin");
        let module: Plugin = load(&source).unwrap();
        assert_eq!(module.0.source.fuel, Source::default_fuel());

        // It's written back as it was read, and equal to itself read again.
        let written = toml::to_string(&module).unwrap();
        assert!(written.starts_with(&source), "{written}");
        let again: Plugin = load(&written).unwrap();
        assert_eq!(module, again);
        assert!(Arc::ptr_eq(&module.0._compiled, &again.0._compiled));

        // Its limits are part of what it is: a pool with others is another pool.
        let limited: Plugin = load(&format!("{source}fuel = 5")).unwrap();
        assert_ne!(module, limited);
        assert!(Arc::ptr_eq(&module.0._compiled, &limited.0._compiled));
    }

    #[test]
    fn a_module_that_is_not_what_the_config_says_does_not_load() {
        let (path, sha256) = guest::component("plugin");
        let refused = |path: &std::path::Path, sha256: &str| {
            load::<plugin::PluginPre<StoreLimits>>(&format!("path = {path:?}\nsha256 = {sha256:?}"))
                .map(|_| ())
                .unwrap_err()
        };

        let missing = refused(std::path::Path::new("no/such.wasm"), &sha256);
        assert!(missing.contains("no/such.wasm"), "{missing}");

        let changed = refused(&path, &"0".repeat(64));
        assert!(
            changed.contains(&format!("its sha256 is {sha256}")),
            "{changed}"
        );

        // A module of another world.
        let (router, router_sha256) = guest::component("router");
        let other = refused(&router, &router_sha256);
        assert!(other.contains("no export"), "{other}");

        // Not a component.
        let text = path.with_file_name("not_a_component.wasm");
        std::fs::write(&text, "SELECT 1").unwrap();
        refused(&text, &format!("{:x}", Sha256::digest("SELECT 1")));

        // A misspelled setting.
        let misspelled = load::<plugin::PluginPre<StoreLimits>>(&format!(
            "path = {path:?}\nsha256 = {sha256:?}\nfule = 1"
        ));
        assert!(misspelled.is_err());
    }

    #[test]
    fn a_key_is_on_the_shard_its_router_says_or_on_none() {
        let router: Router = load(&test_source("router")).unwrap();
        assert_eq!(router.shard(&Key::Int(-1), 4), Some(3));
        let id = uuid::Uuid::from_bytes([6; 16]);
        assert_eq!(router.shard(&Key::Uuid(id), 4), Some(2));
        assert_eq!(router.shard(&Key::Text("ab".into()), 4), Some(2));

        // No shard, one the pool doesn't have, and no answer.
        for key in ["nowhere", "far", "loop"] {
            assert_eq!(router.shard(&Key::Text(key.into()), 4), None, "{key}");
        }
    }

    #[test]
    fn compiled_code_is_dropped_with_the_last_module_that_uses_it() {
        // The test module with a custom section added: code no other test has.
        let (path, _) = guest::component("plugin");
        let mut bytes = std::fs::read(path).unwrap();
        bytes.extend([0, 5, 4, b't', b'e', b's', b't']);
        let sha256 = format!("{:x}", Sha256::digest(&bytes));

        let first = compiled(sha256.clone(), &bytes).unwrap();
        let second = compiled(sha256.clone(), &bytes).unwrap();
        assert!(Arc::ptr_eq(&first, &second));

        let code = Arc::downgrade(&first);
        drop((first, second));
        assert!(code.upgrade().is_none());
        // The next module that loads forgets it.
        let _ = guest::component("router");
        load::<router::RouterPre<StoreLimits>>(&test_source("router")).unwrap();
        assert!(!COMPILED.lock().contains_key(&sha256));
    }

    #[test]
    fn compilation_releases_global_lock_and_deduplicates() {
        let (path, _) = guest::component("plugin");
        let base = std::fs::read(path).unwrap();
        let make_variant = |tag: &[u8]| {
            let mut bytes = base.clone();
            bytes.extend(tag);
            let sha256 = format!("{:x}", Sha256::digest(&bytes));
            (bytes, sha256)
        };
        let (other_bytes, other_sha) = make_variant(&[0, 7, 6, b'r', b'a', b'c', b'e', b'_', b'0']);
        let (probe_bytes, probe_sha) = make_variant(&[0, 7, 6, b'r', b'a', b'c', b'e', b'_', b'1']);
        let (race_bytes, race_sha) = make_variant(&[0, 7, 6, b'r', b'a', b'c', b'e', b'_', b'2']);
        let other = compiled(other_sha.clone(), &other_bytes).unwrap();

        // COMPILED is not held while compiling: a lookup of another module
        // from inside the compile step would otherwise deadlock, as the lock
        // is not reentrant.
        let _probe = compiled_with(probe_sha, || {
            let looked_up = compiled(other_sha.clone(), &other_bytes).unwrap();
            assert!(Arc::ptr_eq(&other, &looked_up));
            Component::new(&ENGINE, &probe_bytes).map_err(|err| format!("{err:#}"))
        })
        .unwrap();

        // Two-thread dedup check: both threads enter compile concurrently
        // without assertions before the barrier, then share one Arc<Component>.
        let barrier = std::sync::Barrier::new(2);
        let (first, second) = std::thread::scope(|scope| {
            let run = || {
                compiled_with(race_sha.clone(), || {
                    barrier.wait();
                    Component::new(&ENGINE, &race_bytes).map_err(|err| format!("{err:#}"))
                })
                .unwrap()
            };
            let a = scope.spawn(run);
            let b = scope.spawn(run);
            (a.join().unwrap(), b.join().unwrap())
        });
        assert!(Arc::ptr_eq(&first, &second));
    }

    #[tokio::test]
    async fn a_cancelled_async_call_stops_its_blocking_task_promptly() {
        let module: Plugin =
            load(&format!("{}fuel = 1000000000000", test_source("plugin"))).unwrap();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
        struct NotifyOnDrop(Option<tokio::sync::oneshot::Sender<()>>);
        impl Drop for NotifyOnDrop {
            fn drop(&mut self) {
                if let Some(tx) = self.0.take() {
                    let _ = tx.send(());
                }
            }
        }
        let probe = NotifyOnDrop(Some(done_tx));
        let session = plugin::pgcat::plugin::types::Session {
            database: "db".into(),
            user: "user".into(),
            tenant: None,
        };
        let statement = plugin::pgcat::plugin::types::Statement {
            sql: "SELECT 9003".into(),
            param_types: Vec::new(),
            client_params: 0,
        };

        let timed = tokio::time::timeout(
            std::time::Duration::from_millis(50),
            module.call_async(move |plugin, store| {
                let _probe = probe;
                let plugin = plugin.instantiate(&mut *store)?;
                plugin.call_on_query(store, &session, &statement)
            }),
        )
        .await;
        assert!(timed.is_err(), "infinite loop must time out");

        tokio::time::timeout(std::time::Duration::from_secs(5), done_rx)
            .await
            .expect("cancelled wasm call must stop promptly on its blocking thread")
            .unwrap();
    }
}
