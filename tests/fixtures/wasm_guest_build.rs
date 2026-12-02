//! Builds the module the wasm tests load (`tests/fixtures/wasm_guest`) as a
//! component. Needs the `wasm32-unknown-unknown` target:
//! `rustup target add wasm32-unknown-unknown`.
//!
//! As an example (`cargo run --example wasm_guest`), prints each build's
//! name, file and SHA-256: the end-to-end tests read them.
#![allow(dead_code)]

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{LazyLock, Mutex};

use sha2::{Digest, Sha256};

/// The crate's cargo features that make a different module.
pub const BUILDS: [&str; 3] = ["plugin", "v2", "router"];

static BUILT: LazyLock<Mutex<HashMap<&str, (PathBuf, String)>>> = LazyLock::new(Mutex::default);

/// The file and SHA-256 of the component `build` of the test module, built
/// the first time it's asked for.
pub fn component(build: &'static str) -> (PathBuf, String) {
    let mut built = BUILT.lock().unwrap();
    built.entry(build).or_insert_with(|| compile(build)).clone()
}

fn compile(build: &str) -> (PathBuf, String) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let out = root.join("target/wasm_guest");
    let mut cargo = Command::new(env!("CARGO"));
    cargo
        .args(["build", "--release", "--target", "wasm32-unknown-unknown"])
        .arg("--manifest-path")
        .arg(root.join("tests/fixtures/wasm_guest/Cargo.toml"))
        .arg("--target-dir")
        .arg(out.join(build))
        // Flags meant for pgcat's own build, such as coverage's.
        .env_remove("RUSTFLAGS")
        .env_remove("CARGO_ENCODED_RUSTFLAGS");
    if build != "plugin" {
        cargo.args(["--features", build]);
    }
    let status = cargo.status().expect("cargo runs");
    assert!(status.success(), "the wasm test module doesn't build");

    let module = out
        .join(build)
        .join("wasm32-unknown-unknown/release/wasm_guest.wasm");
    let component = wit_component::ComponentEncoder::default()
        .module(&std::fs::read(module).unwrap())
        .unwrap()
        .encode()
        .unwrap();
    let file = out.join(format!("{build}.wasm"));
    std::fs::write(&file, &component).unwrap();
    (file, format!("{:x}", Sha256::digest(&component)))
}

fn main() {
    for build in BUILDS {
        let (file, sha256) = component(build);
        println!("{build} {} {sha256}", file.display());
    }
}
