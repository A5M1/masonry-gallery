use std::env;
use std::fs;
use std::path::{Path, PathBuf};

fn profile_dir() -> PathBuf {
    let manifest = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let workspace = manifest
        .parent()
        .expect("tdb-editor must live inside the rust workspace");
    let target = env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| workspace.join("target"));
    target.join(env::var("PROFILE").unwrap_or_else(|_| "release".to_string()))
}

fn find_release_artifact(name: &str) -> PathBuf {
    let manifest = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let workspace = manifest
        .parent()
        .expect("tdb-editor must live inside the rust workspace");
    let target = env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| workspace.join("target"));
    let release = target.join("release").join(name);
    if release.is_file() {
        return release;
    }
    let profile = profile_dir().join(name);
    if profile.is_file() {
        return profile;
    }
    panic!(
        "missing {}; run `cargo build --release --lib -p galleria` (or `make rust-lib`) first",
        name
    );
}

fn main() {
    let import_lib = find_release_artifact(if cfg!(windows) {
        "galleria.dll.lib"
    } else {
        "libgalleria.so"
    });
    let dll = find_release_artifact(if cfg!(windows) {
        "galleria.dll"
    } else {
        "libgalleria.so"
    });

    let search_dir: &Path = import_lib.parent().expect("import library has no parent");
    println!("cargo:rustc-link-search=native={}", search_dir.display());
    if cfg!(windows) {
        println!("cargo:rustc-link-arg={}", import_lib.display());
    } else {
        println!("cargo:rustc-link-arg=-Wl,-rpath,$ORIGIN");
        println!("cargo:rustc-link-lib=dylib=galleria");
    }


    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR"));
    if let Some(dir) = out_dir.ancestors().nth(3) {
        let dest = dir.join(dll.file_name().expect("DLL has a file name"));
        if dest != dll {
            let _ = fs::copy(&dll, &dest);
        }
    }

    println!("cargo:rerun-if-changed={}", import_lib.display());
    println!("cargo:rerun-if-changed={}", dll.display());
}
