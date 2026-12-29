// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Compiles the C bridge against the task's interface headers and links the shared libraries
// that the evaluator installs under /opt/infracraftbench (deploy.md Section 2).
use std::{env, path::PathBuf, process::Command};

fn main() {
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("OUT_DIR"));
    let manifest = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let interfaces = manifest.join("../../task/interfaces");
    let object = out.join("bridge.o");
    let status = Command::new("cc")
        .args(["-std=c11", "-O2", "-fPIC", "-Wall", "-Wextra", "-Wno-unused-parameter"])
        .arg("-I")
        .arg(&interfaces)
        .arg("-I")
        .arg(manifest.join("native"))
        .arg("-c")
        .arg(manifest.join("native/bridge.c"))
        .arg("-o")
        .arg(&object)
        .status()
        .expect("run cc");
    assert!(status.success(), "compiling native/bridge.c failed");
    let status = Command::new("ar")
        .arg("crs")
        .arg(out.join("libfennel_bridge.a"))
        .arg(&object)
        .status()
        .expect("run ar");
    assert!(status.success(), "archiving the bridge failed");
    let lib_dir = env::var("FENNEL_INFRACRAFTBENCH_LIB").unwrap_or_else(|_| "/opt/infracraftbench/lib".to_string());
    println!("cargo:rustc-link-search=native={}", out.display());
    println!("cargo:rustc-link-search=native={}", lib_dir);
    println!("cargo:rustc-link-lib=static=fennel_bridge");
    println!("cargo:rustc-link-lib=dylib=simaccel");
    println!("cargo:rustc-link-lib=dylib=simtok");
    println!("cargo:rustc-link-arg=-Wl,-rpath,{}", lib_dir);
    println!("cargo:rerun-if-changed=native/bridge.c");
    println!("cargo:rerun-if-changed=native/bridge.h");
    println!("cargo:rerun-if-env-changed=FENNEL_INFRACRAFTBENCH_LIB");
}
