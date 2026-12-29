// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Compiles the C bridge against the SimAccel and simtok headers of `task/interfaces` and links
//! the shared libraries installed under /opt/infracraftbench/lib.
use std::env;
use std::path::PathBuf;
use std::process::Command;

fn main() {
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("OUT_DIR is set by cargo"));
    let object = out.join("bridge.o");
    let compiler = env::var("CC").unwrap_or_else(|_| "cc".to_string());
    let status = Command::new(&compiler)
        .args(["-std=c11", "-O2", "-fPIC", "-Wall", "-I../../task/interfaces", "-c", "native/bridge.c", "-o"])
        .arg(&object)
        .status()
        .expect("run the C compiler");
    assert!(status.success(), "native/bridge.c failed to compile");
    let status = Command::new("ar")
        .arg("crs")
        .arg(out.join("liblfbridge.a"))
        .arg(&object)
        .status()
        .expect("run ar");
    assert!(status.success(), "ar failed");
    println!("cargo:rustc-link-search=native={}", out.display());
    println!("cargo:rustc-link-search=native=/opt/infracraftbench/lib");
    println!("cargo:rustc-link-lib=static=lfbridge");
    println!("cargo:rustc-link-lib=dylib=simaccel");
    println!("cargo:rustc-link-lib=dylib=simtok");
    println!("cargo:rustc-link-arg=-Wl,-rpath,/opt/infracraftbench/lib");
    println!("cargo:rerun-if-changed=native/bridge.c");
    println!("cargo:rerun-if-changed=../../task/interfaces/simaccel.h");
    println!("cargo:rerun-if-changed=../../task/interfaces/simtok.h");
    println!("cargo:rerun-if-env-changed=CC");
}
