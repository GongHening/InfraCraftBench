// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Compiles the C bridge and links the SimAccel and simtok shared libraries.
use std::env;
use std::path::PathBuf;
use std::process::Command;

fn main() {
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("OUT_DIR is set by cargo"));
    let object = out.join("bridge.o");
    let status = Command::new("cc")
        .args(["-std=c11", "-O2", "-fPIC", "-Wall", "-I../../task/interfaces", "-Inative", "-c", "native/bridge.c", "-o"])
        .arg(&object)
        .status()
        .expect("running cc");
    assert!(status.success(), "compiling native/bridge.c failed");
    let status = Command::new("ar")
        .arg("crs")
        .arg(out.join("libjuniper_bridge.a"))
        .arg(&object)
        .status()
        .expect("running ar");
    assert!(status.success(), "archiving the bridge failed");
    println!("cargo:rustc-link-search=native={}", out.display());
    println!("cargo:rustc-link-search=native=/opt/infracraftbench/lib");
    println!("cargo:rustc-link-lib=static=juniper_bridge");
    println!("cargo:rustc-link-lib=dylib=simaccel");
    println!("cargo:rustc-link-lib=dylib=simtok");
    println!("cargo:rustc-link-arg=-Wl,-rpath,/opt/infracraftbench/lib");
    println!("cargo:rerun-if-changed=native/bridge.c");
    println!("cargo:rerun-if-changed=native/bridge.h");
}
