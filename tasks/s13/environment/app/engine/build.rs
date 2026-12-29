// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Compiles the C bridge against the SimAccel and simtok headers and links the shared libraries
// provisioned under /opt/infracraftbench (INFRACRAFTBENCH_LIB_DIR overrides the directory).
use std::{env, path::PathBuf, process::Command};

fn main() {
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("OUT_DIR"));
    let lib_dir = env::var("INFRACRAFTBENCH_LIB_DIR").unwrap_or_else(|_| "/opt/infracraftbench/lib".to_string());
    let object = out.join("bridge.o");
    let status = Command::new(env::var("CC").unwrap_or_else(|_| "cc".to_string()))
        .args(["-std=c11", "-O2", "-fPIC", "-Wall", "-I../task/interfaces", "-c", "native/bridge.c", "-o"])
        .arg(&object)
        .status()
        .expect("run C compiler");
    assert!(status.success(), "bridge.c failed to compile");
    let status = Command::new("ar")
        .arg("crs")
        .arg(out.join("libhalyard_bridge.a"))
        .arg(&object)
        .status()
        .expect("run ar");
    assert!(status.success(), "ar failed");
    println!("cargo:rustc-link-search=native={}", out.display());
    println!("cargo:rustc-link-search=native={}", lib_dir);
    println!("cargo:rustc-link-lib=static=halyard_bridge");
    println!("cargo:rustc-link-lib=dylib=simaccel");
    println!("cargo:rustc-link-lib=dylib=simtok");
    println!("cargo:rustc-link-arg=-Wl,-rpath,{}", lib_dir);
    println!("cargo:rerun-if-changed=native/bridge.c");
    println!("cargo:rerun-if-env-changed=INFRACRAFTBENCH_LIB_DIR");
}
