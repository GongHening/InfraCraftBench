// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
use std::{env, path::PathBuf, process::Command};
fn main() {
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    let object = out.join("bridge.o");
    assert!(Command::new("cc").args(["-std=c11", "-O2", "-fPIC", "-I../../interfaces", "-c", "native/bridge.c", "-o"])
        .arg(&object).status().unwrap().success(), "C ABI bridge compilation");
    assert!(Command::new("ar").arg("crs").arg(out.join("libcinder_bridge.a")).arg(object).status().unwrap().success());
    println!("cargo:rustc-link-search=native={}", out.display());
    println!("cargo:rustc-link-search=native=/opt/infracraftbench/lib");
    println!("cargo:rustc-link-lib=static=cinder_bridge");
    println!("cargo:rustc-link-lib=dylib=simaccel");
    println!("cargo:rustc-link-lib=dylib=simtok");
    println!("cargo:rustc-link-arg=-Wl,-rpath,/opt/infracraftbench/lib");
    println!("cargo:rerun-if-changed=native/bridge.c");
    println!("cargo:rerun-if-changed=../../interfaces/simaccel.h");
    println!("cargo:rerun-if-changed=../../interfaces/simtok.h");
}
