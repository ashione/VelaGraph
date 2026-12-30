fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    #[cfg(feature = "rocksdb-profile")]
    build_profile();
}

#[cfg(feature = "rocksdb-profile")]
fn build_profile() {
    // Use the public C++ headers of the exact librocksdb-sys dependency.
    // The shim checks both header and linked versions before reading any fields.
    let dir = std::env::var_os("DEP_ROCKSDB_CARGO_MANIFEST_DIR")
        .expect("rocksdb-profile requires librocksdb-sys with source metadata");
    let include = std::path::PathBuf::from(dir).join("rocksdb/include");
    let source = "src/temporal_store/rocks_profile.cc";
    println!("cargo:rerun-if-changed={source}");
    println!("cargo:rerun-if-changed={}", include.display());
    cc::Build::new()
        .cpp(true)
        .std("c++20")
        .include(include)
        .file(source)
        .compile("velagraph_rocks_profile");
}
