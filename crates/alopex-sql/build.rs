mod build_support;

use std::env;
use std::path::PathBuf;

use build_support::resolve_native_library;

// Build the Final_Sigma context classes from this toolchain's Unicode data.
// Only run characters can appear in a token. In A<c>Σ, an ignorable c
// preserves A's context. A cased, non-ignorable c supplies its own context.
fn write_sigma_context() {
    let mut ranges = Vec::<(u32, u32, bool)>::new();
    for value in 0..=char::MAX as u32 {
        let Some(c) = char::from_u32(value) else {
            continue;
        };
        if !c.is_alphanumeric() {
            continue;
        }
        if !format!("A{c}Σ").to_lowercase().ends_with('ς') {
            continue;
        }
        let cased = format!("{c}Σ").to_lowercase().ends_with('ς');
        if let Some((_, end, prev)) = ranges.last_mut() {
            if *end + 1 == value && *prev == cased {
                *end = value;
                continue;
            }
        }
        ranges.push((value, value, cased));
    }
    let output = PathBuf::from(env::var_os("OUT_DIR").unwrap()).join("sigma_context.rs");
    std::fs::write(output, format!("&{ranges:?}")).unwrap();
}

fn main() {
    write_sigma_context();
    println!("cargo:rerun-if-env-changed=NIM_SQL_PARSER_LIB_DIR");
    println!(
        "cargo:rerun-if-env-changed={}",
        build_support::ALLOW_LOCAL_BUILD_ENV
    );

    println!(
        "cargo:rerun-if-env-changed={}",
        build_support::SUPPLEMENT_SHA256_ENV
    );

    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let target = env::var("TARGET").expect("TARGET");
    let explicit_dir = env::var_os("NIM_SQL_PARSER_LIB_DIR");
    let resolved = resolve_native_library(&manifest_dir, &target, explicit_dir.as_deref())
        .unwrap_or_else(|cause| panic!("native parser resolution failed: {cause}"));

    let vendor_manifest = manifest_dir.join("nim-sql-parser/vendor/parser-vendor-manifest.json");
    println!("cargo:rerun-if-changed={}", vendor_manifest.display());
    println!(
        "cargo:rerun-if-changed={}",
        resolved.directory.join("CONTRACT_VERSION").display()
    );
    println!(
        "cargo:rerun-if-changed={}",
        resolved.directory.join("SHA256SUMS").display()
    );
    let supplement = resolved.directory.join(build_support::SUPPLEMENT_FILENAME);
    // Watching a nonexistent optional file makes Cargo rerun this script on
    // every build. Resolution already fails if a required supplement is absent.
    if supplement.is_file() {
        println!("cargo:rerun-if-changed={}", supplement.display());
    }
    println!("cargo:rerun-if-changed={}", resolved.library_path.display());

    println!(
        "cargo:rerun-if-changed={}",
        resolved.static_library_path.display()
    );
    println!(
        "cargo:rustc-link-search=native={}",
        resolved.directory.display()
    );
}
