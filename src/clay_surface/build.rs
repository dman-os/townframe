//! Collect the kit's documented module contracts, not arbitrary part names observed in a
//! guest's mutations. The host has no runtime dependency on the Dioxus component kit.
use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;

fn main() {
    let headless = "../clay_dioxus_kit/headless";
    println!("cargo:rerun-if-changed={headless}");
    let mut names = BTreeSet::new();
    for entry in fs::read_dir(headless).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_str().unwrap();
        // A component's tests may sit beside it, in `<name>_tests.rs`.
        if !name.ends_with(".rs") || name.ends_with("_tests.rs") {
            continue;
        }
        let source = fs::read_to_string(&path).unwrap();
        let parts: Vec<_> = source
            .lines()
            .filter_map(|line| line.strip_prefix("//! Public parts: "))
            .flat_map(str::split_ascii_whitespace)
            .collect();
        assert!(
            !parts.is_empty(),
            "missing part vocabulary in {}",
            path.display()
        );
        for part in parts {
            assert!(
                part.bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'),
                "invalid kit part {part:?}"
            );
            names.insert(part.to_owned());
        }
    }
    let out = PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
    fs::write(
        out.join("kit-exportparts"),
        names.into_iter().collect::<Vec<_>>().join(","),
    )
    .unwrap();
}
