pub mod props_manifest;

fn main() {
    let directory =
        std::path::PathBuf::from(std::env::args_os().nth(1).expect("package directory"));
    for (name, manifest) in [
        ("supplier", props_manifest::supplier()),
        ("cards", props_manifest::provider()),
    ] {
        let mut sidecar = clay_mdk::Sidecar::new(format!("dayframe.{name}"), 1, manifest);
        if name == "supplier" {
            sidecar = sidecar.with_authority("org.example.clay.cards");
        }
        sidecar.validate().unwrap();
        std::fs::write(
            directory.join(format!("{name}.manifest.json")),
            serde_json::to_vec(&sidecar).unwrap(),
        )
        .unwrap();
    }
}
