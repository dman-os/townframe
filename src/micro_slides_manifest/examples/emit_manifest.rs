//! Write the slides manifest to the path given as the one argument: the `slides.manifest.json`
//! sidecar `x/daytxt-web.ts` places beside `slides.component.wasm`, generated from
//! `manifest()` so it cannot drift from the declaration.
fn main() {
    let path = std::env::args()
        .nth(1)
        .expect("usage: emit_manifest <output path>");
    std::fs::write(
        path,
        serde_json::to_vec(&micro_slides_manifest::sidecar()).unwrap(),
    )
    .unwrap();
}
