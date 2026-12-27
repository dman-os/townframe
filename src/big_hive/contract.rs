#[test]
fn the_checked_in_contract_is_current() {
    let changed = method_lexicon::contract::<crate::keyhive_driver::KeyhiveChanged>();
    lexicon_contract::assert_current(env!("CARGO_MANIFEST_DIR"), [changed]);
}
