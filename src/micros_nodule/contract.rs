#[test]
fn the_checked_in_contract_is_current() {
    let contracts = [
        method_lexicon::contract::<crate::Handles>(),
        method_lexicon::contract::<crate::AwaitHandles>(),
    ];
    lexicon_contract::assert_current(env!("CARGO_MANIFEST_DIR"), contracts);
}
