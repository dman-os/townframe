#[test]
fn the_checked_in_contract_is_current() {
    let contracts = method_lexicon::builtin_contracts("big_automata_rpc_core");
    lexicon_contract::assert_current(env!("CARGO_MANIFEST_DIR"), contracts);
}
