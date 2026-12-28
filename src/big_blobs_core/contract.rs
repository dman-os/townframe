use big_cabinet_core::datum::Bundle;

#[test]
fn the_checked_in_contract_is_current() {
    let mut contracts = method_lexicon::builtin_contracts("big_blobs_core");
    contracts.extend(
        Bundle::new(&crate::UNIVERSE, Vec::new())
            .contracts()
            .expect("the datums publish Lexicons"),
    );
    lexicon_contract::assert_current(env!("CARGO_MANIFEST_DIR"), contracts);
}
