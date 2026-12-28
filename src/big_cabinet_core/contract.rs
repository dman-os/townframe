use crate::datum::Bundle;
use lexicon_contract::Contract;

#[test]
fn the_checked_in_contract_is_current() {
    let mut contracts = method_lexicon::builtin_contracts("big_cabinet_core");
    contracts.extend(
        Bundle::new(&crate::UNIVERSE, Vec::new())
            .contracts()
            .expect("the datums publish Lexicons"),
    );
    contracts.extend(
        crate::reference::node_type_libraries()
            .iter()
            .map(|library| Contract {
                lexicon: library.clone(),
                sidecar: None,
            }),
    );
    lexicon_contract::assert_current(env!("CARGO_MANIFEST_DIR"), contracts);
}
