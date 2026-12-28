use lexicon_contract::Contract;

use crate::anchoring;
use crate::datum::Bundle;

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
    // The hosting service is reached over a peer session and not through dispatch, so its methods
    // are not built in.
    contracts.extend([
        method_lexicon::contract::<anchoring::RequestAnchoring>(),
        method_lexicon::contract::<anchoring::CompleteAnchoring>(),
        method_lexicon::contract::<anchoring::DiscoverHostedDevices>(),
    ]);
    lexicon_contract::assert_current(env!("CARGO_MANIFEST_DIR"), contracts);
}
