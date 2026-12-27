use crate::node;

#[test]
fn the_checked_in_contract_is_current() {
    let mut contracts = method_lexicon::builtin_contracts("big_dispatch_core");
    contracts.extend([
        method_lexicon::contract::<node::GetNodeInfo>(),
        method_lexicon::contract::<node::ListAnchorships>(),
        method_lexicon::contract::<node::RequestAnchoringCall>(),
        method_lexicon::contract::<node::GetAnchorship>(),
    ]);
    lexicon_contract::assert_current(env!("CARGO_MANIFEST_DIR"), contracts);
}
