use lexicon_contract::Contract;

#[test]
fn the_checked_in_contract_is_current() {
    // The registry's own datums are declared, and checked in, by `big_cartridges_core`.
    let [_, payloads] = crate::schema_groups();
    let contracts = payloads
        .registrations
        .into_iter()
        .map(|registration| Contract {
            lexicon: registration.lexicon,
            sidecar: registration.supplement,
        });
    lexicon_contract::assert_current(env!("CARGO_MANIFEST_DIR"), contracts);
}
