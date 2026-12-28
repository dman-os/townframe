use big_cabinet_core::datum::Bundle;
use big_cabinet_core::datum::Universe;

#[test]
fn the_checked_in_contract_is_current() {
    let mut contracts = method_lexicon::builtin_contracts("big_cartridges_core");
    let config = Universe::collect(crate::config::config_declarations());
    for universe in [&crate::registry::registry_universe(), &config] {
        contracts.extend(
            Bundle::new(universe, Vec::new())
                .contracts()
                .expect("the datums publish Lexicons"),
        );
    }
    lexicon_contract::assert_current(env!("CARGO_MANIFEST_DIR"), contracts);
}
