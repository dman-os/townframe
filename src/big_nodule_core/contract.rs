use big_cabinet_core::datum::Bundle;
use big_cabinet_core::datum::Declaration;
use big_cabinet_core::datum::Universe;

#[test]
fn the_checked_in_contract_is_current() {
    let mut contracts = method_lexicon::builtin_contracts("big_nodule_core");
    // Not `config_universe`: it also holds the datums `big_cartridges_core` declares and checks in.
    let own = Universe::collect([
        Declaration::of::<crate::config::NoduleDevTakeover>().unwrap(),
        Declaration::of::<crate::config::MethodRoute>().unwrap(),
    ]);
    contracts.extend(
        Bundle::new(&own, Vec::new())
            .contracts()
            .expect("the datums publish Lexicons"),
    );
    lexicon_contract::assert_current(env!("CARGO_MANIFEST_DIR"), contracts);
}
