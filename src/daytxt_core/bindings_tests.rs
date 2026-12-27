use clay_mdk::Entrypoints;

use super::*;

fn request(binding: &str, necessity: Necessity, resolution: BindingResolution) -> Request {
    Request {
        binding: binding.into(),
        contract: nsid("tallies"),
        access: Some(Access::Write),
        necessity,
        resolution,
        min_revision: None,
    }
}

fn manifest(requests: Vec<Request>) -> MicroManifest {
    MicroManifest {
        entrypoints: Entrypoints::micro_client(),
        endpoints: BTreeMap::new(),
        requires: vec![],
        configuration_requests: vec![],
        schemas: vec![],
        schema_requests: vec![],
        collection_contracts: vec![],
        collection_requests: requests,
        contributions: vec![],
        extra: BTreeMap::new(),
    }
}

fn nsid(name: &str) -> LexRef {
    LexRef::literal(&format!("org.example.test.{name}"))
}

fn cid(name: &str) -> CollectionId {
    CollectionId::minted_for(&nsid(name))
}

fn declared(collections: &[&str]) -> DeclaredCollections {
    let mut declared = DeclaredCollections::default();
    for collection in collections {
        declared.declare(&nsid("tallies"), &cid(collection));
    }
    declared
}

fn datum(entries: &[(&str, Option<&str>)]) -> BindingsDatum {
    BindingsDatum {
        bindings: entries
            .iter()
            .map(|(binding, id)| {
                let grant = id.map(|id| BindingGrant {
                    collection: cid(id),
                    contract: nsid("tallies"),
                    access: Access::Write,
                });
                ((*binding).to_owned(), grant)
            })
            .collect(),
        extra: BTreeMap::new(),
    }
}

#[test]
fn a_contract_with_exactly_one_declared_collection_binds_by_default() {
    let manifest = manifest(vec![request(
        "book",
        Necessity::Required,
        BindingResolution::Configured,
    )]);
    let resolution = resolve(&manifest, None, &declared(&["a"]));
    assert_eq!(
        resolution.bound,
        BTreeMap::from([("book".to_owned(), BoundCollection::write(cid("a")))])
    );
    assert!(resolution.unresolved.is_empty());
}

#[test]
fn ambiguity_and_absence_leave_the_default_unbound() {
    let manifest = manifest(vec![request(
        "book",
        Necessity::Required,
        BindingResolution::Configured,
    )]);
    for collections in [&["a", "b"][..], &[][..]] {
        let resolution = resolve(&manifest, None, &declared(collections));
        assert!(resolution.bound.is_empty());
        assert_eq!(resolution.unresolved, ["book"]);
    }
}

#[test]
fn explicit_configuration_wins_over_the_default() {
    let manifest = manifest(vec![request(
        "book",
        Necessity::Required,
        BindingResolution::Configured,
    )]);
    let resolution = resolve(
        &manifest,
        Some(&datum(&[("book", Some("b"))])),
        &declared(&["a", "b"]),
    );
    assert_eq!(resolution.bound["book"], BoundCollection::write(cid("b")));
    // Configuration is final: a collection the contract does not allow is not replaced by
    // the default, and an explicit null leaves the binding unbound.
    for entry in [Some("elsewhere"), None] {
        let resolution = resolve(
            &manifest,
            Some(&datum(&[("book", entry)])),
            &declared(&["a"]),
        );
        assert!(resolution.bound.is_empty());
        assert_eq!(resolution.unresolved, ["book"]);
    }
}

#[test]
fn an_unknown_necessity_blocks_like_a_required_one() {
    let manifest = manifest(vec![request(
        "book",
        Necessity::Other("eventually".into()),
        BindingResolution::Configured,
    )]);
    let resolution = resolve(&manifest, None, &declared(&[]));
    assert_eq!(resolution.unresolved, ["book"]);
}

#[test]
fn an_optional_binding_may_stay_unbound_and_a_runtime_one_is_never_defaulted() {
    let manifest = manifest(vec![
        request(
            "optional",
            Necessity::Optional,
            BindingResolution::Configured,
        ),
        request("later", Necessity::Required, BindingResolution::AtRuntime),
    ]);
    let resolution = resolve(
        &manifest,
        Some(&datum(&[("optional", None)])),
        &declared(&["a"]),
    );
    assert!(resolution.bound.is_empty());
    assert_eq!(resolution.unresolved, ["later"]);
    // An explicit grant in the datum arrives as the same handle.
    let resolution = resolve(
        &manifest,
        Some(&datum(&[("later", Some("a"))])),
        &declared(&["a"]),
    );
    assert_eq!(resolution.bound["later"], BoundCollection::write(cid("a")));
    assert!(resolution.unresolved.is_empty());
}

/// A stored grant holds only for requests it still covers (ADR 028 §3): the same request,
/// or a narrower access, keeps it; a widened access or another contract under the same
/// binding name is unresolved rather than inheriting the old consent, while a binding
/// with no stored grant still defaults.
#[test]
fn a_widened_request_does_not_inherit_the_granted_binding() {
    let granted = |access: Access, contract: &str| BindingGrant {
        collection: cid("a"),
        contract: nsid(contract),
        access,
    };
    let stored = |grant: BindingGrant| BindingsDatum {
        bindings: BTreeMap::from([("book".to_owned(), Some(grant))]),
        extra: BTreeMap::new(),
    };
    let asking = |access: Access, contract: &str| {
        manifest(vec![Request {
            access: Some(access),
            contract: nsid(contract),
            ..request("book", Necessity::Required, BindingResolution::Configured)
        }])
    };
    let mut declared = declared(&["a"]);
    // The same collection also implements the other contract, so only the grant decides.
    declared.declare(&nsid("other"), &cid("a"));

    // Identical and narrowed requests keep the grant, narrowed ones at the narrower access.
    for (given, asked) in [
        (Access::Write, Access::Write),
        (Access::Read, Access::Read),
        (Access::Write, Access::Read),
    ] {
        let resolution = resolve(
            &asking(asked.clone(), "tallies"),
            Some(&stored(granted(given, "tallies"))),
            &declared,
        );
        assert!(resolution.unresolved.is_empty());
        assert_eq!(
            resolution.bound["book"],
            match asked {
                Access::Read => BoundCollection::read(cid("a")),
                _ => BoundCollection::write(cid("a")),
            }
        );
    }

    // Widened access, another contract, or an access this build does not know that
    // differs: unresolved, and the stale grant is not bound.
    for (given, given_contract, asked, asked_contract) in [
        (Access::Read, "tallies", Access::Write, "tallies"),
        (Access::Write, "tallies", Access::Write, "other"),
        (
            Access::Read,
            "tallies",
            Access::Other("admin".into()),
            "tallies",
        ),
        (
            Access::Other("admin".into()),
            "tallies",
            Access::Read,
            "tallies",
        ),
    ] {
        let resolution = resolve(
            &asking(asked, asked_contract),
            Some(&stored(granted(given, given_contract))),
            &declared,
        );
        assert!(resolution.bound.is_empty());
        assert_eq!(resolution.unresolved, ["book"]);
    }

    // No stored grant: the default still applies, widened request or not.
    let resolution = resolve(&asking(Access::Write, "tallies"), None, &declared);
    assert_eq!(resolution.bound["book"], BoundCollection::write(cid("a")));
}
