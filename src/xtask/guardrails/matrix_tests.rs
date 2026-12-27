use super::*;
use crate::guardrails::policy::Policy;
use crate::guardrails::repository::Dependency;
use crate::guardrails::repository::Package;

fn build(features: &[&str], required: &[&str], default_features: bool, powerset: bool) -> Build {
    Build {
        features: features.iter().map(|feature| feature.to_string()).collect(),
        required_features: required.iter().map(|feature| feature.to_string()).collect(),
        default_features,
        powerset,
    }
}

fn repo(packages: &[(&str, &str, Policy, Vec<Dependency>)]) -> (tempfile::TempDir, Repository) {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().to_path_buf();
    let mut map = BTreeMap::new();
    for (name, workspace, policy, dependencies) in packages {
        let dir = temp.path().join(name);
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(
            dir.join("guardrails.toml"),
            toml::to_string(policy).unwrap(),
        )
        .unwrap();
        std::fs::write(
            dir.join("Cargo.toml"),
            format!("[package]\nname = \"{name}\"\nworkspace = \"{workspace}\"\n"),
        )
        .unwrap();
        map.insert(
            name.to_string(),
            Package {
                name: name.to_string(),
                manifest_path: dir.join("Cargo.toml"),
                dependencies: dependencies.clone(),
                features: BTreeMap::new(),
                targets: Vec::new(),
            },
        );
    }
    (
        temp,
        Repository {
            root,
            packages: map,
            workspace_manifests: Vec::new(),
            outside: BTreeMap::new(),
        },
    )
}

fn wasm_policy(target: &str, required: &[&str]) -> Policy {
    let mut policy = Policy {
        version: 1,
        dependency_reason: "test".into(),
        ..Policy::default()
    };
    policy
        .builds
        .insert(target.into(), build(&[], required, false, false));
    policy
}

#[test]
fn the_browser_config_keeps_every_entry_of_the_common_one() {
    let merged = add_lists(
        "allow-print-in-tests = true\ndisallowed-methods = [\"a::b\"]\n",
        "disallowed-methods = [\"c::d\"]\ndisallowed-types = [\"E\"]\n",
    )
    .unwrap();
    assert_eq!(
        toml::from_str::<toml::Table>(&merged).unwrap(),
        toml::toml! {
            allow-print-in-tests = true
            disallowed-methods = ["a::b", "c::d"]
            disallowed-types = ["E"]
        }
    );
}

#[test]
fn varies_each_feature_once_plus_the_default_set() {
    let defaults: BTreeSet<String> = ["hash".into()].into();
    let configs = configurations(&build(&["hash", "schema"], &[], true, false), &defaults);
    assert_eq!(
        configs,
        [
            BTreeSet::new(),
            ["hash".into()].into(),
            ["schema".into()].into(),
            ["hash".into(), "schema".into()].into()
        ]
        .into()
    );
}

#[test]
fn powerset_covers_every_subset_without_defaults() {
    let configs = configurations(&build(&["a", "b"], &["rt"], false, true), &BTreeSet::new());
    assert_eq!(
        configs,
        [
            ["rt".into()].into(),
            ["rt".into(), "a".into()].into(),
            ["rt".into(), "b".into()].into(),
            ["rt".into(), "a".into(), "b".into()].into()
        ]
        .into()
    );
}

#[test]
fn rejects_native_dependencies_but_not_native_test_harnesses() {
    let guest_policy = wasm_policy("wasm32-wasip3", &[]);
    let host_dependency = Dependency {
        name: "host".into(),
        rename: None,
        path: Some("host".into()),
        kind: None,
        target: None,
    };
    let (_temp, mut repository) = repo(&[
        (
            "guest",
            "../wasm_utils_rs",
            guest_policy,
            vec![host_dependency],
        ),
        ("host", "", Policy::default(), vec![]),
    ]);
    let findings = validate(&repository).unwrap();
    assert_eq!(
        findings
            .iter()
            .map(|finding| finding.code.as_str())
            .collect::<Vec<_>>(),
        ["ERROR_TARGET_BOUNDARY"]
    );
    repository.packages.get_mut("guest").unwrap().dependencies[0].kind = Some("dev".into());
    assert!(validate(&repository).unwrap().is_empty());
}

#[test]
fn rejects_platform_named_features_and_uncovered_features() {
    let (_temp, mut repository) = repo(&[(
        "guest",
        "../wasm_utils_rs",
        wasm_policy("wasm32-wasip3", &[]),
        vec![],
    )]);
    repository.packages.get_mut("guest").unwrap().features =
        [("native".into(), vec![]), ("extra".into(), vec![])]
            .into_iter()
            .collect();
    let findings = validate(&repository).unwrap();
    let codes: BTreeSet<&str> = findings
        .iter()
        .map(|finding| finding.code.as_str())
        .collect();
    assert!(codes.contains("ERROR_PLATFORM_FEATURE"));
    assert!(codes.contains("ERROR_FEATURE_CONTRACT"));
}

#[test]
fn skips_dependencies_whose_target_cfg_excludes_the_build_target() {
    assert!(target_covers(None, "native"));
    assert!(target_covers(None, "wasm32-unknown-unknown"));
    assert!(target_covers(
        Some("cfg(not(target_arch = \"wasm32\"))"),
        "native"
    ));
    assert!(!target_covers(
        Some("cfg(not(target_arch = \"wasm32\"))"),
        "wasm32-unknown-unknown"
    ));
    assert!(!target_covers(
        Some("cfg(target_arch = \"wasm32\")"),
        "native"
    ));
    assert!(target_covers(
        Some("cfg(target_arch = \"wasm32\")"),
        "wasm32-unknown-unknown"
    ));
    assert!(target_covers(Some("cfg(target_os = \"linux\")"), "native"));
}

#[test]
fn requires_a_wasm_contract_from_wasm_workspace_members() {
    let (_temp, repository) = repo(&[("guest", "../wasm_utils_rs", Policy::default(), vec![])]);
    let findings = validate(&repository).unwrap();
    assert_eq!(findings.len(), 1);
    assert_eq!(findings[0].code, "ERROR_TARGET_CONTRACT");
}
