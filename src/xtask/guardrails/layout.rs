//! Where modules and their tests live, and how a file names the modules around it.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;

use proc_macro2::Span;
use proc_macro2::TokenStream;
use proc_macro2::TokenTree;
use quote::ToTokens;
use syn::spanned::Spanned;
use utils_rs::prelude::EyreOptExt;
use utils_rs::prelude::Res;

use crate::guardrails::Finding;
use crate::guardrails::repository::relative;

/// The longest test module that may stay in the file it tests, in lines.
pub const INLINE_TEST_LINES: usize = 200;

pub fn scan_file(path: &str, parsed: &syn::File) -> Vec<Finding> {
    let mut findings = Vec::new();
    if path
        .split('/')
        .any(|part| part.strip_suffix(".rs").unwrap_or(part) == "e2e")
    {
        findings.push(e2e(path, "module", 1));
    }
    scan_items(path, "module", &parsed.items, &mut findings);
    let mut climbs = Vec::new();
    find_climbs(parsed.to_token_stream(), &mut climbs);
    if let Some(first) = climbs.first() {
        let mut finding = Finding::new(
            "ERROR_SUPER_SUPER",
            path,
            "module",
            first.start().line,
            "one `super` is fine; for anything further up, write the path from `crate`",
        );
        finding.actual = climbs.len();
        findings.push(finding);
    }
    findings
}

/// The directories among `files` that hold a `tests.rs` and nothing else.
pub fn scan_directories(root: &Path, files: &[PathBuf]) -> Res<Vec<Finding>> {
    let mut children: BTreeMap<&Path, BTreeSet<&Path>> = BTreeMap::new();
    for file in files {
        for path in file.ancestors() {
            if let Some(directory) = path.parent() {
                children.entry(directory).or_default().insert(path);
            }
        }
    }
    let mut findings = Vec::new();
    for (directory, entries) in children {
        let only = entries.first().filter(|_| entries.len() == 1);
        if let Some(file) =
            only.filter(|file| file.file_name().is_some_and(|name| name == "tests.rs"))
        {
            let name = directory
                .file_name()
                .and_then(|name| name.to_str())
                .ok_or_eyre("non-UTF8 directory name")?;
            findings.push(Finding::new(
                "ERROR_LONE_TESTS_FILE",
                &relative(root, file)?,
                "module",
                1,
                format!(
                    "no directory for one file: move it to `{name}_tests.rs` beside `{name}.rs`, or inline if it is at most {INLINE_TEST_LINES} lines"
                ),
            ));
        }
    }
    Ok(findings)
}

fn e2e(path: &str, symbol: &str, line: usize) -> Finding {
    Finding::new(
        "ERROR_E2E_MODULE",
        path,
        symbol,
        line,
        "Rust tests live in a module called `tests`, whatever they span; make this a topic of the `tests` of the lowest module that contains everything it uses",
    )
}

fn scan_items(path: &str, module: &str, items: &[syn::Item], findings: &mut Vec<Finding>) {
    use_order(path, module, items, findings);
    for item in items {
        let syn::Item::Mod(item) = item else {
            continue;
        };
        let symbol = format!("{module}::{}", item.ident);
        if item.ident == "e2e" {
            findings.push(e2e(path, &symbol, item.span().start().line));
        }
        if item.ident == "interlude" {
            findings.push(Finding::new(
                "ERROR_INTERLUDE_MODULE",
                path,
                &symbol,
                item.span().start().line,
                "a file names what it imports; import each name from where it lives, not from a module that gathers them for the crate",
            ));
        }
        for attr in &item.attrs {
            if attr.path().is_ident("path")
                && !(module == "module" && is_test_file(path, item, attr))
            {
                findings.push(Finding::new(
                    "ERROR_PATH_ATTRIBUTE",
                    path,
                    &symbol,
                    attr.span().start().line,
                    "#[path] is only for tests too long to stay inline: `foo.rs` declares `#[cfg(test)] #[path = \"foo_tests.rs\"] mod tests;`. A crate root needs none for its `tests.rs`, and any other module belongs in its parent's directory",
                ));
            }
        }
        if let Some((_, content)) = &item.content {
            scan_items(path, &symbol, content, findings);
        }
    }
}

/// Imports come first, so that a file says what it needs before what it holds. A `use` of a child
/// module is not an import: it goes directly below the `mod` that declares the child, so that a
/// module and what its parent takes from it read together. It also keeps `rustfmt` from sorting
/// children among the external crates.
///
/// The exception is `pub(crate) use name;` for a `macro_rules! name` of the same module, which Rust
/// only resolves below the macro.
fn use_order(path: &str, module: &str, items: &[syn::Item], findings: &mut Vec<Finding>) {
    let children: BTreeSet<&syn::Ident> = items
        .iter()
        .filter_map(|item| match item {
            syn::Item::Mod(item) => Some(&item.ident),
            _ => None,
        })
        .collect();
    let macros: BTreeSet<&syn::Ident> = items
        .iter()
        .filter_map(|item| match item {
            syn::Item::Macro(item) => item.ident.as_ref(),
            _ => None,
        })
        .collect();
    let mut misplaced: Vec<&syn::ItemUse> = Vec::new();
    let mut importing = true;
    // The child whose `mod`, or a `use` of it below that, is the item above this one.
    let mut above = None;
    for item in items {
        match item {
            syn::Item::Use(item) => {
                let start = item
                    .leading_colon
                    .is_none()
                    .then(|| first_name(&item.tree))
                    .flatten();
                let in_place = match start.filter(|name| children.contains(name)) {
                    Some(child) => above == Some(child),
                    None => importing || start.is_some_and(|name| macros.contains(name)),
                };
                if !in_place {
                    misplaced.push(item);
                }
            }
            syn::Item::ExternCrate(_) => {}
            syn::Item::Mod(item) => {
                importing = false;
                above = Some(&item.ident);
            }
            _ => {
                importing = false;
                above = None;
            }
        }
    }
    if let Some(first) = misplaced.first() {
        let mut finding = Finding::new(
            "ERROR_USE_ORDER",
            path,
            module,
            first.span().start().line,
            "imports, re-exports too, come before the first `mod` or other item of a module; a `use` of a child module goes directly below the `mod` that declares it",
        );
        finding.actual = misplaced.len();
        findings.push(finding);
    }
}

/// The name a `use` starts at, after `self::` if it has one.
fn first_name(tree: &syn::UseTree) -> Option<&syn::Ident> {
    match tree {
        syn::UseTree::Path(path) if path.ident == "self" => first_name(&path.tree),
        syn::UseTree::Path(path) => Some(&path.ident),
        syn::UseTree::Name(name) => Some(&name.ident),
        syn::UseTree::Rename(name) => Some(&name.ident),
        syn::UseTree::Glob(_) | syn::UseTree::Group(_) => None,
    }
}

/// Whether `attr` gives `foo.rs` its tests: `#[cfg(test)] #[path = "foo_tests.rs"] mod tests;`.
fn is_test_file(path: &str, item: &syn::ItemMod, attr: &syn::Attribute) -> bool {
    let Some(stem) = Path::new(path).file_stem().and_then(|stem| stem.to_str()) else {
        return false;
    };
    let target = match &attr.meta {
        syn::Meta::NameValue(syn::MetaNameValue {
            value:
                syn::Expr::Lit(syn::ExprLit {
                    lit: syn::Lit::Str(target),
                    ..
                }),
            ..
        }) => target.value(),
        _ => return false,
    };
    item.ident == "tests"
        && item.content.is_none()
        && !matches!(stem, "lib" | "main")
        && target == format!("{stem}_tests.rs")
        && item.attrs.iter().any(|attr| {
            attr.path().is_ident("cfg")
                && attr
                    .parse_args::<syn::Meta>()
                    .is_ok_and(|condition| needs_test(&condition))
        })
}

/// Whether the condition only holds in a test build: `test`, or `all(…)` with it.
fn needs_test(condition: &syn::Meta) -> bool {
    match condition {
        syn::Meta::Path(path) => path.is_ident("test"),
        syn::Meta::List(list) if list.path.is_ident("all") => list
            .parse_args_with(
                syn::punctuated::Punctuated::<syn::Meta, syn::Token![,]>::parse_terminated,
            )
            .is_ok_and(|conditions| conditions.iter().any(needs_test)),
        syn::Meta::List(_) | syn::Meta::NameValue(_) => false,
    }
}

/// Where each `super::super` starts. It reads tokens, because a macro's input has no paths yet.
fn find_climbs(tokens: TokenStream, found: &mut Vec<Span>) {
    // How much of `super :: super` the tokens so far end with, and where it started.
    let mut matched = 0;
    let mut start = Span::call_site();
    for token in tokens {
        matched = match (&token, matched) {
            (TokenTree::Ident(ident), 3) if ident == "super" => {
                found.push(start);
                // `super::super::super` is one climb, not two.
                4
            }
            (TokenTree::Punct(punct), 1 | 2) if punct.as_char() == ':' => matched + 1,
            (TokenTree::Punct(punct), 4 | 5) if punct.as_char() == ':' => matched + 1,
            (TokenTree::Ident(ident), 6) if ident == "super" => 4,
            (TokenTree::Ident(ident), _) if ident == "super" => {
                start = ident.span();
                1
            }
            _ => 0,
        };
        if let TokenTree::Group(group) = token {
            find_climbs(group.stream(), found);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The findings of one file, as `code symbol line count`.
    fn scan(path: &str, text: &str) -> Vec<String> {
        scan_file(path, &syn::parse_file(text).unwrap())
            .into_iter()
            .map(|finding| {
                format!(
                    "{} {} {} {}",
                    finding.code, finding.symbol, finding.line, finding.actual
                )
            })
            .collect()
    }

    #[test]
    fn path_is_only_for_the_tests_of_the_file_it_is_in() {
        let allowed = [
            "#[cfg(test)]\n#[path = \"foo_tests.rs\"]\nmod tests;\n",
            "#[cfg(all(test, unix))]\n#[path = \"foo_tests.rs\"]\nmod tests;\n",
        ];
        for text in allowed {
            assert!(scan("src/krate/foo.rs", text).is_empty(), "{text}");
        }
        let refused = [
            ("foo.rs", "#[path = \"foo_tests.rs\"]\nmod tests;\n"),
            (
                "foo.rs",
                "#[cfg(any(test, unix))]\n#[path = \"foo_tests.rs\"]\nmod tests;\n",
            ),
            (
                "foo.rs",
                "#[cfg(test)]\n#[path = \"foo_tests.rs\"]\nmod more;\n",
            ),
            (
                "foo.rs",
                "#[cfg(test)]\n#[path = \"bar_tests.rs\"]\nmod tests;\n",
            ),
            (
                "foo.rs",
                "#[cfg(test)]\n#[path = \"../foo_tests.rs\"]\nmod tests;\n",
            ),
            (
                "lib.rs",
                "#[cfg(test)]\n#[path = \"lib_tests.rs\"]\nmod tests;\n",
            ),
            (
                "foo.rs",
                "mod inner { #[cfg(test)] #[path = \"foo_tests.rs\"] mod tests; }",
            ),
        ];
        for (file, text) in refused {
            let found = scan(&format!("src/krate/{file}"), text);
            assert_eq!(found.len(), 1, "{file}: {text}");
            assert!(found[0].starts_with("ERROR_PATH_ATTRIBUTE"), "{found:?}");
        }
    }

    #[test]
    fn imports_come_first_and_a_use_of_a_child_directly_below_it() {
        let allowed = [
            "extern crate std;\nuse a::B;\npub use c::D;\nmod child;\npub use child::E;\n#[cfg(test)]\nuse self::child::F;\nmod other;\nuse other::*;\nfn f() { use g::H; }\n",
            // A `cfg` picks one of them.
            "#[cfg(unix)]\nmod sys;\n#[cfg(windows)]\nmod sys;\nuse sys::Pipe;\n",
            // A crate, although a child has its name.
            "use ::child::A;\nmod child;\n",
            // Rust resolves the name of a `macro_rules!` only below it.
            "use a::B;\nmacro_rules! twice { () => {}; }\npub(crate) use twice;\n",
            "mod inner {\n    pub fn f() {}\n}\npub use inner::f;\nstruct S;\n",
        ];
        for text in allowed {
            assert_eq!(scan("src/krate/foo.rs", text), [""; 0], "{text}");
        }
        let refused = [
            ("mod child;\nuse a::B;\npub use child::C;\n", "module 2 1"),
            ("fn f() {}\npub use a::B;\nuse c::D;\n", "module 2 2"),
            ("use a::B;\npub use child::C;\nmod child;\n", "module 2 1"),
            ("use self::child::C;\nmod child;\n", "module 1 1"),
            (
                "mod child;\nmod other;\nuse child::C;\nuse other::D;\n",
                "module 3 1",
            ),
            ("mod child;\nfn f() {}\nuse child::C;\n", "module 3 1"),
            (
                "mod inner {\n    fn f() {}\n    use i::J;\n}\n",
                "module::inner 3 1",
            ),
        ];
        for (text, found) in refused {
            assert_eq!(
                scan("src/krate/foo.rs", text),
                [format!("ERROR_USE_ORDER {found}")],
                "{text}"
            );
        }
    }

    #[test]
    fn a_climb_is_found_wherever_it_is_written() {
        assert_eq!(
            scan(
                "src/krate/foo.rs",
                "use super::super::a;\npub(in super::super) fn f() {}\nfn g() { println!(\"{}\", super::super::super::B); }\nuse super::c::super_;\n",
            ),
            ["ERROR_USE_ORDER module 4 1", "ERROR_SUPER_SUPER module 1 3",]
        );
    }

    #[test]
    fn tests_are_not_called_e2e() {
        assert_eq!(
            scan("src/krate/lib.rs", "#[cfg(test)]\nmod e2e;\n"),
            ["ERROR_E2E_MODULE module::e2e 1 1"]
        );
        assert_eq!(
            scan("src/krate/e2e/boot.rs", "fn f() {}\n"),
            ["ERROR_E2E_MODULE module 1 1"]
        );
    }

    #[test]
    fn no_module_gathers_the_imports_of_a_crate() {
        assert_eq!(
            scan(
                "src/krate/lib.rs",
                "mod interlude {\n    pub use a::B;\n}\nmod inner {\n    pub(crate) mod interlude;\n}\npub mod prelude {}\n",
            ),
            [
                "ERROR_INTERLUDE_MODULE module::interlude 1 1",
                "ERROR_INTERLUDE_MODULE module::inner::interlude 5 1",
            ]
        );
    }

    #[test]
    fn a_directory_needs_more_than_one_tests_file() {
        let root = Path::new("/repo");
        let files = [
            "/repo/src/krate/lib.rs",
            "/repo/src/krate/tests.rs",
            "/repo/src/krate/lone/tests.rs",
            "/repo/src/krate/topics/tests.rs",
            "/repo/src/krate/topics/tests/one.rs",
            "/repo/src/krate/shared/tests.rs",
            "/repo/src/krate/shared/child.rs",
        ]
        .map(PathBuf::from);
        let found = scan_directories(root, &files).unwrap();
        assert_eq!(
            found
                .iter()
                .map(|finding| finding.path.as_str())
                .collect::<Vec<_>>(),
            ["src/krate/lone/tests.rs"]
        );
    }
}
