//! Finds each method and datum a crate declares, so that `lint` can require its contract.
//!
//! A type names its NSID where it is declared, so the declarations are the list: nothing has to be
//! registered anywhere else, and a contract test that forgets a type is caught here. This reads the
//! NSID as the macros build it, from literals and the crate's own constants. A type declared inside
//! a function body, or by a macro of the crate's own, is not seen.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;

use lexicon_contract::Contract;
use proc_macro2::Literal;
use proc_macro2::TokenStream;
use proc_macro2::TokenTree;
use quote::ToTokens;
use syn::spanned::Spanned;
use utils_rs::prelude::Res;

use crate::guardrails::Finding;
use crate::guardrails::public_api;

/// Every declaration is spelled with one of these. A crate with none of them is not parsed again.
const MARKS: [&str; 4] = ["datum(", "methods!", "service_method!", "Method for"];

pub fn may_declare(text: &str) -> bool {
    MARKS.iter().any(|mark| text.contains(mark))
}

/// One finding for each declaration that the crate at `crate_dir` checks in no file for. `entry` is
/// the crate's root module and `relative` spells a path as findings do.
pub fn undeclared(
    crate_dir: &Path,
    entry: &Path,
    relative: impl Fn(&Path) -> Res<String>,
) -> Res<Vec<Finding>> {
    let mut findings = Vec::new();
    let items = public_api::own_items(entry)?;
    let published: BTreeSet<_> = Contract::read(crate_dir)?
        .iter()
        .map(|contract| contract.nsid().to_owned())
        .collect();
    let constants = Constants::read(items.iter().map(|(_, item)| item));
    for (file, item) in &items {
        for declaration in declarations(item) {
            let (nsid, checked_in) = match constants.resolve(declaration.nsid) {
                Nsid::Literal(nsid) => (nsid.clone(), published.contains(&nsid)),
                // The authority is another crate's, so only the last segment is known here.
                Nsid::Constant { path, name } => {
                    let name = format!(".{name}");
                    let checked_in = published.iter().any(|nsid| nsid.ends_with(&name));
                    (format!("{path}{name}"), checked_in)
                }
                Nsid::Unreadable => ("an NSID that is no literal".to_owned(), false),
            };
            if checked_in {
                continue;
            }
            let message = format!(
                "`{nsid}` is declared here and the crate checks in no contract for it: add the type \
                 to the crate's `contract` test and run `cargo x guardrails wire --bless`"
            );
            findings.push(Finding::new(
                "ERROR_WIRE_CONTRACT",
                &relative(file)?,
                &declaration.symbol,
                declaration.line,
                message,
            ));
        }
    }
    Ok(findings)
}

struct Declaration {
    symbol: String,
    line: usize,
    nsid: Nsid,
}

/// An NSID as its declaration spells it.
#[derive(Clone)]
enum Nsid {
    Literal(String),
    /// The last segments of a constant's path, `AUTHORITY` or `Drawer::ID`, and what follows it.
    Constant {
        path: String,
        name: String,
    },
    Unreadable,
}

/// The crate's string constants by name, and the NSID of each datum by the type's name.
struct Constants {
    strings: BTreeMap<String, String>,
    datums: BTreeMap<String, Nsid>,
}

impl Constants {
    fn read<'a>(items: impl Iterator<Item = &'a syn::Item>) -> Self {
        let mut constants = Self {
            strings: BTreeMap::new(),
            datums: BTreeMap::new(),
        };
        for item in items {
            if let syn::Item::Const(item) = item
                && let Some(value) = string(&item.expr)
            {
                constants.strings.insert(item.ident.to_string(), value);
            } else if let Some(datum) = datum(item) {
                constants.datums.insert(datum.symbol, datum.nsid);
            }
        }
        constants
    }

    /// `nsid` with its constant replaced, when the constant is this crate's.
    fn resolve(&self, nsid: Nsid) -> Nsid {
        let Nsid::Constant { path, name } = &nsid else {
            return nsid;
        };
        let authority = match path.strip_suffix("::ID") {
            Some(datum) => {
                self.datums
                    .get(datum)
                    .and_then(|datum| match self.resolve(datum.clone()) {
                        Nsid::Literal(authority) => Some(authority),
                        _ => None,
                    })
            }
            None => self.strings.get(path).cloned(),
        };
        authority.map_or_else(
            || nsid.clone(),
            |authority| Nsid::Literal(format!("{authority}.{name}")),
        )
    }
}

fn declarations(item: &syn::Item) -> Vec<Declaration> {
    match item {
        syn::Item::Macro(item) => {
            let name = item.mac.path.segments.last().map(|name| &name.ident);
            match name.map(ToString::to_string).as_deref() {
                Some("methods") => methods(item.mac.tokens.clone()),
                Some("service_method") => vec![Declaration {
                    symbol: first_ident(item.mac.tokens.clone()),
                    line: item.span().start().line,
                    nsid: literal_in(item.mac.tokens.clone()),
                }],
                _ => Vec::new(),
            }
        }
        syn::Item::Impl(item) => method_impl(item).into_iter().collect(),
        item => datum(item).into_iter().collect(),
    }
}

/// `methods! { error = E, nsid_prefix = "a."; Request => Output, query, "name"; … }`.
fn methods(tokens: TokenStream) -> Vec<Declaration> {
    let mut statements = Vec::new();
    let mut statement = TokenStream::new();
    for token in tokens {
        if matches!(&token, TokenTree::Punct(punct) if punct.as_char() == ';') {
            statements.push(std::mem::take(&mut statement));
        } else {
            statement.extend([token]);
        }
    }
    let mut statements = statements.into_iter();
    let prefix = statements.next().map(literal_in);
    statements
        .map(|method| Declaration {
            symbol: first_ident(method.clone()),
            line: method.span().start().line,
            nsid: match (&prefix, literal_in(method)) {
                (Some(Nsid::Literal(prefix)), Nsid::Literal(name)) => {
                    Nsid::Literal(format!("{prefix}{name}"))
                }
                _ => Nsid::Unreadable,
            },
        })
        .collect()
}

/// A handwritten `impl Method`. One whose `XRPC` is another type's is a second Rust form of that
/// method, such as a guest's owned request, and declares nothing.
fn method_impl(item: &syn::ItemImpl) -> Option<Declaration> {
    let (_, implemented, _) = item.trait_.as_ref()?;
    if implemented.segments.last()?.ident != "Method" {
        return None;
    }
    let xrpc = item.items.iter().find_map(|member| match member {
        syn::ImplItem::Const(member) if member.ident == "XRPC" => Some(&member.expr),
        _ => None,
    })?;
    if matches!(xrpc, syn::Expr::Path(path) if path.path.segments.last()?.ident == "XRPC") {
        return None;
    }
    Some(Declaration {
        symbol: item.self_ty.to_token_stream().to_string(),
        line: item.span().start().line,
        nsid: literal_in(xrpc.to_token_stream()),
    })
}

/// A type under `#[datum(authority = …)]`. Without an authority it is a part of other datums and
/// has no NSID.
fn datum(item: &syn::Item) -> Option<Declaration> {
    let (attrs, ident) = match item {
        syn::Item::Struct(item) => (&item.attrs, &item.ident),
        syn::Item::Enum(item) => (&item.attrs, &item.ident),
        _ => return None,
    };
    let attr = attrs.iter().find(|attr| public_api::is_datum(attr))?;
    if matches!(attr.meta, syn::Meta::Path(_)) {
        return None;
    }
    let mut authority = None;
    let mut name = None;
    let arguments = attr.parse_nested_meta(|meta| {
        if meta.input.peek(syn::Token![=]) {
            let value: syn::Expr = meta.value()?.parse()?;
            if meta.path.is_ident("authority") {
                authority = Some(value);
            } else if meta.path.is_ident("name") {
                name = string(&value);
            }
        }
        Ok(())
    });
    let authority = match arguments {
        Ok(()) => authority?,
        Err(_) => syn::Expr::PLACEHOLDER,
    };
    let name = name.unwrap_or_else(|| lower_camel(&ident.to_string()));
    Some(Declaration {
        symbol: ident.to_string(),
        line: ident.span().start().line,
        nsid: match (string(&authority), &authority) {
            (Some(authority), _) => Nsid::Literal(format!("{authority}.{name}")),
            (None, syn::Expr::Path(path)) => {
                let segments: Vec<_> = path.path.segments.iter().collect();
                let datum = segments.iter().rev().nth(1);
                let path = match (datum, segments.last()?.ident.to_string()) {
                    (Some(datum), last) if last == "ID" => format!("{}::ID", datum.ident),
                    (_, last) => last,
                };
                Nsid::Constant { path, name }
            }
            _ => Nsid::Unreadable,
        },
    })
}

fn lower_camel(name: &str) -> String {
    let mut letters = name.chars();
    letters.next().map_or_else(String::new, |first| {
        first.to_lowercase().chain(letters).collect()
    })
}

fn string(expression: &syn::Expr) -> Option<String> {
    let syn::Expr::Lit(literal) = expression else {
        return None;
    };
    let syn::Lit::Str(text) = &literal.lit else {
        return None;
    };
    Some(text.value())
}

fn first_ident(tokens: TokenStream) -> String {
    // `summary::PartSummariesRequest => …` is named by the segment before the arrow.
    let mut last = None;
    for token in tokens {
        match token {
            TokenTree::Ident(ident) => last = Some(ident.to_string()),
            TokenTree::Punct(punct) if punct.as_char() == ':' => {}
            _ => break,
        }
    }
    last.unwrap_or_else(|| "module".to_owned())
}

/// The first string literal, at any depth: a method's NSID is the only one its declaration has.
fn literal_in(tokens: TokenStream) -> Nsid {
    fn find(tokens: TokenStream) -> Option<Literal> {
        tokens.into_iter().find_map(|token| match token {
            TokenTree::Literal(literal) => Some(literal),
            TokenTree::Group(group) => find(group.stream()),
            _ => None,
        })
    }
    find(tokens)
        .and_then(|literal| syn::parse2::<syn::LitStr>(TokenTree::from(literal).into()).ok())
        .map_or(Nsid::Unreadable, |text| Nsid::Literal(text.value()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Lints a crate of one file that checks in a Lexicon for each of `published`.
    fn lint(source: &str, published: &[&str]) -> Vec<(String, String)> {
        let root = tempfile::tempdir().unwrap();
        let crate_dir = root.path().join("src/krate");
        std::fs::create_dir_all(&crate_dir).unwrap();
        let entry = crate_dir.join("lib.rs");
        std::fs::write(&entry, source).unwrap();
        for nsid in published {
            let directory = root.path().join("src/krate/schemas/lexicons");
            std::fs::create_dir_all(&directory).unwrap();
            let lexicon = serde_json::json!({"id": nsid}).to_string();
            std::fs::write(directory.join(format!("{nsid}.json")), lexicon).unwrap();
        }
        undeclared(&crate_dir, &entry, |_| Ok("lib.rs".to_owned()))
            .unwrap()
            .into_iter()
            .map(|finding| {
                let nsid = finding.message.split('`').nth(1).unwrap();
                (finding.symbol, nsid.to_owned())
            })
            .collect()
    }

    fn found(expected: &[(&str, &str)]) -> Vec<(String, String)> {
        let owned = |(symbol, nsid): &(&str, &str)| ((*symbol).to_owned(), (*nsid).to_owned());
        expected.iter().map(owned).collect()
    }

    #[test]
    fn each_way_to_declare_a_method_is_read() {
        let source = r#"
            method_core::methods! {
                error = E, nsid_prefix = "x.docs.";
                Kept => (), query, "kept";
                Lost => Vec<u8>, procedure, "lost", bytes_input;
            }
            service_core_rs::service_method!(sync::Pull => (), E, procedure("x.pull"), bytes_input);
            service_method!(Watch => stream Event, E, "x.watch");
            impl Method for Hand { const XRPC: XrpcMethod = XrpcMethod::query("x.hand"); }
            impl Method for Computed { const XRPC: XrpcMethod = method(); }
            // Another Rust form of a method declared elsewhere.
            impl Method for Guest { const XRPC: XrpcMethod = <docs::Kept as Method>::XRPC; }
            #[cfg(all(test, feature = "schemars"))]
            mod tests { service_method!(Ping => (), E, query("x.ping")); }
        "#;
        assert_eq!(
            lint(source, &["x.docs.kept"]),
            found(&[
                ("Lost", "x.docs.lost"),
                ("Pull", "x.pull"),
                ("Watch", "x.watch"),
                ("Hand", "x.hand"),
                ("Computed", "an NSID that is no literal"),
            ])
        );
    }

    #[test]
    fn a_datum_is_read_with_the_authority_it_names() {
        let source = r#"
            const AUTHORITY: &str = "x.notes";
            #[macros::datum(authority = "x", closed)]
            struct DrawerRow;
            #[macros::datum(authority = AUTHORITY, name = "kept")]
            enum Renamed {}
            #[datum(authority = super::DrawerRow::ID, name = "roster")]
            struct Roster;
            // The authority is another crate's.
            #[datum(authority = Invite::ID, name = "bid")]
            struct Bid;
            #[datum(authority = Invite::ID)]
            struct Decision;
            // Parts of other datums, which have no NSID.
            #[macros::datum]
            struct Part;
            #[macros::datum(open_string)]
            enum Level {}
        "#;
        assert_eq!(
            lint(source, &["x.notes.kept", "y.invite.bid"]),
            found(&[
                ("DrawerRow", "x.drawerRow"),
                ("Roster", "x.drawerRow.roster"),
                ("Decision", "Invite::ID.decision"),
            ])
        );
    }
}
