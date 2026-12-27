//! A crate's public API, read from its source and rendered as the `public.md` beside its
//! manifest.
//!
//! The file is for a reviewer: it shows what a change does to the crate's contract without the
//! rest of the diff. So it reads as Rust, one field, variant or method per line, grouped by the
//! module a caller would name. Doc comments, bodies and serde attributes stay out: the first two
//! are in the diff already, and serde attributes shape the wire contract, which the file states
//! first, from the crate's Lexicons (see `wire_text`).
//!
//! It is read with `syn`, not from rustdoc's JSON, which would compile every crate with all of
//! its dependencies before a check could pass. The price: what a macro expands to is not listed,
//! and a `#[cfg]` is shown on the item rather than evaluated.
//!
//! An item is public where a caller can name it, which is not always where it is written. An item
//! of a private module that a public one re-exports is listed under the public one, together with
//! the impl blocks written for it anywhere in the crate.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;

use lexicon_contract::Contract;
use syn::ext::IdentExt;
use syn::punctuated::Punctuated;
use syn::visit::Visit;
use syn::visit_mut::VisitMut;

use crate::guardrails::wire_text;
use crate::interlude::*;

pub const FILE_NAME: &str = "public.md";

/// The placeholder a struct's private fields are folded into, so the text can say there are some:
/// the first private field of a struct stops callers from building it with a literal.
const PRIVATE_FIELDS: &str = "__private_fields";

pub struct PublicApi {
    package: String,
    /// The Rust declarations of each public module, by module path.
    modules: BTreeMap<String, ModuleApi>,
    /// Crates from outside the repository whose types appear in a public signature.
    pub external_crates: BTreeSet<String>,
    /// The methods and datums the crate declares.
    pub contracts: Vec<Contract>,
}

#[derive(Default)]
struct ModuleApi {
    cfg: Vec<String>,
    /// Paragraphs of declarations, in the order they are printed.
    blocks: Vec<String>,
}

impl PublicApi {
    /// Reads the crate whose root file is `entry`. `external_crates` are the names, as written in
    /// source, of its dependencies from outside the repository.
    pub fn read(package: &str, entry: &Path, external_crates: &BTreeSet<String>) -> Res<Self> {
        let source = Source::load(entry)?;
        Ok(source.public_api(package, external_crates))
    }

    pub fn render(&self) -> String {
        let external = if self.external_crates.is_empty() {
            "none".to_owned()
        } else {
            self.external_crates
                .iter()
                .map(|name| format!("`{name}`"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let mut text = format!(
            "# Public API of `{package}`\n\n\
             Written by `cargo x guardrails api --package {package} --bless`.\n\n\
             External crates in signatures: {external}.\n",
            package = self.package,
        );
        text.push_str(&wire_text::sections(&self.contracts));
        for (path, module) in &self.modules {
            text.push_str(&format!("\n## {path}\n\n"));
            for cfg in &module.cfg {
                text.push_str(&format!("`{cfg}`\n\n"));
            }
            text.push_str(&format!("```rust\n{}\n```\n", module.blocks.join("\n\n")));
        }
        text
    }
}

/// The declaration lines of a rendered API, each under its module's path, so that two renderings
/// can be compared without the noise of moved lines.
pub fn declaration_lines(rendered: &str) -> BTreeSet<String> {
    let mut lines = BTreeSet::new();
    let mut module = "";
    let mut in_code = false;
    for line in rendered.lines() {
        if line.starts_with("```") {
            in_code = !in_code;
        } else if in_code && !line.is_empty() {
            lines.insert(format!("{module}: {line}"));
        } else if let Some(path) = line.strip_prefix("## ") {
            module = path;
        }
    }
    lines
}

/// One module as written: its items, and the modules it declares.
struct Module {
    name: String,
    file: PathBuf,
    /// `None` for the crate root.
    parent: Option<usize>,
    /// Every module from the root down to this one is `pub`.
    public: bool,
    cfg: Vec<String>,
    items: Vec<syn::Item>,
    children: Vec<usize>,
}

/// The file of the crate's root module.
pub(super) fn entry(crate_dir: &Path) -> Option<PathBuf> {
    ["lib.rs", "src/lib.rs", "main.rs"]
        .iter()
        .map(|name| crate_dir.join(name))
        .find(|path| path.is_file())
}

/// Every item of the crate outside its test-only modules, with the file it is in.
pub(super) fn own_items(entry: &Path) -> Res<Vec<(PathBuf, syn::Item)>> {
    let modules = Source::load(entry)?.modules.into_iter();
    Ok(modules
        .flat_map(|module| {
            let file = module.file;
            module
                .items
                .into_iter()
                .map(move |item| (file.clone(), item))
        })
        .collect())
}

/// The crate's module tree, test-only modules left out. Modules are held by index because a
/// `use` may lead from any module to any other.
struct Source {
    modules: Vec<Module>,
}

/// An item, by its module and its position there.
type ItemId = (usize, usize);

impl Source {
    fn load(entry: &Path) -> Res<Self> {
        let mut source = Self {
            modules: vec![Module {
                name: "crate".into(),
                file: entry.to_path_buf(),
                parent: None,
                public: true,
                cfg: Vec::new(),
                items: Vec::new(),
                children: Vec::new(),
            }],
        };
        source.load_file(0, entry)?;
        Ok(source)
    }

    fn load_file(&mut self, module: usize, file: &Path) -> Res<()> {
        self.modules[module].file = file.to_path_buf();
        let text = std::fs::read_to_string(file)
            .wrap_err_with(|| format!("reading {}", file.display()))?;
        let parsed = syn::parse_file(&text)
            .map_err(|err| eyre::eyre!("parsing {}: {err}", file.display()))?;
        let directory = file.parent().ok_or_eyre("file parent")?;
        let stem = file.file_stem().and_then(|stem| stem.to_str());
        let children = match stem {
            Some("lib" | "main" | "mod") => directory.to_path_buf(),
            Some(stem) => directory.join(stem),
            None => eyre::bail!("non-UTF8 source path {}", file.display()),
        };
        self.load_items(module, parsed.items, &children, directory)
    }

    /// `child_directory` is where `mod name;` looks for its file; `file_directory` is what a
    /// `#[path]` attribute is relative to.
    fn load_items(
        &mut self,
        module: usize,
        items: Vec<syn::Item>,
        child_directory: &Path,
        file_directory: &Path,
    ) -> Res<()> {
        for item in items {
            let syn::Item::Mod(item) = item else {
                if !is_cfg_test(attributes(&item)) {
                    self.modules[module].items.push(item);
                }
                continue;
            };
            if is_cfg_test(&item.attrs) {
                continue;
            }
            let name = item.ident.unraw().to_string();
            let child = self.modules.len();
            self.modules.push(Module {
                name: name.clone(),
                file: self.modules[module].file.clone(),
                parent: Some(module),
                public: self.modules[module].public && is_pub(&item.vis),
                cfg: item
                    .attrs
                    .iter()
                    .filter(|attr| attr.path().is_ident("cfg"))
                    .map(cfg_text)
                    .collect(),
                items: Vec::new(),
                children: Vec::new(),
            });
            self.modules[module].children.push(child);
            match item.content {
                Some((_, content)) => {
                    let nested = child_directory.join(&name);
                    self.load_items(child, content, &nested, &nested)?;
                }
                None => {
                    let file = module_file(&item.attrs, &name, child_directory, file_directory)?;
                    self.load_file(child, &file)?;
                }
            }
        }
        Ok(())
    }

    fn path(&self, module: usize, package: &str) -> String {
        match self.modules[module].parent {
            None => package.to_owned(),
            Some(parent) => {
                format!(
                    "{}::{}",
                    self.path(parent, package),
                    self.modules[module].name
                )
            }
        }
    }

    fn public_api(&self, package: &str, external_crates: &BTreeSet<String>) -> PublicApi {
        let mut exports = Exports {
            source: self,
            placed: BTreeMap::new(),
            uses: BTreeMap::new(),
        };
        for (module, declared) in self.modules.iter().enumerate() {
            if declared.public {
                exports.export_module(module, module, &mut BTreeSet::new());
            }
        }
        let Exports { placed, uses, .. } = exports;

        let mut writers: BTreeMap<usize, ModuleWriter> = BTreeMap::new();
        for (module, trees) in uses {
            writers.entry(module).or_default().uses = trees;
        }
        let mut external = BTreeSet::new();
        for (&(module, index), &target) in &placed {
            let item = public_part(&self.modules[module].items[index]);
            record_external(
                &item,
                &imports(&self.modules[module], external_crates),
                external_crates,
                &mut external,
            );
            writers.entry(target).or_default().add(item);
        }
        self.write_impls(&placed, external_crates, &mut writers, &mut external);
        let macros = self.exported_macros();
        if !macros.is_empty() {
            writers.entry(0).or_default().macros = macros;
        }
        for trees in writers.values().flat_map(|writer| &writer.uses) {
            record_use_roots(trees, external_crates, &mut external);
        }

        let mut modules: BTreeMap<String, ModuleApi> = BTreeMap::new();
        for (module, writer) in writers {
            let api = modules.entry(self.path(module, package)).or_default();
            api.cfg.extend(self.modules[module].cfg.iter().cloned());
            api.blocks.extend(writer.finish());
        }
        modules.retain(|_, module| !module.blocks.is_empty());
        PublicApi {
            package: package.to_owned(),
            modules,
            external_crates: external,
            contracts: Vec::new(),
        }
    }

    /// Lists every impl block of a public type under that type, wherever the block is written.
    fn write_impls(
        &self,
        placed: &BTreeMap<ItemId, usize>,
        external_crates: &BTreeSet<String>,
        writers: &mut BTreeMap<usize, ModuleWriter>,
        external: &mut BTreeSet<String>,
    ) {
        let mut types: BTreeMap<String, Vec<ItemId>> = BTreeMap::new();
        for (module, content) in self.modules.iter().enumerate() {
            for (index, item) in content.items.iter().enumerate() {
                if let Some(name) = type_name(item) {
                    types.entry(name).or_default().push((module, index));
                }
            }
        }
        // The definition an impl block means: the one beside it, else the only one of that name.
        let definition = |module: usize, name: &str| -> Option<ItemId> {
            let candidates = types.get(name)?;
            candidates
                .iter()
                .find(|(owner, _)| *owner == module)
                .or(match candidates.as_slice() {
                    [only] => Some(only),
                    _ => None,
                })
                .copied()
        };
        for (module, content) in self.modules.iter().enumerate() {
            for item in &content.items {
                let syn::Item::Impl(item) = item else {
                    continue;
                };
                let name = self_type_name(&item.self_ty);
                let owner = name.as_deref().and_then(|name| definition(module, name));
                let target = match owner {
                    Some(id) => match placed.get(&id) {
                        Some(target) => *target,
                        // An impl of a private type.
                        None => continue,
                    },
                    None if content.public => module,
                    None => continue,
                };
                if let Some((_, path, _)) = &item.trait_
                    && let Some(segment) = path.segments.last()
                    && let Some(id) = definition(module, &segment.ident.to_string())
                    && !placed.contains_key(&id)
                {
                    // An impl of a private trait.
                    continue;
                }
                let Some(item) = public_impl(item) else {
                    continue;
                };
                if item.trait_.is_none() {
                    record_external(
                        &syn::Item::Impl(item.clone()),
                        &imports(content, external_crates),
                        external_crates,
                        external,
                    );
                }
                let owner = owner.and(name).unwrap_or_default();
                writers
                    .entry(target)
                    .or_default()
                    .impls
                    .entry(owner)
                    .or_default()
                    .push(item);
            }
        }
    }

    /// `#[macro_export]` puts a macro at the crate root wherever it is written, a private module
    /// included. A `#[doc(hidden)]` one is a helper that a public macro expands to.
    fn exported_macros(&self) -> BTreeMap<String, String> {
        let mut macros = BTreeMap::new();
        for item in self.modules.iter().flat_map(|module| &module.items) {
            if let syn::Item::Macro(item) = item
                && let Some(name) = &item.ident
                && item.mac.path.is_ident("macro_rules")
                && item
                    .attrs
                    .iter()
                    .any(|attr| attr.path().is_ident("macro_export"))
                && !is_doc_hidden(&item.attrs)
            {
                macros.insert(name.to_string(), render_macro(item));
            }
        }
        macros
    }
}

/// Decides where each public item is listed.
struct Exports<'a> {
    source: &'a Source,
    /// The public module each reachable item is listed in.
    placed: BTreeMap<ItemId, usize>,
    /// Re-exports that stay a `pub use` line, by module: of another crate, or of an item that is
    /// already listed under its own public module.
    uses: BTreeMap<usize, BTreeSet<String>>,
}

impl Exports<'_> {
    /// Lists what is public in `module` under `target`, following `pub use` into private modules.
    fn export_module(&mut self, module: usize, target: usize, visited: &mut BTreeSet<usize>) {
        // Two private modules may re-export each other.
        if !visited.insert(module) {
            return;
        }
        for index in 0..self.source.modules[module].items.len() {
            match &self.source.modules[module].items[index] {
                syn::Item::Use(item) if is_pub(&item.vis) => {
                    for leaf in flatten_use(&item.tree) {
                        self.export_use(module, target, &leaf, visited);
                    }
                }
                item if is_public_item(item) => {
                    self.placed.entry((module, index)).or_insert(target);
                }
                _ => {}
            }
        }
    }

    fn export_use(
        &mut self,
        module: usize,
        target: usize,
        leaf: &UseLeaf,
        visited: &mut BTreeSet<usize>,
    ) {
        let mut inlined = false;
        for source in self.resolve(module, &leaf.path) {
            if self.source.modules[source].public {
                continue;
            }
            match &leaf.name {
                None => {
                    self.export_module(source, target, visited);
                    inlined = true;
                }
                Some(name) => inlined |= self.export_named(source, target, name),
            }
        }
        if !inlined || leaf.rename.is_some() {
            self.uses
                .entry(target)
                .or_default()
                .insert(leaf.to_string());
        }
    }

    /// Lists the item called `name` of a private module, which may itself be a re-export.
    fn export_named(&mut self, module: usize, target: usize, name: &str) -> bool {
        let mut found = false;
        for index in 0..self.source.modules[module].items.len() {
            match &self.source.modules[module].items[index] {
                syn::Item::Use(item) if !matches!(item.vis, syn::Visibility::Inherited) => {
                    for leaf in flatten_use(&item.tree) {
                        let exported = leaf.rename.as_ref().or(leaf.name.as_ref());
                        if exported.is_none_or(|exported| exported == name) {
                            let name = leaf.name.as_deref().unwrap_or(name);
                            for source in self.resolve(module, &leaf.path) {
                                found |=
                                    source != module && self.export_named(source, target, name);
                            }
                        }
                    }
                }
                item if is_public_item(item)
                    && item_ident(item).is_some_and(|ident| ident == name) =>
                {
                    self.placed.entry((module, index)).or_insert(target);
                    found = true;
                }
                _ => {}
            }
        }
        found
    }

    /// The modules a `use` path leads to from `module`: more than one when `#[cfg]` picks between
    /// two files, none when the path leaves the crate.
    fn resolve(&self, module: usize, path: &[String]) -> Vec<usize> {
        let mut at = vec![module];
        for (position, segment) in path.iter().enumerate() {
            at = match segment.as_str() {
                "crate" if position == 0 => vec![0],
                "self" if position == 0 => at,
                "super" => at
                    .iter()
                    .filter_map(|module| self.source.modules[*module].parent)
                    .collect(),
                name => at
                    .iter()
                    .flat_map(|module| &self.source.modules[*module].children)
                    .copied()
                    .filter(|child| self.source.modules[*child].name == name)
                    .collect(),
            };
        }
        if path.is_empty() { Vec::new() } else { at }
    }
}

/// One name a `use` brings in: `path::name as rename`, or `path::*` without a name.
struct UseLeaf {
    path: Vec<String>,
    name: Option<String>,
    rename: Option<String>,
}

impl std::fmt::Display for UseLeaf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "pub use ")?;
        for segment in &self.path {
            write!(f, "{segment}::")?;
        }
        write!(f, "{}", self.name.as_deref().unwrap_or("*"))?;
        if let Some(rename) = &self.rename {
            write!(f, " as {rename}")?;
        }
        write!(f, ";")
    }
}

fn flatten_use(tree: &syn::UseTree) -> Vec<UseLeaf> {
    fn walk(tree: &syn::UseTree, path: &mut Vec<String>, leaves: &mut Vec<UseLeaf>) {
        match tree {
            syn::UseTree::Path(tree) => {
                path.push(tree.ident.to_string());
                walk(&tree.tree, path, leaves);
                path.pop();
            }
            syn::UseTree::Group(group) => {
                for tree in &group.items {
                    walk(tree, path, leaves);
                }
            }
            syn::UseTree::Name(name) => leaves.push(UseLeaf {
                path: path.clone(),
                name: Some(name.ident.to_string()),
                rename: None,
            }),
            syn::UseTree::Rename(rename) => leaves.push(UseLeaf {
                path: path.clone(),
                name: Some(rename.ident.to_string()),
                rename: Some(rename.rename.to_string()),
            }),
            syn::UseTree::Glob(_) => leaves.push(UseLeaf {
                path: path.clone(),
                name: None,
                rename: None,
            }),
        }
    }
    let mut leaves = Vec::new();
    walk(tree, &mut Vec::new(), &mut leaves);
    leaves
}

/// Collects one module's declarations and puts them in reading order. Within a kind they are
/// sorted by name, so moving an item within the module changes nothing.
#[derive(Default)]
struct ModuleWriter {
    uses: BTreeSet<String>,
    macros: BTreeMap<String, String>,
    values: BTreeSet<String>,
    types: BTreeMap<String, Vec<String>>,
    functions: BTreeSet<String>,
    /// Impl blocks by the name of the type they belong to, empty for a type of another crate.
    impls: BTreeMap<String, Vec<syn::ItemImpl>>,
}

impl ModuleWriter {
    fn add(&mut self, item: syn::Item) {
        match &item {
            syn::Item::Const(_) | syn::Item::Static(_) => {
                self.values.insert(unparse(item));
            }
            syn::Item::Fn(_) => {
                self.functions.insert(without_bodies(&unparse(item), ";"));
            }
            _ => {
                let name = item_ident(&item)
                    .map(ToString::to_string)
                    .unwrap_or_default();
                let text = if matches!(item, syn::Item::Trait(_)) {
                    without_bodies(&unparse(item), " { .. }")
                } else {
                    unparse(item)
                };
                self.types.entry(name).or_default().push(text);
            }
        }
    }

    fn finish(mut self) -> Vec<String> {
        let mut blocks = Vec::new();
        let mut paragraph = |lines: Vec<String>| {
            if !lines.is_empty() {
                blocks.push(lines.join("\n"));
            }
        };
        paragraph(self.uses.into_iter().collect());
        for text in self.macros.into_values() {
            paragraph(vec![text]);
        }
        paragraph(self.values.into_iter().collect());
        for (name, mut texts) in self.types {
            texts.extend(render_impls(self.impls.remove(&name).unwrap_or_default()));
            paragraph(texts);
        }
        paragraph(self.functions.into_iter().collect());
        for impls in self.impls.into_values() {
            paragraph(render_impls(impls));
        }
        blocks
    }
}

/// Inherent impl blocks with the same header are joined; trait impls are one line each.
fn render_impls(impls: Vec<syn::ItemImpl>) -> Vec<String> {
    let mut inherent: BTreeMap<String, syn::ItemImpl> = BTreeMap::new();
    let mut traits = BTreeSet::new();
    for mut item in impls {
        let items = std::mem::take(&mut item.items);
        let header = without_bodies(&unparse(syn::Item::Impl(item.clone())), ";");
        if item.trait_.is_some() {
            traits.insert(header);
        } else {
            inherent.entry(header).or_insert(item).items.extend(items);
        }
    }
    inherent
        .into_values()
        .map(|item| without_bodies(&unparse(syn::Item::Impl(item)), ";"))
        .chain(traits)
        .collect()
}

fn unparse(item: syn::Item) -> String {
    prettyplease::unparse(&syn::File {
        shebang: None,
        attrs: Vec::new(),
        items: vec![item],
    })
    .lines()
    .filter(|line| !line.trim().is_empty())
    .collect::<Vec<_>>()
    .join("\n")
    .replace(
        &format!("{{\n    {PRIVATE_FIELDS}: (),\n}}"),
        "{ /* private fields */ }",
    )
    .replace(&format!("{PRIVATE_FIELDS}: (),"), "/* private fields */")
}

/// Ends each function whose body [`PublicPart`] emptied with `ending` in place of its ` {}`.
fn without_bodies(text: &str, ending: &str) -> String {
    let mut lines: Vec<String> = Vec::new();
    for line in text.lines() {
        if line.trim() == "{}" {
            // After a where clause the braces have a line of their own.
            let last = lines.last_mut().expect("a body follows its signature");
            *last = format!("{}{ending}", last.trim_end_matches(','));
        } else if let Some(signature) = line.strip_suffix(" {}") {
            lines.push(format!("{signature}{ending}"));
        } else {
            lines.push(line.to_owned());
        }
    }
    lines.join("\n")
}

/// Whether the attribute declares a datum. It stays in the text because it says that the type is
/// stored and synced under a public name, so its shape binds more than the crate's callers.
pub(super) fn is_datum(attr: &syn::Attribute) -> bool {
    attr.path()
        .segments
        .last()
        .is_some_and(|segment| segment.ident == "datum")
}

/// Removes everything from a declaration that is not part of its contract.
struct PublicPart;

impl VisitMut for PublicPart {
    fn visit_attributes_mut(&mut self, attrs: &mut Vec<syn::Attribute>) {
        attrs.retain(|attr| {
            [
                "cfg",
                "deprecated",
                "derive",
                "non_exhaustive",
                "proc_macro",
                "proc_macro_attribute",
                "proc_macro_derive",
            ]
            .iter()
            .any(|kept| attr.path().is_ident(kept))
                || is_datum(attr)
        });
    }

    fn visit_block_mut(&mut self, block: &mut syn::Block) {
        block.stmts.clear();
    }

    fn visit_item_const_mut(&mut self, item: &mut syn::ItemConst) {
        syn::visit_mut::visit_item_const_mut(self, item);
        hide_expression(&mut item.expr);
    }

    fn visit_item_static_mut(&mut self, item: &mut syn::ItemStatic) {
        syn::visit_mut::visit_item_static_mut(self, item);
        hide_expression(&mut item.expr);
    }

    fn visit_impl_item_const_mut(&mut self, item: &mut syn::ImplItemConst) {
        syn::visit_mut::visit_impl_item_const_mut(self, item);
        hide_expression(&mut item.expr);
    }

    fn visit_trait_item_const_mut(&mut self, item: &mut syn::TraitItemConst) {
        syn::visit_mut::visit_trait_item_const_mut(self, item);
        if let Some((_, expr)) = &mut item.default {
            hide_expression(expr);
        }
    }

    fn visit_item_struct_mut(&mut self, item: &mut syn::ItemStruct) {
        syn::visit_mut::visit_item_struct_mut(self, item);
        match &mut item.fields {
            syn::Fields::Named(fields) => {
                let all = std::mem::take(&mut fields.named);
                let count = all.len();
                fields.named = all.into_iter().filter(|field| is_pub(&field.vis)).collect();
                if fields.named.len() < count {
                    let name = quote::format_ident!("{PRIVATE_FIELDS}");
                    fields.named.push(syn::parse_quote!(#name: ()));
                }
            }
            syn::Fields::Unnamed(fields) => {
                for field in &mut fields.unnamed {
                    if !is_pub(&field.vis) {
                        *field = syn::Field {
                            attrs: Vec::new(),
                            vis: syn::Visibility::Inherited,
                            mutability: syn::FieldMutability::None,
                            ident: None,
                            colon_token: None,
                            ty: syn::parse_quote!(_),
                        };
                    }
                }
            }
            syn::Fields::Unit => {}
        }
    }
}

/// A literal is part of what a constant promises, such as a method's name or a limit. Any other
/// expression is how the value is computed.
fn hide_expression(expr: &mut syn::Expr) {
    let literal = match expr {
        syn::Expr::Lit(_) => true,
        syn::Expr::Unary(unary) => matches!(*unary.expr, syn::Expr::Lit(_)),
        _ => false,
    };
    if !literal {
        *expr = syn::parse_quote!(_);
    }
}

fn public_part(item: &syn::Item) -> syn::Item {
    let mut item = item.clone();
    PublicPart.visit_item_mut(&mut item);
    item
}

/// The header of a trait impl, or the public items of an inherent one, `None` if it has none.
fn public_impl(item: &syn::ItemImpl) -> Option<syn::ItemImpl> {
    if is_doc_hidden(&item.attrs) {
        return None;
    }
    let mut item = item.clone();
    if item.trait_.is_some() {
        item.items.clear();
    } else {
        item.items.retain(|item| match item {
            syn::ImplItem::Fn(item) => is_pub(&item.vis) && !is_doc_hidden(&item.attrs),
            syn::ImplItem::Const(item) => is_pub(&item.vis) && !is_doc_hidden(&item.attrs),
            _ => false,
        });
        if item.items.is_empty() {
            return None;
        }
    }
    PublicPart.visit_item_impl_mut(&mut item);
    Some(item)
}

/// Prints the macro with its transcribers emptied. The matchers are what a caller depends on, and
/// they keep their order because the first that matches wins.
fn render_macro(item: &syn::ItemMacro) -> String {
    let mut arms = proc_macro2::TokenStream::new();
    let mut tokens = item.mac.tokens.clone().into_iter();
    while let Some(token) = tokens.next() {
        if matches!(&token, proc_macro2::TokenTree::Punct(punct) if punct.as_char() == ';') {
            continue;
        }
        arms.extend([token]);
        arms.extend(quote::quote!(=> {};));
        // Past the `=>`, up to and including the transcriber.
        for token in tokens.by_ref() {
            if matches!(token, proc_macro2::TokenTree::Group(_)) {
                break;
            }
        }
    }
    let mut item = item.clone();
    item.attrs.retain(|attr| attr.path().is_ident("cfg"));
    item.mac.tokens = arms;
    unparse(syn::Item::Macro(item)).replace(" => {};", ";")
}

/// The external crate each imported name comes from, for the names `module` imports directly.
fn imports(module: &Module, external_crates: &BTreeSet<String>) -> BTreeMap<String, String> {
    let mut imports = BTreeMap::new();
    for item in &module.items {
        let syn::Item::Use(item) = item else {
            continue;
        };
        for leaf in flatten_use(&item.tree) {
            if let Some(root) = leaf.path.first()
                && external_crates.contains(root)
                && let Some(name) = leaf.rename.or(leaf.name)
                && name != "_"
            {
                let name = if name == "self" {
                    leaf.path.last().unwrap_or(root).clone()
                } else {
                    name
                };
                imports.insert(name, root.clone());
            }
        }
    }
    imports
}

/// Adds the external crates whose types `item` names in a signature, by full path or through an
/// import. Derives and the traits a type implements are not counted: they do not force a caller
/// to use the crate.
fn record_external(
    item: &syn::Item,
    imports: &BTreeMap<String, String>,
    external_crates: &BTreeSet<String>,
    external: &mut BTreeSet<String>,
) {
    struct Paths<'a> {
        imports: &'a BTreeMap<String, String>,
        external_crates: &'a BTreeSet<String>,
        external: &'a mut BTreeSet<String>,
    }
    impl<'ast> Visit<'ast> for Paths<'_> {
        fn visit_attribute(&mut self, _: &'ast syn::Attribute) {}
        fn visit_path(&mut self, path: &'ast syn::Path) {
            if let Some(first) = path.segments.first() {
                let name = first.ident.to_string();
                if path.segments.len() > 1 && self.external_crates.contains(&name) {
                    self.external.insert(name);
                } else if let Some(root) = self.imports.get(&name) {
                    self.external.insert(root.clone());
                }
            }
            syn::visit::visit_path(self, path);
        }
    }
    Paths {
        imports,
        external_crates,
        external,
    }
    .visit_item(item);
}

fn record_use_roots(
    line: &str,
    external_crates: &BTreeSet<String>,
    external: &mut BTreeSet<String>,
) {
    let root = line
        .trim_start_matches("pub use ")
        .split([':', ' ', ';'])
        .next()
        .unwrap_or_default();
    if external_crates.contains(root) {
        external.insert(root.to_owned());
    }
}

fn module_file(
    attrs: &[syn::Attribute],
    name: &str,
    child_directory: &Path,
    file_directory: &Path,
) -> Res<PathBuf> {
    for attr in attrs {
        if attr.path().is_ident("path")
            && let syn::Meta::NameValue(meta) = &attr.meta
            && let syn::Expr::Lit(expr) = &meta.value
            && let syn::Lit::Str(path) = &expr.lit
        {
            return Ok(file_directory.join(path.value()));
        }
    }
    let file = child_directory.join(format!("{name}.rs"));
    let nested = child_directory.join(name).join("mod.rs");
    eyre::ensure!(
        file.is_file() || nested.is_file(),
        "module `{name}` has neither {} nor {}",
        file.display(),
        nested.display()
    );
    Ok(if file.is_file() { file } else { nested })
}

fn is_pub(vis: &syn::Visibility) -> bool {
    matches!(vis, syn::Visibility::Public(_))
}

/// `cfg(test)`, alone or as a condition of `cfg(all(…))`.
fn is_cfg_test(attrs: &[syn::Attribute]) -> bool {
    let is_test = |meta: &syn::Meta| meta.path().is_ident("test");
    attrs
        .iter()
        .filter(|attr| attr.path().is_ident("cfg"))
        .filter_map(|attr| attr.parse_args::<syn::Meta>().ok())
        .any(|condition| match &condition {
            syn::Meta::List(all) if all.path.is_ident("all") => all
                .parse_args_with(Punctuated::<syn::Meta, syn::Token![,]>::parse_terminated)
                .is_ok_and(|conditions| conditions.iter().any(is_test)),
            condition => is_test(condition),
        })
}

fn is_doc_hidden(attrs: &[syn::Attribute]) -> bool {
    attrs.iter().any(|attr| {
        attr.path().is_ident("doc")
            && matches!(&attr.meta, syn::Meta::List(list) if list.tokens.to_string() == "hidden")
    })
}

fn cfg_text(attr: &syn::Attribute) -> String {
    let mut marker: syn::ItemStruct = syn::parse_quote!(
        struct Marker;
    );
    marker.attrs.push(attr.clone());
    unparse(syn::Item::Struct(marker))
        .lines()
        .filter(|line| !line.starts_with("struct"))
        .map(str::trim)
        .collect()
}

fn attributes(item: &syn::Item) -> &[syn::Attribute] {
    match item {
        syn::Item::Const(item) => &item.attrs,
        syn::Item::Enum(item) => &item.attrs,
        syn::Item::Fn(item) => &item.attrs,
        syn::Item::Impl(item) => &item.attrs,
        syn::Item::Macro(item) => &item.attrs,
        syn::Item::Mod(item) => &item.attrs,
        syn::Item::Static(item) => &item.attrs,
        syn::Item::Struct(item) => &item.attrs,
        syn::Item::Trait(item) => &item.attrs,
        syn::Item::Type(item) => &item.attrs,
        syn::Item::Union(item) => &item.attrs,
        syn::Item::Use(item) => &item.attrs,
        _ => &[],
    }
}

/// The visibility and name of the items a module can export by name.
fn named(item: &syn::Item) -> Option<(&syn::Visibility, &syn::Ident)> {
    match item {
        syn::Item::Const(item) => Some((&item.vis, &item.ident)),
        syn::Item::Enum(item) => Some((&item.vis, &item.ident)),
        syn::Item::Fn(item) => Some((&item.vis, &item.sig.ident)),
        syn::Item::Static(item) => Some((&item.vis, &item.ident)),
        syn::Item::Struct(item) => Some((&item.vis, &item.ident)),
        syn::Item::Trait(item) => Some((&item.vis, &item.ident)),
        syn::Item::Type(item) => Some((&item.vis, &item.ident)),
        syn::Item::Union(item) => Some((&item.vis, &item.ident)),
        _ => None,
    }
}

fn item_ident(item: &syn::Item) -> Option<&syn::Ident> {
    named(item).map(|(_, ident)| ident)
}

fn is_public_item(item: &syn::Item) -> bool {
    named(item).is_some_and(|(vis, _)| is_pub(vis)) && !is_doc_hidden(attributes(item))
}

/// The name of an item that an impl block can be about: a type, or a trait in `impl dyn Trait`.
fn type_name(item: &syn::Item) -> Option<String> {
    match item {
        syn::Item::Const(_) | syn::Item::Fn(_) | syn::Item::Static(_) => None,
        item => item_ident(item).map(ToString::to_string),
    }
}

fn self_type_name(ty: &syn::Type) -> Option<String> {
    let bound = |bounds: &Punctuated<syn::TypeParamBound, _>| match bounds.first() {
        Some(syn::TypeParamBound::Trait(bound)) => bound
            .path
            .segments
            .last()
            .map(|segment| segment.ident.to_string()),
        _ => None,
    };
    match ty {
        syn::Type::Path(ty) => ty
            .path
            .segments
            .last()
            .map(|segment| segment.ident.to_string()),
        syn::Type::Reference(ty) => self_type_name(&ty.elem),
        syn::Type::Paren(ty) => self_type_name(&ty.elem),
        syn::Type::TraitObject(ty) => bound(&ty.bounds),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn render(files: &[(&str, &str)]) -> String {
        let directory = tempfile::tempdir().unwrap();
        for (name, text) in files {
            let path = directory.path().join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, text).unwrap();
        }
        let external = ["serde_json", "tokio", "uuid"].map(String::from).into();
        PublicApi::read("krate", &directory.path().join("lib.rs"), &external)
            .unwrap()
            .render()
    }

    #[test]
    fn a_module_reads_as_its_rust_declarations() {
        let rendered = render(&[
            (
                "lib.rs",
                r#"
                //! Crate docs.
                pub mod node;
                mod hidden { pub struct Unreachable; }
                "#,
            ),
            (
                "node.rs",
                r#"
                use serde_json::Value;
                /// A docs line that must not show.
                #[derive(Debug, Clone)]
                #[serde(rename_all = "camelCase")]
                pub struct Info { /// field docs
                    pub id: [u8; 16], pub body: Value, secret: tokio::sync::Mutex<u8> }
                #[macros::datum(authority = "org.example", name = "note")]
                pub struct Note { #[serde(default)] pub text: String }
                pub struct Opaque { secret: u8 }
                pub struct Wrapper(pub u32, String);
                #[non_exhaustive]
                pub enum Failure { #[error("no: {0}")] Denied(String), Lost { at: u64 } }
                impl Info {
                    pub const LIMIT: usize = 16;
                    pub const COMPUTED: usize = 4 * 4;
                    pub fn new<T>(from: T) -> Self where T: Into<Value> { todo!() }
                    fn private(&self) {}
                }
                impl std::fmt::Display for Failure { fn fmt(&self) {} }
                pub trait Store { type Key; const KIND: &'static str; fn get(&self, key: Self::Key) -> bool; fn close(&self) {} }
                trait Internal {}
                impl Internal for Info {}
                pub const NAME: &str = "org.example.node";
                pub async fn open(path: &str) -> Result<Info, Failure> { todo!() }
                #[cfg(test)]
                pub fn only_in_tests() {}
                "#,
            ),
        ]);
        assert_eq!(
            rendered,
            r#"# Public API of `krate`

Written by `cargo x guardrails api --package krate --bless`.

External crates in signatures: `serde_json`.

## krate::node

```rust
pub const NAME: &str = "org.example.node";

#[non_exhaustive]
pub enum Failure {
    Denied(String),
    Lost { at: u64 },
}
impl std::fmt::Display for Failure;

#[derive(Debug, Clone)]
pub struct Info {
    pub id: [u8; 16],
    pub body: Value,
    /* private fields */
}
impl Info {
    pub const LIMIT: usize = 16;
    pub const COMPUTED: usize = _;
    pub fn new<T>(from: T) -> Self
    where
        T: Into<Value>;
}

#[macros::datum(authority = "org.example", name = "note")]
pub struct Note {
    pub text: String,
}

pub struct Opaque { /* private fields */ }

pub trait Store {
    type Key;
    const KIND: &'static str;
    fn get(&self, key: Self::Key) -> bool;
    fn close(&self) { .. }
}

pub struct Wrapper(pub u32, _);

pub async fn open(path: &str) -> Result<Info, Failure>;
```
"#
        );
    }

    #[test]
    fn an_item_is_listed_where_a_caller_can_name_it() {
        let rendered = render(&[
            (
                "lib.rs",
                r#"
                mod engine;
                mod glue { pub use crate::engine::Part; pub struct Extra; }
                pub mod open { pub struct Known; }
                pub use engine::Engine;
                pub use glue::*;
                pub use open::Known;
                pub use uuid::Uuid;
                "#,
            ),
            (
                "engine.rs",
                r#"
                mod start;
                pub struct Engine;
                pub struct Part;
                pub struct NotExported;
                impl NotExported { pub fn nothing(&self) {} }
                "#,
            ),
            (
                "engine/start.rs",
                "use super::Engine; impl Engine { pub fn start(&self, id: uuid::Uuid) {} }",
            ),
        ]);
        let declarations = declaration_lines(&rendered);
        assert_eq!(
            declarations.iter().map(String::as_str).collect::<Vec<_>>(),
            [
                "krate: impl Engine {",
                "krate: pub fn start(&self, id: uuid::Uuid);",
                "krate: pub struct Engine;",
                "krate: pub struct Extra;",
                "krate: pub struct Part;",
                "krate: pub use open::Known;",
                "krate: pub use uuid::Uuid;",
                "krate: }",
                "krate::open: pub struct Known;",
            ]
            .map(|line| line.replace("krate: pub fn", "krate:     pub fn"))
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>()
        );
        assert!(rendered.contains("External crates in signatures: `uuid`."));
    }

    #[test]
    fn exported_macros_list_their_matchers_at_the_crate_root() {
        let rendered = render(&[(
            "lib.rs",
            r#"
            #[macro_export]
            macro_rules! export_thing {
                ($thing:ty => [$($method:ty),* $(,)?]) => { impl X for $thing {} };
                () => { compile_error!("needs a type") };
            }
            #[doc(hidden)]
            #[macro_export]
            macro_rules! __helper { ($x:expr) => { $x }; }
            macro_rules! private_macro { () => {}; }
            mod hidden_module {
                #[macro_export]
                macro_rules! from_private_module { [$a:ident] => {}; }
                pub fn not_public_here() {}
            }
            #[cfg(test)]
            mod tests {
                #[macro_export]
                macro_rules! test_only { () => {}; }
            }
            "#,
        )]);
        let code = rendered.split("```rust\n").nth(1).unwrap();
        assert_eq!(
            code,
            "macro_rules! export_thing {\n    \
                 ($thing:ty => [$($method:ty),* $(,)?]);\n    \
                 ();\n\
             }\n\n\
             macro_rules! from_private_module {\n    \
                 [$a:ident];\n\
             }\n```\n"
        );
    }
}
