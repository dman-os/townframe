//! Engine-neutral declarations of the theme lab micro: the editor of one theme.
//!
//! The lab has no panel and stores nothing. It contributes one row to a collection of its own
//! ([`Editors`]), and a library that holds themes mounts the view that row names, giving it the
//! theme's name and CSS and a callback to save through ([`EditorInputs`]). So the lab never learns
//! which drawer a theme came from and holds no access to it: saving is the library's act, under the
//! library's authority. A row, unlike a requirement, is read without starting the lab.
//!
//! It requires three of the shell's publications: the navigation rack for its app bar, and the
//! `get-theme` and `set-theme` calls, because applying a draft is a local act that saves nothing.
//! The wasm guest reads only the constants and the types; the composition root reads `manifest()`.
use clay_mdk::CollectionCapability;
use clay_mdk::CollectionDecl;
use clay_mdk::ComponentDecl;
use clay_mdk::DeclaredCollection;
use clay_mdk::Link;
use clay_mdk::LinkContract;
use clay_mdk::ManifestBuilder;
use clay_mdk::MicroManifest;
use clay_mdk::Necessity;
use clay_mdk::Nsid;
use clay_mdk::PackageDecl;
use clay_mdk::ParameterizedView;
use clay_mdk::Sidecar;
use clay_mdk::ValueSchema;
use serde::Deserialize;
use serde::Serialize;
use serde_json::json;

pub const ID: &str = "dayframe.theme-lab";
pub const PACKAGE_VERSION: u32 = 3;
/// The NSID prefix the theme lab holds.
pub const AUTHORITY: &str = "org.example.dayframe.themelab";
/// The theme lab's one presentation: the CSS editor, its preview and its actions.
pub const EDITOR: &str = "editor";
/// The local binding name under which the lab contributes its row to [`Editors`].
pub const EDITORS_BINDING: &str = "editors";
/// The contract of [`EditorInputs::on_save`].
pub const SAVE: &str = "org.example.dayframe.themelab.save";
const EDITOR_INPUTS: &str = "org.example.dayframe.themelab.editorInputs";
/// The local binding names under which it requires what it uses of the shell. They are local
/// names: the catalog resolves each requirement by the contract it names to the micro serving
/// it.
pub const SHELL_NAVIGATION_RACK: &str = micro_shell_manifest::NAVIGATION_RACK;
pub const SHELL_GET_THEME: &str = micro_shell_manifest::GET_THEME;
pub const SHELL_SET_THEME: &str = micro_shell_manifest::SET_THEME;

/// The theme lab package's identity.
pub struct ThemeLab;

impl PackageDecl for ThemeLab {
    const ID: &'static str = ID;
    const VERSION: u32 = PACKAGE_VERSION;
    const AUTHORITY: &'static str = AUTHORITY;
}

/// The theme one mount of the editor starts from. The text is a draft in the lab until it is saved
/// or applied, and those are separate acts.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EditorInputs {
    pub title: String,
    pub css: String,
    /// Whether this theme itself can be saved: it is stored, and the reader may write it. When it is
    /// not, the lab offers only [`SaveRequest::copy`].
    pub writable: bool,
    pub on_save: Link,
}

/// What the lab asks of the library. `copy` makes a new theme and leaves the one that was opened as
/// it is. The library answers once the theme is stored, or with the reason it is not.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SaveRequest {
    pub title: String,
    pub css: String,
    pub copy: bool,
}

/// The theme lab's presentation, published as [`EDITOR`].
pub struct ThemeEditor;

impl ComponentDecl for ThemeEditor {
    const NAME: &'static str = EDITOR;
    const PROPS_SCHEMA: Option<&'static str> = Some(EDITOR_INPUTS);
}

impl ParameterizedView for ThemeEditor {
    type Props = EditorInputs;
}

/// One theme editor a library can mount.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Editor {
    pub title: String,
    /// A view taking [`EditorInputs`].
    pub editor: Link,
}

/// The installed theme editors.
pub struct Editors;

impl CollectionDecl for Editors {
    const NSID: &'static str = "org.example.dayframe.themelab.editors";
    type Key = String;
    type Value = Editor;
}

impl DeclaredCollection for Editors {
    const KEY_SCHEMA: &'static str = "org.example.dayframe.themelab.editorKey";
    const VALUE_SCHEMA: &'static str = "org.example.dayframe.themelab.editorEntry";
    const SELECTOR_SCHEMA: &'static str = "org.example.dayframe.themelab.editorSelector";
    const OFFERED: &'static [CollectionCapability] =
        &[CollectionCapability::Read, CollectionCapability::Register];
}

/// The theme lab's package declaration. Its row is declared, so a library sees it while the lab is
/// stopped, and mounting the editor is what starts it.
pub fn manifest() -> MicroManifest {
    ManifestBuilder::new()
        .view::<ThemeEditor>()
        .declares::<Editors>()
        .schema(ValueSchema::main(
            Editors::KEY_SCHEMA,
            json!({"type":"string"}),
            [],
        ))
        .schema(ValueSchema::main(
            Editors::VALUE_SCHEMA,
            json!({
                "type":"object", "required":["title","editor"],
                "properties":{"title":{"type":"string"},"editor":{"type":"unknown"}}
            }),
            [("/editor", LinkContract::Presentation)],
        ))
        .schema(ValueSchema::main(
            EDITOR_INPUTS,
            json!({
                "type":"object", "required":["title","css","writable","onSave"],
                "properties":{
                    "title":{"type":"string"}, "css":{"type":"string"},
                    "writable":{"type":"boolean"}, "onSave":{"type":"unknown"}
                }
            }),
            [("/onSave", LinkContract::Callback(Nsid::literal(SAVE)))],
        ))
        .requires(
            SHELL_NAVIGATION_RACK,
            micro_shell_manifest::NAVIGATION_RACK_CONTRACT,
            Necessity::Required,
        )
        .requires(
            SHELL_GET_THEME,
            micro_shell_manifest::GET_THEME_CONTRACT,
            Necessity::Required,
        )
        .requires(
            SHELL_SET_THEME,
            micro_shell_manifest::SET_THEME_CONTRACT,
            Necessity::Required,
        )
        .writes::<Editors>(EDITORS_BINDING, Necessity::Required)
        .contributes::<Editors>("editor", ID, |at| Editor {
            title: "Theme Lab".into(),
            editor: at.own::<ThemeEditor>(),
        })
        .build()
}

/// The theme lab package as its sidecar carries it: identity, authority and manifest.
pub fn sidecar() -> Sidecar {
    Sidecar::of::<ThemeLab>(manifest())
}

#[cfg(test)]
mod tests {
    use clay_mdk::host::declared_rows;

    use super::*;

    // The manifest is wire data (ADR 030 §11); the snapshot follows the current shape so drift
    // is a reviewable diff.
    #[test]
    fn manifest_wire_shape_is_reviewable() {
        insta::assert_yaml_snapshot!(sidecar());
    }

    #[test]
    fn the_manifest_declares_an_editor_row_and_is_served_by_the_shell() {
        sidecar().validate().unwrap();
        let rows = declared_rows(&clay_mdk::MicroId::local(ID), &sidecar()).unwrap();
        assert_eq!(rows.keys().collect::<Vec<_>>(), [EDITORS_BINDING]);
        // Every requirement names a contract the shell serves, as a method or as a view, which
        // is what the catalog resolves it by.
        let shell = micro_shell_manifest::sidecar();
        for request in &sidecar().manifest.requires {
            assert!(
                shell
                    .manifest
                    .endpoints
                    .values()
                    .any(|endpoint| match endpoint {
                        clay_mdk::Endpoint::Method { nsid } => nsid == request.contract.nsid(),
                        clay_mdk::Endpoint::View { implements, .. } => {
                            implements.as_ref() == Some(request.contract.nsid())
                        }
                        _ => false,
                    }),
                "the shell serves no {}",
                request.contract
            );
        }
    }
}
