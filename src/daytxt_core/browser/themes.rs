//! A saved Themes list. The caller confirms the drawer, not the stored view or its URL.
//! Reading a stylesheet never gives it permission to style anything.

use super::BrowseError;
use super::BrowseError::InvalidThemes;
use super::Coverage;
use super::Session;
use super::document::docs;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumPin;
use big_cabinet_core::DatumReference;
use big_cabinet_core::DatumTag;
use big_cabinet_core::DocId;
use big_cabinet_core::Location as CabinetLocation;
use big_cabinet_core::ReferenceDocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::datum::Extra;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::doc::CreateDoc;
use big_cabinet_core::doc::DatumKinds;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DrawerReach;
use big_cabinet_core::doc::ReadDatums;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::node::DrawerRef;
use clay_cabinet::DatumSelector;
use daytxt_views::Presentation;
use daytxt_views::Query;
use daytxt_views::Theme;
use daytxt_views::location::Location;
use daytxt_views::location::ViewLocation;
use daytxt_views::navigation::View;
use daytxt_views::presentation::Layout;
use daytxt_views::query::Drawers;
use daytxt_views::query::Source;
use futures::StreamExt;
use futures::TryStreamExt;
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::collections::BTreeMap;
use std::collections::BTreeSet;

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;

const QUERY: &str = "org.example.daytxt.query/themes";

fn pin(document: ReferenceDocId, key: DatumKey) -> DatumPin {
    let reference = DatumReference::new(document, key);
    DatumPin::new(CabinetLocation::new(reference, None).unwrap())
}

fn reach(access: DrawerAccess, tags: impl IntoIterator<Item = DatumTag>) -> DrawerReach {
    let read = DatumKinds::Only(tags.into_iter().collect());
    DrawerReach {
        access,
        write: if access == DrawerAccess::Write {
            read.clone()
        } else {
            DatumKinds::Only(BTreeSet::new())
        },
        read,
    }
}

fn accepted<T: DatumMember + DeserializeOwned>(datum: Option<DatumRead>) -> Result<T, BrowseError> {
    let Some(DatumRead::Accepted { value, .. }) = datum else {
        return Err(InvalidThemes("missing or unaccepted record"));
    };
    if value["$type"] != T::ID || value["version"] != 1 {
        return Err(InvalidThemes("unsupported record type or version"));
    }
    serde_json::from_value(value).map_err(|_| InvalidThemes("malformed record"))
}

impl Session {
    async fn create_theme_document(
        &self,
        drawer: &DrawerRef,
        command: &CommandId,
        datums: BTreeMap<DatumKey, Value>,
    ) -> Result<DocId, BrowseError> {
        self.check_drawer(drawer).await?;
        let capability = self
            .docs_handle(
                drawer,
                reach(
                    DrawerAccess::Write,
                    datums.keys().map(|key| key.tag().clone()),
                ),
            )
            .await?;
        let receipt = self
            .operator()
            .call(CreateDoc {
                capability,
                command: command.clone(),
                placement: format!("owned {}", DocId::new(drawer.drawer.node().0)),
                datums,
            })
            .await
            .map_err(docs)?;
        self.invalidate_drawers();
        Ok(receipt.doc_id)
    }

    /// Create the view, list and fixed query together. The receipt identifies the new
    /// definition; adding its location to a navigation profile is a separate operation.
    pub async fn create_themes_view(
        &self,
        drawer: &DrawerRef,
        command: &CommandId,
    ) -> Result<Location, BrowseError> {
        let key = DatumKey::from_text(View::ID, "main").unwrap();
        let list = Presentation::LIST.parse::<DatumKey>().unwrap();
        let source = QUERY.parse::<DatumKey>().unwrap();
        let view = View {
            version: 1,
            title: "Themes".into(),
            context: Some(drawer.into()),
            presentation: pin(ReferenceDocId::SelfDoc, list.clone()),
            alternatives: None,
            extra: Extra::from_iter([("$type".into(), View::ID.into())]),
        };
        let presentation = Presentation {
            source: pin(ReferenceDocId::SelfDoc, source.clone()),
            ..Presentation::list()
        };
        let query = Query {
            from: Source::Drawers(Drawers {
                refs: vec![drawer.into()],
                extra: Extra::default(),
            }),
            ..Query::themes()
        };
        let datums = [
            (key.clone(), serde_json::to_value(view).unwrap()),
            (list, serde_json::to_value(presentation).unwrap()),
            (source, serde_json::to_value(query).unwrap()),
        ];
        let doc = self
            .create_theme_document(drawer, command, datums.into())
            .await?;
        Ok(Location::View(ViewLocation {
            definition: pin(ReferenceDocId::Concrete(doc), key),
            through: Some(drawer.into()),
            extra: Extra::default(),
        }))
    }

    /// Store the sheet verbatim. Validation for application belongs to the trusted host.
    pub async fn save_theme(
        &self,
        drawer: &DrawerRef,
        title: String,
        css: String,
        command: &CommandId,
    ) -> Result<DocId, BrowseError> {
        let key = DatumKey::from_text(Theme::ID, "main").unwrap();
        let theme = Theme {
            version: 1,
            title,
            css,
            extra: Extra::from_iter([("$type".into(), Theme::ID.into())]),
        };
        self.create_theme_document(
            drawer,
            command,
            [(key, serde_json::to_value(theme).unwrap())].into(),
        )
        .await
    }

    // This reader supports one local list and one local query, all at the current
    // frontier. Any historical pin would require an independent read, never a fallback.
    async fn themes_selector(
        &self,
        drawer: &DrawerRef,
        location: &Location,
    ) -> Result<DatumSelector, BrowseError> {
        let Location::View(target) = location else {
            return Err(InvalidThemes("expected a view location"));
        };
        if target.through.as_ref().map(|d| d.drawer_ref()).as_ref() != Some(drawer) {
            return Err(BrowseError::Denied);
        }
        let definition = target.definition.location();
        let reference = definition.reference();
        let ReferenceDocId::Concrete(doc) = reference.document() else {
            return Err(InvalidThemes("expected a concrete view document"));
        };
        if definition.fragment().is_some()
            || !reference.heads().is_empty()
            || reference.key().tag().as_str() != View::ID
        {
            return Err(InvalidThemes("expected a current whole view"));
        }
        self.check_drawer(drawer).await?;
        let list = Presentation::LIST.parse::<DatumKey>().unwrap();
        let source = QUERY.parse::<DatumKey>().unwrap();
        let keys = [reference.key().clone(), list.clone(), source.clone()];
        let capability = self
            .docs_handle(
                drawer,
                reach(DrawerAccess::Read, keys.iter().map(|key| key.tag().clone())),
            )
            .await?;
        let mut read = self
            .operator()
            .call(ReadDatums {
                capability,
                doc_id: doc.clone(),
                at: At::Current,
                datums: Some(keys.into()),
                optimistic: false,
            })
            .await
            .map_err(docs)?;
        let view: View = accepted(read.datums.remove(reference.key()))?;
        if view.context.as_ref().map(|d| d.drawer_ref()).as_ref() != Some(drawer) {
            return Err(BrowseError::Denied);
        }
        if view.presentation.location() != pin(ReferenceDocId::SelfDoc, list.clone()).location() {
            return Err(InvalidThemes("expected a current local list"));
        }
        let presentation: Presentation = accepted(read.datums.remove(&list))?;
        let resolved = presentation
            .resolve(doc)
            .map_err(|_| InvalidThemes("unsupported presentation"))?;
        if !matches!(resolved.layout, Layout::List { .. })
            || presentation.source.location()
                != pin(ReferenceDocId::SelfDoc, source.clone()).location()
        {
            return Err(InvalidThemes("expected a list of the current local query"));
        }
        let query: Query = accepted(read.datums.remove(&source))?;
        let (predicate, datums) = query.lower_themes(drawer)?;
        if !matches!(query.from, Source::Drawers(_)) {
            return Err(InvalidThemes("expected a fixed source"));
        }
        Ok(DatumSelector { predicate, datums })
    }

    /// Snapshot of the local index, not a live subscription or a sync receipt. Reopen
    /// to see later changes, including a write that has not reached the index yet.
    pub async fn themes(
        &self,
        drawer: &DrawerRef,
        location: &Location,
    ) -> Result<Vec<Theme>, BrowseError> {
        let generation = self.generation();
        let selector = self.themes_selector(drawer, location).await?;
        let capability = self
            .docs_handle(
                drawer,
                reach(DrawerAccess::Read, [DatumTag::new(Theme::ID).unwrap()]),
            )
            .await?;
        // A separate registry and read-only handle: the note visit never gains theme reach.
        let feeds = self.datum_feeds();
        let mut board = self
            .lease_board(generation, &feeds, capability, selector)
            .await?;
        while board.coverage() == Coverage::Partial {
            board.follow().await?;
        }
        // Read only selected keys at their indexed heads. Multiple slots at the same
        // frontier need one document hydration, not a separate trip for each slot.
        let mut groups = BTreeMap::new();
        for ((doc, key), row) in board.rows() {
            groups
                .entry((doc, &row.doc_heads))
                .or_insert_with(BTreeSet::new)
                .insert(key.clone());
        }
        let mut reads = futures::stream::iter(groups)
            .map(|((doc, heads), keys)| {
                self.operator().call(ReadDatums {
                    capability,
                    doc_id: doc.clone(),
                    at: At::Heads(heads.clone()),
                    datums: Some(keys),
                    optimistic: false,
                })
            })
            .buffered(8);
        let mut themes = Vec::new();
        while let Some(read) = reads.try_next().await.map_err(docs)? {
            if !board.is_current() {
                return Err(BrowseError::Superseded);
            }
            for datum in read.datums.into_values() {
                themes.push(accepted(Some(datum))?);
            }
        }
        Ok(themes)
    }
}
