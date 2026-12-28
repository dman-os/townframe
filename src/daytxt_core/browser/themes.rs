//! The end user's themes as Cabinet holds them: reading every one this device can reach, founding a
//! new one and saving over one that was read. A theme has a drawer of its own, because a drawer is
//! what is shared and what may later hold the theme's assets.
//!
//! Reading a stylesheet never gives it permission to style anything. Applying one is the shell's
//! act, and the shell checks it then.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumPin;
use big_cabinet_core::DatumReference;
use big_cabinet_core::DatumTag;
use big_cabinet_core::DocId;
use big_cabinet_core::Location as CabinetLocation;
use big_cabinet_core::ReferenceDocId;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::datum::Extra;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::CreateDoc;
use big_cabinet_core::doc::DatumKinds;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DatumVersion;
use big_cabinet_core::doc::DrawerReach;
use big_cabinet_core::doc::ReadDatums;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Standing;
use clay_cabinet::DatumSelector;
use clay_cabinet::RowKey;
use daytxt_views::Query;
use daytxt_views::Theme;
use daytxt_views::location::DatumLocation;
use daytxt_views::location::Location;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::future::AbortHandle;
use futures::stream::FuturesUnordered;

use super::BrowseError;
use super::BrowseError::InvalidTheme;
use super::Coverage;
use super::Session;
use super::document::docs;
use super::document::fresh_command;
use super::feed::BoardRows;

pub(super) mod micro;
mod preview;
mod view;

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;

/// One theme as it was read, and where it is.
#[derive(Clone, Debug, PartialEq)]
pub struct StoredTheme {
    pub drawer: DrawerRef,
    pub doc: DocId,
    pub key: DatumKey,
    /// What a save over it is checked against.
    pub version: DatumVersion,
    /// Whether the reader may write in its drawer.
    pub writable: bool,
    pub theme: Theme,
}

impl StoredTheme {
    /// The address of the theme as it is now, whatever version was read here.
    pub fn address(&self) -> String {
        let reference =
            DatumReference::new(ReferenceDocId::Concrete(self.doc.clone()), self.key.clone());
        Location::Datum(DatumLocation {
            subject: DatumPin::new(CabinetLocation::new(reference, None).unwrap()),
            through: Some((&self.drawer).into()),
            extra: Extra::default(),
        })
        .fragment()
        .expect("a concrete current datum has an address")
    }
}

/// The themes of one drawer.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Shelf {
    pub themes: Vec<StoredTheme>,
    /// How many of its themes this build cannot read. They are counted, so a shelf is never taken
    /// for complete when it is not.
    pub unreadable: usize,
}

/// Every drawer that lists anything, and the themes in it or why they cannot be listed.
pub type Shelves = BTreeMap<DrawerId, Result<Shelf, BrowseError>>;

fn theme_tag() -> DatumTag {
    DatumTag::new(Theme::ID).expect("a datum id is a datum tag")
}

/// Where a theme the app founds is kept in its document.
fn main_theme() -> DatumKey {
    DatumKey::from_text(Theme::ID, "main").expect("a well-formed datum key")
}

pub(super) fn is_theme(key: &DatumKey) -> bool {
    *key.tag() == theme_tag()
}

fn reach(access: DrawerAccess) -> DrawerReach {
    let read = DatumKinds::Only([theme_tag()].into());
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

fn accepted(datum: DatumRead) -> Result<(Theme, DatumVersion), BrowseError> {
    let DatumRead::Accepted { value, version, .. } = datum else {
        return Err(InvalidTheme("it is missing or was not accepted here"));
    };
    if value["$type"] != Theme::ID || value["version"] != 1 {
        return Err(InvalidTheme("it was made by a newer version"));
    }
    let theme = serde_json::from_value(value).map_err(|_| InvalidTheme("it is malformed"))?;
    Ok((theme, version))
}

/// `None` for a drawer whose contents the reader cannot read: one they left, or only relay.
fn writable(standing: Standing) -> Option<bool> {
    match standing {
        Standing::Owner => Some(true),
        Standing::Member { level } => Some(level == MemberLevel::Edit),
        Standing::Relay | Standing::Lapsed => None,
    }
}

impl Session {
    /// Creates a theme in `drawer` and returns it as a read would.
    pub async fn put_theme(
        &self,
        drawer: &DrawerRef,
        title: String,
        css: String,
    ) -> Result<StoredTheme, BrowseError> {
        let capability = self.docs_handle(drawer, reach(DrawerAccess::Write)).await?;
        let theme = Theme {
            version: 1,
            title,
            css,
            extra: Extra::from_iter([("$type".into(), Theme::ID.into())]),
        };
        let receipt = self
            .operator()
            .call(CreateDoc {
                capability,
                command: fresh_command("theme"),
                placement: format!("owned {}", DocId::new(drawer.drawer.node().0)),
                datums: [(main_theme(), serde_json::to_value(theme).unwrap())].into(),
            })
            .await
            .map_err(docs)?;
        self.invalidate_drawers();
        self.theme(drawer, &receipt.doc_id, &main_theme()).await
    }

    /// Saves `title` and `css` over `stored`, as long as it is still the version that was read:
    /// [`BrowseError::Conflict`] otherwise, with nothing written. Whatever else the theme carries
    /// stays, a field this build does not know among it.
    pub async fn save_theme(
        &self,
        stored: &StoredTheme,
        title: String,
        css: String,
    ) -> Result<StoredTheme, BrowseError> {
        let theme = Theme {
            title,
            css,
            ..stored.theme.clone()
        };
        self.write_datum(
            &stored.drawer,
            &stored.doc,
            &stored.key,
            serde_json::to_value(theme).unwrap(),
            stored.version.clone(),
        )
        .await?;
        self.theme(&stored.drawer, &stored.doc, &stored.key).await
    }

    /// The theme `key` of `doc` as it is now, read through `drawer` alone.
    pub async fn theme(
        &self,
        drawer: &DrawerRef,
        doc: &DocId,
        key: &DatumKey,
    ) -> Result<StoredTheme, BrowseError> {
        let standing = self
            .drawers()
            .await?
            .into_iter()
            .find(|view| view.drawer == *drawer)
            .ok_or(BrowseError::UnknownDrawer)?
            .standing;
        let writable = writable(standing).ok_or(match standing {
            Standing::Lapsed => BrowseError::Lapsed,
            _ => BrowseError::Denied,
        })?;
        let capability = self.docs_handle(drawer, reach(DrawerAccess::Read)).await?;
        let mut read = self
            .operator()
            .call(ReadDatums {
                capability,
                doc_id: doc.clone(),
                at: At::Current,
                datums: Some([key.clone()].into()),
                optimistic: false,
            })
            .await
            .map_err(docs)?;
        let datum = read
            .datums
            .remove(key)
            .ok_or(InvalidTheme("it is not in this document"))?;
        let (theme, version) = accepted(datum)?;
        Ok(StoredTheme {
            drawer: drawer.clone(),
            doc: doc.clone(),
            key: key.clone(),
            version,
            writable,
            theme,
        })
    }

    /// Follows the themes of every drawer the operator can read, telling `show` whenever they
    /// change, until the drawers themselves cannot be followed. One drawer that fails is an entry
    /// that says so; the others stay.
    pub(super) async fn follow_themes(&self, show: impl Fn(Shelves)) -> BrowseError {
        let shelves = RefCell::new(Shelves::new());
        // Keyed by everything a follower was started with: a change of standing starts it over.
        let mut following = BTreeMap::<DrawerId, (DrawerRef, bool, AbortHandle)>::new();
        let mut running = FuturesUnordered::new();
        let mut drawers = match self.drawers_feed().await {
            Ok(drawers) => drawers,
            Err(error) => return error,
        };
        loop {
            // A drawer that lists nothing holds no theme, and following it would keep a poll of the
            // node open for each of them.
            let wanted: BTreeMap<_, _> = drawers
                .rows()
                .into_iter()
                .filter(|view| !view.docs.is_empty())
                .filter_map(
                    |DrawerView {
                         drawer, standing, ..
                     }| {
                        Some((drawer.drawer, (drawer, writable(standing)?)))
                    },
                )
                .collect();
            following.retain(|id, (drawer, writes, follower)| {
                let kept = wanted
                    .get(id)
                    .is_some_and(|(d, w)| d == drawer && w == writes);
                if !kept {
                    follower.abort();
                    shelves.borrow_mut().remove(id);
                }
                kept
            });
            for (id, (drawer, writes)) in wanted {
                if following.contains_key(&id) {
                    continue;
                }
                let (follower, handle) = futures::future::abortable({
                    let (drawer, shelves, show) = (drawer.clone(), &shelves, &show);
                    async move {
                        let tell = |shelf| {
                            shelves.borrow_mut().insert(id, shelf);
                            show(shelves.borrow().clone());
                        };
                        let error = self
                            .follow_shelf(&drawer, writes, |shelf| tell(Ok(shelf)))
                            .await;
                        tell(Err(error));
                    }
                });
                following.insert(id, (drawer, writes, handle));
                running.push(follower);
            }
            show(shelves.borrow().clone());
            loop {
                tokio::select! {
                    moved = drawers.follow() => match moved {
                        Ok(()) => break,
                        Err(error) => return error,
                    },
                    Some(_ended) = running.next() => {}
                }
            }
        }
    }

    async fn follow_shelf(
        &self,
        drawer: &DrawerRef,
        writable: bool,
        show: impl Fn(Shelf),
    ) -> BrowseError {
        let (predicate, datums) = Query::themes()
            .lower_themes(drawer)
            .expect("the built-in query is one this build runs");
        let follow = async {
            let capability = self.docs_handle(drawer, reach(DrawerAccess::Read)).await?;
            let feeds = self.datum_feeds();
            let mut shown = None;
            loop {
                let selector = DatumSelector {
                    predicate: predicate.clone(),
                    datums: datums.clone(),
                };
                let mut board = self
                    .lease_board(self.generation(), &feeds, capability, selector)
                    .await?;
                loop {
                    // The feed answers now and then with nothing new, which is not worth reading
                    // every theme again.
                    let versions: BTreeMap<RowKey, DatumVersion> = board
                        .rows()
                        .map(|(key, row)| (key.clone(), row.version.clone()))
                        .collect();
                    if board.coverage() == Coverage::Replayed && shown.as_ref() != Some(&versions) {
                        show(
                            self.read_shelf(drawer, writable, capability, &board)
                                .await?,
                        );
                        shown = Some(versions);
                    }
                    match board.follow().await {
                        Ok(()) => {}
                        Err(BrowseError::Reset) => break,
                        Err(error) => return Err(error),
                    }
                }
            }
        };
        let Err::<std::convert::Infallible, _>(error) = follow.await;
        error
    }

    /// Reads the selected keys at their indexed heads. Several themes in one document at the same
    /// heads need one read of it, not one each.
    async fn read_shelf(
        &self,
        drawer: &DrawerRef,
        writable: bool,
        capability: CapId,
        board: &BoardRows,
    ) -> Result<Shelf, BrowseError> {
        let mut groups = BTreeMap::new();
        for ((doc, key), row) in board.rows() {
            groups
                .entry((doc, &row.doc_heads))
                .or_insert_with(BTreeSet::new)
                .insert(key.clone());
        }
        let mut reads = futures::stream::iter(groups)
            .map(|((doc, heads), keys)| async move {
                let read = self
                    .operator()
                    .call(ReadDatums {
                        capability,
                        doc_id: doc.clone(),
                        at: At::Heads(heads.clone()),
                        datums: Some(keys),
                        optimistic: false,
                    })
                    .await
                    .map_err(docs)?;
                Ok::<_, BrowseError>((doc, read.datums))
            })
            .buffered(8);
        let mut shelf = Shelf::default();
        while let Some((doc, datums)) = reads.try_next().await? {
            for (key, datum) in datums {
                match accepted(datum) {
                    Ok((theme, version)) => shelf.themes.push(StoredTheme {
                        drawer: drawer.clone(),
                        doc: doc.clone(),
                        key,
                        version,
                        writable,
                        theme,
                    }),
                    Err(_) => shelf.unreadable += 1,
                }
            }
        }
        Ok(shelf)
    }
}
