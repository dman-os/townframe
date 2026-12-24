use super::ProfileRef;
use crate::browser::BrowseError;
use crate::browser::tests::Rig;
use big_cabinet_core::DatumKey;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::drawer::node::DrawerRef;
use daytxt_views::location::Location;
use daytxt_views::navigation::Arrangement;
use daytxt_views::navigation::ArrangementError;
use serde_json::json;

const TOOL: &str = "#/tool/org.example.dayframe.themelab.editor.v1";

#[tokio::test]
async fn a_fresh_session_can_edit_two_occurrences_without_the_provider() {
    let rig = Rig::boot().await;
    let session = rig.session();
    let drawer = session.create_drawer().await.unwrap();
    let mut initial = Arrangement::new("work".into());
    let tool = Location::from_fragment(TOOL).unwrap();
    let a = initial.pin("first".into(), tool.clone()).unwrap();
    let command = CommandId::try_from("create-profile".to_owned()).unwrap();
    let created = session
        .create_profile(&drawer, &command, &initial)
        .await
        .unwrap();
    let replay = session
        .create_profile(&drawer, &command, &initial)
        .await
        .unwrap();
    assert_eq!(replay, created);
    let selected = ProfileRef {
        drawer,
        document: created.doc_id,
    };
    let other = rig.session();
    let mut stale = session.read_profile(&selected).await.unwrap();
    stale.rename(&a, "unsaved".into()).unwrap();
    let mut current = other.read_profile(&selected).await.unwrap();
    assert_eq!(
        other.save_profile(&current).await.unwrap_err(),
        BrowseError::UnchangedProfile
    );
    let b = current.pin("second".into(), tool).unwrap();
    assert_ne!(a, b);
    current.move_to(&b, 0).unwrap();
    let saved = other.save_profile(&current).await.unwrap();
    assert_eq!(saved.doc_id, selected.document);
    assert_ne!(saved.heads, created.heads);
    // The earlier writer edits only a, which the new pin didn't change. A per-key
    // check instead of a whole-document check would incorrectly accept this.
    assert_eq!(
        session.save_profile(&stale).await.unwrap_err(),
        BrowseError::Conflict
    );
    assert_eq!(stale.entries().next().unwrap().1.label, "unsaved");
    let mut reopened = session.read_profile(&selected).await.unwrap();
    assert_eq!(
        reopened
            .entries()
            .map(|(key, entry)| (key, entry.label.as_str()))
            .collect::<Vec<_>>(),
        [(&b, "second"), (&a, "first")]
    );
    assert!(
        reopened
            .entries()
            .all(|(_, entry)| entry.location.fragment().unwrap() == TOOL)
    );
    reopened.rename(&b, "theme lab".into()).unwrap();
    reopened.unpin(&a).unwrap();
    session.save_profile(&reopened).await.unwrap();
    let restored = rig.session().read_profile(&selected).await.unwrap();
    assert_eq!(
        restored
            .entries()
            .map(|(key, entry)| (key, entry.label.as_str()))
            .collect::<Vec<_>>(),
        [(&b, "theme lab")]
    );
    let doc = session
        .document(&selected.drawer, &selected.document, None, At::Current)
        .await
        .unwrap();
    assert!(!doc.datums.contains_key(&a));
    rig.stop().await;
}

#[tokio::test]
async fn selection_checks_both_drawer_ids_and_rechecks_access_before_saving() {
    let rig = Rig::boot().await;
    let session = rig.session();
    let drawer = session.create_drawer().await.unwrap();
    let elsewhere = session.create_drawer().await.unwrap();
    let mismatched = DrawerRef {
        drawer: drawer.drawer,
        descriptor: elsewhere.descriptor.clone(),
    };
    let initial = Arrangement::new("work".into());
    let command = CommandId::try_from("profile".to_owned()).unwrap();
    assert_eq!(
        session
            .create_profile(&mismatched, &command, &initial)
            .await
            .unwrap_err(),
        BrowseError::UnknownDrawer
    );
    let receipt = session
        .create_profile(&drawer, &command, &initial)
        .await
        .unwrap();
    let selected = ProfileRef {
        drawer,
        document: receipt.doc_id,
    };
    for (drawer, error) in [
        (mismatched, BrowseError::UnknownDrawer),
        (elsewhere, BrowseError::Denied),
    ] {
        let wrong = ProfileRef {
            drawer,
            document: selected.document.clone(),
        };
        assert_eq!(session.read_profile(&wrong).await.unwrap_err(), error);
    }
    let mut draft = session.read_profile(&selected).await.unwrap();
    draft
        .pin("theme".into(), Location::from_fragment(TOOL).unwrap())
        .unwrap();
    rig.wire.fault(|faults| faults.lapse_drawers = true);
    assert_eq!(
        session.save_profile(&draft).await.unwrap_err(),
        BrowseError::Lapsed
    );
    assert_eq!(
        session.read_profile(&selected).await.unwrap_err(),
        BrowseError::Lapsed
    );
    rig.wire.fault(|faults| {
        faults.lapse_drawers = false;
        faults.forget_handles_of = Some("writeDatums");
    });
    assert_eq!(
        session.save_profile(&draft).await.unwrap_err(),
        BrowseError::Denied
    );
    assert_eq!(
        session
            .read_profile(&selected)
            .await
            .unwrap()
            .entries()
            .len(),
        0
    );
    rig.stop().await;
}

#[tokio::test]
async fn dangling_links_are_not_an_empty_or_replacement_profile() {
    let rig = Rig::boot().await;
    let session = rig.session();
    let drawer = session.create_drawer().await.unwrap();
    let document = rig.put(&drawer, None).await;
    let mut records = Arrangement::new("work".into()).datums();
    let nav: DatumKey = "org.example.daytxt.navigation/main".parse().unwrap();
    records.get_mut(&nav).unwrap()["entries"] =
        json!([{"ref":"dtxt:datum:self/org.example.daytxt.entry/missing"}]);
    rig.write(&drawer, &document, records, []).await;
    let start = rig.wire.read().methods.len();
    let error = session
        .read_profile(&ProfileRef { drawer, document })
        .await
        .unwrap_err();
    assert_eq!(
        error,
        BrowseError::InvalidProfile(ArrangementError::Missing(
            "org.example.daytxt.entry/missing".parse().unwrap()
        ))
    );
    let calls = &rig.wire.read().methods[start..];
    assert_eq!(
        calls
            .iter()
            .filter(|method| method.ends_with("readDatums"))
            .count(),
        1
    );
    assert!(
        !calls
            .iter()
            .any(|method| method.ends_with("createDoc") || method.ends_with("writeDatums"))
    );
    rig.stop().await;
}
