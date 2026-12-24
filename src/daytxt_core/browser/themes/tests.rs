use crate::browser::BrowseError;
use crate::browser::tests::Rig;
use crate::browser::tests::note;
use crate::browser::tests::note_key;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumPin;
use big_cabinet_core::DocId;
use big_cabinet_core::Location as CabinetLocation;
use big_cabinet_core::ReferenceDocId;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::doc::DatumRead;
use daytxt_views::Query;
use daytxt_views::location::Location;
use daytxt_views::query::QueryError;
use serde_json::json;

fn command(name: &str) -> CommandId {
    name.to_owned().try_into().unwrap()
}

fn document(location: &Location) -> &DocId {
    let Location::View(view) = location else {
        panic!()
    };
    let ReferenceDocId::Concrete(id) = view.definition.location().reference().document() else {
        panic!()
    };
    id
}

#[tokio::test]
async fn a_saved_list_selects_only_themes_in_the_confirmed_drawer() {
    let rig = Rig::boot().await;
    let session = rig.session();
    let drawer = session.create_drawer().await.unwrap();
    let other = session.create_drawer().await.unwrap();
    let location = session
        .create_themes_view(&drawer, &command("view"))
        .await
        .unwrap();
    assert_eq!(
        location,
        session
            .create_themes_view(&drawer, &command("view"))
            .await
            .unwrap()
    );
    let reopened = Location::from_fragment(&location.fragment().unwrap()).unwrap();
    assert!(session.themes(&drawer, &reopened).await.unwrap().is_empty());
    let ink = session
        .save_theme(
            &drawer,
            "Ink".into(),
            "body { color: black }".into(),
            &command("ink"),
        )
        .await
        .unwrap();
    assert_eq!(
        ink,
        session
            .save_theme(
                &drawer,
                "Ink".into(),
                "body { color: black }".into(),
                &command("ink")
            )
            .await
            .unwrap()
    );
    session
        .save_theme(&other, "Private".into(), "red".into(), &command("private"))
        .await
        .unwrap();
    let mixed = rig.put(&drawer, None).await;
    let snow = json!({
        "$type": "org.example.daytxt.theme", "version": 1,
        "title": "Snow", "css": "unvalidated data", "future": true
    });
    rig.write(
        &drawer,
        &mixed,
        [
            (note_key("main"), note("not a theme")),
            ("org.example.daytxt.theme/second".parse().unwrap(), snow),
        ],
        [],
    )
    .await;
    rig.write(&drawer, &ink, [(note_key("main"), note("ink"))], [])
        .await;
    let notes_only = rig.put(&drawer, None).await;
    rig.write(
        &drawer,
        &notes_only,
        [(note_key("main"), note("paper"))],
        [],
    )
    .await;
    // Write receipts precede indexing. Wait for the co-located notes on the live board.
    let visit = session.visit(&drawer).await.unwrap();
    let mut notes = visit.notes(&Query::notes()).await.unwrap();
    while notes.rows().count() < 3 {
        notes.follow().await.unwrap();
    }
    assert!(matches!(
        visit.notes(&Query::themes()).await,
        Err(BrowseError::Unsupported(QueryError::Kind(_)))
    ));
    drop(notes);
    let start = rig.wire.read().methods.len();
    let mut themes = rig.session().themes(&drawer, &reopened).await.unwrap();
    themes.sort_by(|a, b| a.title.cmp(&b.title));
    assert_eq!(themes.len(), 2);
    assert_eq!(themes[0].title, "Ink");
    assert_eq!(themes[0].css, "body { color: black }");
    assert_eq!(themes[1].title, "Snow");
    assert_eq!(themes[1].css, "unvalidated data");
    assert_eq!(themes[1].extra["future"], true);
    let calls = &rig.wire.read().methods[start..];
    assert!(calls.iter().any(|m| m.ends_with("pollDatums")));
    assert_eq!(
        calls.iter().filter(|m| m.ends_with("readDatums")).count(),
        3
    );
    assert!(!calls.iter().any(|m| m.ends_with("listDatums")));
    // A changed selection, not the title or a built-in selector, determines the next replay.
    let key: DatumKey = "org.example.daytxt.query/themes".parse().unwrap();
    let doc = document(&reopened);
    let read = session
        .document(&drawer, doc, Some(&key), At::Current)
        .await
        .unwrap();
    let Some(DatumRead::Accepted { mut value, .. }) = read.value else {
        panic!()
    };
    assert_eq!(
        value["from"]["refs"][0]["descriptor"],
        json!(drawer.descriptor)
    );
    value["steps"][2]["tags"] = json!([]);
    value["steps"][2]["keys"] = json!(["org.example.daytxt.theme/second"]);
    rig.write(&drawer, doc, [(key, value)], []).await;
    assert_eq!(
        session.themes(&drawer, &reopened).await.unwrap(),
        [themes.remove(1)]
    );
    assert!(visit.is_current());
    drop(visit);
    rig.stop().await;
}

#[tokio::test]
async fn mismatched_context_foreign_query_and_missing_definition_never_poll() {
    let rig = Rig::boot().await;
    let session = rig.session();
    let drawer = session.create_drawer().await.unwrap();
    let other = session.create_drawer().await.unwrap();
    let location = session
        .create_themes_view(&drawer, &command("view"))
        .await
        .unwrap();
    let doc = document(&location);
    let view: DatumKey = "org.example.daytxt.view/main".parse().unwrap();
    let query: DatumKey = "org.example.daytxt.query/themes".parse().unwrap();
    let read = session
        .document(&drawer, doc, Some(&view), At::Current)
        .await
        .unwrap();
    let Some(DatumRead::Accepted { value, .. }) = read.value else {
        panic!()
    };
    assert_eq!(value["context"]["descriptor"], json!(drawer.descriptor));
    let mut foreign = value.clone();
    foreign["context"]["descriptor"] = json!(other.descriptor);
    let start = rig.wire.read().methods.len();
    let mut wrong = location.clone();
    let Location::View(target) = &mut wrong else {
        panic!()
    };
    target.through.as_mut().unwrap().descriptor = other.descriptor.clone();
    assert_eq!(
        session.themes(&drawer, &wrong).await.unwrap_err(),
        BrowseError::Denied
    );
    let Location::View(target) = &mut wrong else {
        panic!()
    };
    target.through = None;
    assert_eq!(
        session.themes(&drawer, &wrong).await.unwrap_err(),
        BrowseError::Denied
    );
    assert_eq!(rig.wire.read().methods.len(), start);
    rig.write(&drawer, doc, [], [view.clone()]).await;
    assert!(matches!(
        session.themes(&drawer, &location).await,
        Err(BrowseError::InvalidThemes(_))
    ));
    rig.write(&drawer, doc, [(view.clone(), foreign)], []).await;
    assert_eq!(
        session.themes(&drawer, &location).await.unwrap_err(),
        BrowseError::Denied
    );
    let mut q = serde_json::to_value(Query::themes()).unwrap();
    q["from"] = json!({"$type":"org.example.daytxt.drawers", "refs":[{"drawer":other.drawer, "descriptor":other.descriptor}]});
    rig.write(
        &drawer,
        doc,
        [(view.clone(), value), (query.clone(), q)],
        [],
    )
    .await;
    assert_eq!(
        session.themes(&drawer, &location).await.unwrap_err(),
        BrowseError::Unsupported(QueryError::OtherDrawer)
    );
    rig.write(&drawer, doc, [(query, json!(Query::notes()))], [])
        .await;
    assert!(matches!(
        session.themes(&drawer, &location).await,
        Err(BrowseError::Unsupported(QueryError::Kind(_)))
    ));
    assert!(
        !rig.wire.read().methods[start..]
            .iter()
            .any(|m| m.ends_with("pollDatums"))
    );
    rig.stop().await;
}

#[tokio::test]
async fn unavailable_pins_and_revoked_access_never_become_a_current_list() {
    let rig = Rig::boot().await;
    let session = rig.session();
    let drawer = session.create_drawer().await.unwrap();
    let location = session
        .create_themes_view(&drawer, &command("list"))
        .await
        .unwrap();
    let other = rig.put(&drawer, None).await;
    let heads = session
        .document(&drawer, &other, None, At::Current)
        .await
        .unwrap()
        .heads;
    assert!(!heads.is_empty());
    let mut pinned = location.clone();
    let Location::View(target) = &mut pinned else {
        panic!()
    };
    let reference = target
        .definition
        .location()
        .reference()
        .clone()
        .pinned(heads);
    target.definition = DatumPin::new(CabinetLocation::new(reference, None).unwrap());
    let unavailable = json!(target.definition)["heads"].clone();
    let start = rig.wire.read().methods.len();
    assert!(session.themes(&drawer, &pinned).await.is_err());
    let doc = document(&location);
    for (key, link) in [
        ("org.example.daytxt.view/main", "presentation"),
        ("org.example.daytxt.presentation/list", "source"),
    ] {
        let key: DatumKey = key.parse().unwrap();
        let read = session
            .document(&drawer, doc, Some(&key), At::Current)
            .await
            .unwrap();
        let Some(DatumRead::Accepted { value, .. }) = read.value else {
            panic!()
        };
        let mut frozen = value.clone();
        frozen[link]["heads"] = unavailable.clone();
        rig.write(&drawer, doc, [(key.clone(), frozen)], []).await;
        assert!(session.themes(&drawer, &location).await.is_err());
        rig.write(&drawer, doc, [(key, value)], []).await;
    }
    assert!(
        !rig.wire.read().methods[start..]
            .iter()
            .any(|m| m.ends_with("pollDatums"))
    );
    rig.wire.fault(|f| f.forget_handles_of = Some("pollDatums"));
    assert_eq!(
        session.themes(&drawer, &location).await.unwrap_err(),
        BrowseError::Denied
    );
    rig.wire.fault(|f| f.lapse_drawers = true);
    assert_eq!(
        session.themes(&drawer, &location).await.unwrap_err(),
        BrowseError::Lapsed
    );
    assert_eq!(
        session
            .save_theme(&drawer, "Denied".into(), String::new(), &command("no"))
            .await
            .unwrap_err(),
        BrowseError::Lapsed
    );
    rig.stop().await;
}
