use std::collections::BTreeSet;
use std::future::Future;

use daytxt_views::location::Location;
use serde_json::json;
use tokio::sync::watch;

use super::Shelf;
use super::Shelves;
use crate::browser::BrowseError;
use crate::browser::tests::Rig;
use crate::browser::tests::note;
use crate::browser::tests::note_key;

/// Runs `test` beside a follower of the themes, giving it what the follower last showed.
async fn following<F: Future<Output = ()>>(
    rig: &Rig,
    test: impl FnOnce(watch::Receiver<Shelves>) -> F,
) {
    let session = rig.session();
    let (shown, shelves) = watch::channel(Shelves::new());
    tokio::select! {
        error = session.follow_themes(|read| { shown.send_replace(read); }) => {
            panic!("the drawers stopped being followed: {error}")
        }
        () = test(shelves) => {}
    }
}

fn titles(shelf: &Shelf) -> BTreeSet<&str> {
    shelf
        .themes
        .iter()
        .map(|t| t.theme.title.as_str())
        .collect()
}

#[tokio::test]
async fn saving_over_a_theme_keeps_what_this_build_does_not_know_and_never_overwrites_a_newer_one()
{
    let rig = Rig::boot().await;
    let session = rig.session();
    let drawer = session.create_drawer().await.unwrap();
    let founded = session
        .put_theme(&drawer, "Ink".into(), ":host { color: black }".into())
        .await
        .unwrap();
    assert!(founded.writable);
    // The address names the theme and the drawer it is read through, and no version of it.
    let Location::Datum(address) = Location::from_fragment(&founded.address()).unwrap() else {
        panic!("a stored theme has a datum address")
    };
    assert_eq!(address.through.unwrap().drawer_ref(), drawer);
    assert!(address.subject.location().reference().heads().is_empty());

    let mut newer = serde_json::to_value(&founded.theme).unwrap();
    newer["future"] = json!({ "kept": true });
    rig.write(&drawer, &founded.doc, [(founded.key.clone(), newer)], [])
        .await;
    assert_eq!(
        session
            .save_theme(&founded, "Mine".into(), String::new())
            .await
            .unwrap_err(),
        BrowseError::Conflict
    );
    let now = session
        .theme(&drawer, &founded.doc, &founded.key)
        .await
        .unwrap();
    assert_eq!(now.theme.title, "Ink");
    let saved = session
        .save_theme(&now, "Mine".into(), String::new())
        .await
        .unwrap();
    assert_eq!(
        (saved.theme.title.as_str(), saved.theme.css.as_str()),
        ("Mine", "")
    );
    assert_eq!(saved.theme.extra["future"], json!({ "kept": true }));
    // The save answered with the version the next one is checked against.
    session
        .save_theme(&saved, "Mine again".into(), String::new())
        .await
        .unwrap();
    rig.stop().await;
}

#[tokio::test]
async fn the_library_follows_the_themes_of_every_drawer_and_counts_those_it_cannot_read() {
    let rig = Rig::boot().await;
    let session = rig.session();
    let first = session.create_drawer().await.unwrap();
    let second = session.create_drawer().await.unwrap();
    session
        .put_theme(&first, "Ink".into(), String::new())
        .await
        .unwrap();
    following(&rig, |mut shelves| {
        let (session, rig, first, second) = (&session, &rig, &first, &second);
        async move {
            let shelf = |shelves: &Shelves, id| match shelves.get(id) {
                Some(Ok(shelf)) => shelf.clone(),
                Some(Err(error)) => panic!("a readable drawer failed: {error}"),
                None => Shelf::default(),
            };
            shelves
                .wait_for(|now| titles(&shelf(now, &first.drawer)) == ["Ink"].into())
                .await
                .unwrap();
            // A theme saved while the library is open appears in it, from another drawer too.
            let snow = session
                .put_theme(second, "Snow".into(), String::new())
                .await
                .unwrap();
            shelves
                .wait_for(|now| titles(&shelf(now, &second.drawer)) == ["Snow"].into())
                .await
                .unwrap();
            let tomorrow = json!({
                "$type": "org.example.daytxt.theme", "version": 2, "title": "Later", "css": ""
            });
            rig.write(
                second,
                &snow.doc,
                [
                    (note_key("main"), note("not a theme")),
                    ("org.example.daytxt.theme/second".parse().unwrap(), tomorrow),
                ],
                [],
            )
            .await;
            let now = shelves
                .wait_for(|now| shelf(now, &second.drawer).unreadable == 1)
                .await
                .unwrap();
            assert_eq!(titles(&shelf(&now, &second.drawer)), ["Snow"].into());
            assert_eq!(titles(&shelf(&now, &first.drawer)), ["Ink"].into());
        }
    })
    .await;
    rig.stop().await;
}

#[tokio::test]
async fn a_theme_of_a_drawer_the_reader_left_is_refused_and_never_shown_from_before() {
    let rig = Rig::boot().await;
    let session = rig.session();
    let drawer = session.create_drawer().await.unwrap();
    let ink = session
        .put_theme(&drawer, "Ink".into(), String::new())
        .await
        .unwrap();
    rig.wire.fault(|faults| faults.lapse_drawers = true);
    let session = rig.session();
    assert_eq!(
        session
            .theme(&drawer, &ink.doc, &ink.key)
            .await
            .unwrap_err(),
        BrowseError::Lapsed
    );
    assert_eq!(
        session
            .put_theme(&drawer, "Denied".into(), String::new())
            .await
            .unwrap_err(),
        BrowseError::Lapsed
    );
    rig.stop().await;
}
