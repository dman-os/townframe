use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use big_cabinet_core::doc::DrawerReach;
use big_cabinet_core::drawer::DrawerAccess;

use super::*;

struct BoundedAccess {
    drawers: BTreeMap<DocId, DrawerAccess>,
    expected_steward: bool,
    documents: BTreeSet<DocId>,
    result: BTreeMap<DocId, DrawerAccess>,
    calls: AtomicUsize,
}

impl DocAccess for BoundedAccess {
    fn prove<'a>(
        &'a self,
        _context: &'a RequestContext,
        _holder: Holder,
        _scope: &'a DocScope,
    ) -> AccessFuture<'a, Vec<CapId>> {
        panic!("resource filtering must not prove identity grants")
    }

    fn check<'a>(
        &'a self,
        _context: &'a RequestContext,
        _holder: Holder,
        _request: AccessRequest<'a>,
    ) -> AccessFuture<'a, bool> {
        panic!("resource filtering must not check identity grants")
    }

    fn creation<'a>(
        &'a self,
        _context: &'a RequestContext,
        _actor: Option<Uuid7>,
        _drawer: DrawerId,
        _document: &'a DocId,
    ) -> AccessFuture<'a, Option<Creation>> {
        panic!("resource filtering must not create documents")
    }

    fn scoped_docs<'a>(
        &'a self,
        _context: &'a RequestContext,
        drawers: &'a BTreeMap<DocId, DrawerAccess>,
        drawer_steward: bool,
        documents: Option<&'a BTreeSet<DocId>>,
        needed: DrawerAccess,
    ) -> AccessFuture<'a, BTreeMap<DocId, DrawerAccess>> {
        Box::pin(async move {
            assert_eq!(drawers, &self.drawers);
            assert_eq!(drawer_steward, self.expected_steward);
            assert_eq!(documents, Some(&self.documents));
            assert!([DrawerAccess::Read, DrawerAccess::Write].contains(&needed));
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(self.result.clone())
        })
    }
}

/// The documents `reach` admits, without the kinds.
async fn allowed_docs(
    policy: &dyn DocAccess,
    context: &RequestContext,
    authority: &DomainAuthority<DocScope>,
    documents: &BTreeSet<DocId>,
    needed: DrawerAccess,
) -> Result<BTreeSet<DocId>, DocsError> {
    Ok(
        DocsService::reach(policy, context, authority, documents, needed)
            .await?
            .into_keys()
            .collect(),
    )
}

#[tokio::test]
async fn drawer_steward_reaches_documents_in_every_drawer_at_every_kind() {
    let [member, other] = [31_u8, 32].map(|value| DocId::new([value; 32]));
    let documents = BTreeSet::from([member.clone(), other.clone()]);
    let policy = BoundedAccess {
        drawers: BTreeMap::new(),
        expected_steward: true,
        documents: documents.clone(),
        result: BTreeMap::from([
            (member.clone(), DrawerAccess::Write),
            (other.clone(), DrawerAccess::Read),
        ]),
        calls: AtomicUsize::new(0),
    };
    let authority = DomainAuthority::Scoped(DocScope {
        read: BTreeMap::from([(
            other.clone(),
            big_cabinet_core::doc::DatumKinds::Only(BTreeSet::new()),
        )]),
        drawer_steward: true,
        ..Default::default()
    });
    let context = RequestContext::root();
    for needed in [DrawerAccess::Read, DrawerAccess::Write] {
        let expected = if needed == DrawerAccess::Read {
            BTreeMap::from([
                (member.clone(), big_cabinet_core::doc::DatumKinds::All),
                (other.clone(), big_cabinet_core::doc::DatumKinds::All),
            ])
        } else {
            BTreeMap::from([(member.clone(), big_cabinet_core::doc::DatumKinds::All)])
        };
        assert_eq!(
            DocsService::reach(&policy, &context, &authority, &documents, needed)
                .await
                .unwrap(),
            expected
        );
    }
    assert_eq!(policy.calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn scoped_document_filter_batches_only_unresolved_candidates() {
    let [
        read,
        write,
        member,
        relay,
        denied,
        first,
        second,
        relay_root,
    ] = [1_u8, 2, 3, 4, 5, 6, 7, 8].map(|value| DocId::new([value; 32]));
    let drawers = BTreeMap::from([
        (first.clone(), DrawerAccess::Read),
        (second.clone(), DrawerAccess::Write),
    ]);
    let reaches: BTreeMap<_, _> = drawers
        .iter()
        .map(|(drawer, access)| (drawer.clone(), DrawerReach::all_kinds(*access)))
        .collect();
    let mut policy = BoundedAccess {
        drawers: drawers.clone(),
        expected_steward: false,
        documents: BTreeSet::from([member.clone(), relay.clone(), denied.clone()]),
        result: BTreeMap::from([
            (member.clone(), DrawerAccess::Write),
            (relay.clone(), DrawerAccess::Relay),
        ]),
        calls: AtomicUsize::new(0),
    };
    let mut scope = DocScope {
        read: DocScope::read_all([read.clone()]),
        write: std::collections::BTreeMap::from([(
            write.clone(),
            big_cabinet_core::doc::DatumKinds::All,
        )]),
        drawers: reaches,
        ..Default::default()
    };
    scope
        .drawers
        .insert(relay_root, DrawerReach::all_kinds(DrawerAccess::Relay));
    let authority = DomainAuthority::Scoped(scope);
    let context = RequestContext::root();
    let direct = BTreeSet::from([read.clone(), write.clone()]);
    assert_eq!(
        allowed_docs(&policy, &context, &authority, &direct, DrawerAccess::Read)
            .await
            .unwrap(),
        direct,
    );
    let writable = BTreeSet::from([write.clone()]);
    assert_eq!(
        allowed_docs(
            &policy,
            &context,
            &authority,
            &writable,
            DrawerAccess::Write
        )
        .await
        .unwrap(),
        writable,
    );
    assert_eq!(policy.calls.load(Ordering::SeqCst), 0);
    let candidates = BTreeSet::from([read.clone(), write.clone(), member.clone(), relay, denied]);
    assert_eq!(
        allowed_docs(
            &policy,
            &context,
            &authority,
            &candidates,
            DrawerAccess::Read
        )
        .await
        .unwrap(),
        BTreeSet::from([read.clone(), write.clone(), member.clone()]),
    );
    assert_eq!(policy.calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        allowed_docs(
            &policy,
            &context,
            &DomainAuthority::Identity(Uuid7::new()),
            &candidates,
            DrawerAccess::Read,
        )
        .await,
        Err(DocsError::Denied),
    ));
    assert_eq!(policy.calls.load(Ordering::SeqCst), 1);
    policy.drawers = BTreeMap::from([(second, DrawerAccess::Write)]);
    policy.documents = candidates.difference(&writable).cloned().collect();
    assert!(
        policy
            .result
            .insert(read.clone(), DrawerAccess::Read)
            .is_none()
    );
    assert_eq!(
        allowed_docs(
            &policy,
            &context,
            &authority,
            &candidates,
            DrawerAccess::Write,
        )
        .await
        .unwrap(),
        BTreeSet::from([write, member]),
    );
    assert_eq!(policy.calls.load(Ordering::SeqCst), 2);
    let read_only = DomainAuthority::Scoped(DocScope {
        read: DocScope::read_all([read]),
        write: writable
            .clone()
            .into_iter()
            .map(|doc| (doc, big_cabinet_core::doc::DatumKinds::All))
            .collect(),
        drawers: BTreeMap::from([(first, DrawerReach::all_kinds(DrawerAccess::Read))]),
        ..Default::default()
    });
    assert_eq!(
        allowed_docs(
            &policy,
            &context,
            &read_only,
            &candidates,
            DrawerAccess::Write,
        )
        .await
        .unwrap(),
        writable,
    );
    let empty_candidates = BTreeSet::new();
    assert!(
        allowed_docs(
            &policy,
            &context,
            &authority,
            &empty_candidates,
            DrawerAccess::Read,
        )
        .await
        .unwrap()
        .is_empty()
    );
    assert_eq!(policy.calls.load(Ordering::SeqCst), 2);
}
