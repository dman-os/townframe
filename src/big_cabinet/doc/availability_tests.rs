use big_cabinet_core::authority::RetractCapability;
use big_hive::NewDoc;
use big_hive::Subject;
use secret_utils_rs::SecretStore;

use super::*;
use crate::authority::Authority;
use crate::authority::Holder;
use crate::doc::access::Creation;
use crate::hive::test_support::TestHive;

struct ScopeAccess {
    changes: tokio::sync::watch::Sender<u64>,
    drawers: std::sync::Mutex<BTreeMap<DocId, BTreeSet<DocId>>>,
}

impl ScopeAccess {
    fn set_drawer(&self, drawer: DocId, documents: BTreeSet<DocId>) {
        self.drawers.lock().unwrap().insert(drawer, documents);
        self.changes.send_modify(|revision| *revision += 1);
    }
}

impl DocAccess for ScopeAccess {
    fn prove<'a>(
        &'a self,
        context: &'a RequestContext,
        _holder: Holder,
        _scope: &'a DocScope,
    ) -> AccessFuture<'a, Vec<CapId>> {
        Box::pin(async move {
            context.validate().unwrap();
            Ok(Vec::new())
        })
    }

    fn check<'a>(
        &'a self,
        _context: &'a RequestContext,
        _holder: Holder,
        _request: AccessRequest<'a>,
    ) -> AccessFuture<'a, bool> {
        panic!("availability must not fall back to identity authorization")
    }

    fn creation<'a>(
        &'a self,
        _context: &'a RequestContext,
        _actor: Option<Uuid7>,
        _drawer: DrawerId,
        _document: &'a DocId,
    ) -> AccessFuture<'a, Option<Creation>> {
        panic!("availability must not create documents")
    }

    fn scoped_docs<'a>(
        &'a self,
        context: &'a RequestContext,
        drawers: &'a BTreeMap<DocId, big_cabinet_core::drawer::DrawerAccess>,
        _drawer_steward: bool,
        documents: Option<&'a BTreeSet<DocId>>,
        _needed: big_cabinet_core::drawer::DrawerAccess,
    ) -> AccessFuture<'a, BTreeMap<DocId, big_cabinet_core::drawer::DrawerAccess>> {
        Box::pin(async move {
            context.validate().unwrap();
            let membership = self.drawers.lock().unwrap();
            let mut allowed = BTreeMap::new();
            for (drawer, held) in drawers {
                if let Some(members) = membership.get(drawer) {
                    for doc in members {
                        if documents.is_none_or(|documents| documents.contains(doc)) {
                            allowed.insert(doc.clone(), *held);
                        }
                    }
                }
            }
            Ok(allowed)
        })
    }

    fn subscribe_changes(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        Some(self.changes.subscribe())
    }
}

struct Node {
    authority: Authority,
    authority_stop: StopToken,
    docs: DocsRepo,
    access: Arc<ScopeAccess>,
    docs_stop: StopToken,
    hive: TestHive,
}

impl Node {
    async fn boot() -> Self {
        let keyring =
            keyring_core::mock::Store::new().unwrap() as Arc<keyring_core::CredentialStore>;
        let secrets = SecretStore::boot_with_store(keyring).await.unwrap();
        let (authority, authority_stop) = crate::authority::boot(
            &secrets,
            "test-node",
            [7; 32],
            sqlite_rs::test_support::db(&[]).unwrap().clone(),
        )
        .await
        .unwrap();
        let namespace = authority
            .service
            .open_namespace(Uuid7::new())
            .await
            .unwrap();
        let hive = TestHive::open(73).await;
        let access = Arc::new(ScopeAccess {
            changes: tokio::sync::watch::channel(0).0,
            drawers: Default::default(),
        });
        let (docs, docs_stop) = crate::doc::boot(DocsConfig {
            hive: Arc::clone(&hive.hive),
            acting: hive.acting.clone(),
            schema_repo: Arc::new(SchemaRepo::open([]).unwrap()),
            authority: authority.client.clone(),
            issuer: authority.root,
            namespace,
            access: Arc::<ScopeAccess>::clone(&access),
            sql: hive.db.clone(),
            datum_set: None,
            datum_ref: None,
        })
        .await
        .unwrap();
        Self {
            authority,
            authority_stop,
            docs,
            access,
            docs_stop,
            hive,
        }
    }

    async fn capability(&self, scope: DocScope) -> CapId {
        self.docs
            .client
            .call_with(
                RequestContext::root(),
                Authorization::identity(self.authority.root).metadata(),
                MintDocCapability {
                    capability: None,
                    scope,
                    rights: Rights::USE,
                    subject: None,
                },
            )
            .await
            .unwrap()
            .capability_id
    }

    async fn query(&self, params: GetDocAvailability) -> Result<DocAvailability, DocsError> {
        self.docs
            .client
            .call(RequestContext::root(), params)
            .await
            .map_err(|error| match error {
                ClientError::Method(error) => error,
                error => panic!("availability transport failed: {error:?}"),
            })
    }

    async fn observe(
        &self,
        context: RequestContext,
        params: ObserveDocAvailability,
    ) -> Result<EventStream<DocAvailability, DocsError>, DocsError> {
        Handler::call(self.docs.service.as_ref(), Envelope::new(context, params))
            .await
            .map(|response| response.output)
    }

    async fn retract(&self, capability: CapId) {
        self.authority
            .client
            .call(
                RequestContext::root(),
                RetractCapability {
                    via: self.authority.root,
                    capability,
                },
            )
            .await
            .unwrap();
    }

    fn unvalidated_content() -> Automerge {
        let mut raw = Automerge::new();
        let mut transaction = raw.transaction();
        transaction
            .put(automerge::ROOT, "unvalidated", "no datums or schema")
            .unwrap();
        transaction.commit();
        raw
    }

    /// The cabinet name of the document the hive founds with `content`.
    async fn create(&self, content: Automerge) -> DocId {
        let document = self
            .hive
            .hive
            .create_doc(
                self.hive.who,
                NewDoc {
                    content: Some(content),
                    ..NewDoc::default()
                },
            )
            .await
            .unwrap();
        // a founded document is readable once its first materialization is done
        self.hive
            .hive
            .get_doc(&document, big_hive::OpenOptions::default())
            .await
            .unwrap()
            .ready()
            .await
            .unwrap();
        crate::hive::doc_id(document)
    }

    /// A document id that is a valid key, as the hive names documents, made from `seed`.
    fn valid(seed: u8) -> DocId {
        DocId::new(
            ed25519_dalek::SigningKey::from_bytes(&[seed; 32])
                .verifying_key()
                .to_bytes(),
        )
    }

    /// The subject of a cabinet document id, as the hive names interests.
    fn subject(doc_id: &DocId) -> Subject {
        Subject::Document(crate::hive::document_id(doc_id).unwrap())
    }

    /// Whether the hive holds anything of the document: the old `inspect_doc_head_state`.
    async fn holds(&self, doc_id: &DocId) -> bool {
        self.hive
            .hive
            .doc_head_state(&crate::hive::document_id(doc_id).unwrap())
            .await
            .is_some()
    }

    async fn stop(self) {
        self.docs_stop.stop().await;
        // the hive shuts down only once nothing else holds it, and the service does
        drop(self.docs);
        self.hive.shutdown().await;
        self.authority_stop.stop().await;
    }
}

#[tokio::test]
async fn passive_query_neither_creates_workers_nor_acquires_demand() {
    let node = Node::boot().await;
    let doc_id = Node::valid(1);
    let hive = &node.hive.hive;
    let by = node.hive.who;
    let capability = node
        .capability(DocScope {
            read: DocScope::read_all([doc_id.clone()]),
            ..DocScope::default()
        })
        .await;
    let params = GetDocAvailability {
        capability,
        doc_id: doc_id.clone(),
    };
    for _ in 0..2 {
        assert_eq!(
            node.query(params.clone()).await,
            Ok(DocAvailability {
                doc_id: doc_id.clone(),
                local_usability: LocalDocUsability::NotObserved,
                sync_demand: false,
                stale: false,
                content_source: None,
                last_full_sync_at_ms: None,
            })
        );
        assert!(!node.holds(&doc_id).await);
        assert!(hive.interests(by).borrow().is_empty());
    }
    let interest = hive.interest(by, Node::subject(&doc_id)).await.unwrap();
    assert_eq!(
        node.query(params).await,
        Ok(DocAvailability {
            doc_id,
            local_usability: LocalDocUsability::NoLocalContent,
            sync_demand: true,
            stale: false,
            content_source: None,
            last_full_sync_at_ms: None,
        })
    );
    drop(interest);
    node.stop().await;
}

#[tokio::test]
async fn denied_queries_disclose_neither_known_nor_unknown_documents() {
    let node = Node::boot().await;
    let known = node.create(Node::unvalidated_content()).await;
    // the document is wanted from peers while this holds it, as a repository handle did
    let interest = node
        .hive
        .hive
        .interest(node.hive.who, Node::subject(&known))
        .await
        .unwrap();
    let unknown = Node::valid(2);
    let empty = node.capability(DocScope::default()).await;
    for capability in [empty, node.authority.root, CapId::from_bytes([99; 16])] {
        for doc_id in [&known, &unknown] {
            assert_eq!(
                node.query(GetDocAvailability {
                    capability,
                    doc_id: doc_id.clone()
                })
                .await,
                Err(DocsError::Denied)
            );
        }
    }
    let capability = node
        .capability(DocScope {
            write: std::collections::BTreeMap::from([(
                known.clone(),
                big_cabinet_core::doc::DatumKinds::All,
            )]),
            ..DocScope::default()
        })
        .await;
    assert_eq!(
        node.query(GetDocAvailability {
            capability,
            doc_id: known.clone()
        })
        .await,
        Ok(DocAvailability {
            doc_id: known.clone(),
            local_usability: LocalDocUsability::Usable,
            sync_demand: true,
            stale: false,
            content_source: None,
            last_full_sync_at_ms: None,
        })
    );
    node.retract(capability).await;
    assert_eq!(
        node.query(GetDocAvailability {
            capability,
            doc_id: known.clone()
        })
        .await,
        Err(DocsError::Denied)
    );
    assert!(!node.holds(&unknown).await);
    drop(interest);
    let service = Arc::clone(&node.docs.service);
    node.hive.hive.crash();
    // the aborted tasks are dropped when the runtime next schedules them
    tokio::task::yield_now().await;
    for doc_id in [known, unknown] {
        assert_eq!(
            service
                .availability(
                    &RequestContext::root(),
                    &Default::default(),
                    GetDocAvailability {
                        capability: empty,
                        doc_id
                    }
                )
                .await,
            Err(DocsError::Denied)
        );
    }
    drop(service);
    node.docs_stop.stop().await;
    node.authority_stop.stop().await;
}

#[tokio::test]
async fn scoped_stream_acquires_demand_and_reports_materialization_through_binding() {
    let node = Node::boot().await;
    let reservation = node.hive.hive.reserve_doc();
    let doc_id = crate::hive::doc_id(reservation.id());
    let capability = node
        .capability(DocScope {
            read: DocScope::read_all([doc_id.clone()]),
            ..DocScope::default()
        })
        .await;
    let mut events = node
        .docs
        .client
        .subscribe(
            RequestContext::root(),
            ObserveDocAvailability {
                capability,
                doc_id: doc_id.clone(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        events.next().await.unwrap().unwrap(),
        DocAvailability {
            doc_id: doc_id.clone(),
            local_usability: LocalDocUsability::NoLocalContent,
            sync_demand: true,
            stale: false,
            content_source: None,
            last_full_sync_at_ms: None,
        }
    );
    node.hive
        .hive
        .create_doc(
            node.hive.who,
            NewDoc {
                content: Some(Node::unvalidated_content()),
                reservation: Some(&reservation),
                ..NewDoc::default()
            },
        )
        .await
        .unwrap();
    // the document is materializing for a moment before it is usable
    let mut usable = events.next().await.unwrap().unwrap();
    if usable.local_usability == LocalDocUsability::PendingMaterialization {
        usable = events.next().await.unwrap().unwrap();
    }
    assert_eq!(
        usable,
        DocAvailability {
            doc_id,
            local_usability: LocalDocUsability::Usable,
            sync_demand: true,
            stale: false,
            content_source: None,
            last_full_sync_at_ms: None,
        }
    );
    drop(events);
    node.stop().await;
}

#[tokio::test]
async fn denied_streams_neither_disclose_content_nor_acquire_interest() {
    let node = Node::boot().await;
    let hive = &node.hive.hive;
    let by = node.hive.who;
    let known = node.create(Node::unvalidated_content()).await;
    let unknown = Node::valid(4);
    let capability = node.capability(DocScope::default()).await;
    let retracted = node
        .capability(DocScope {
            read: DocScope::read_all([known.clone(), unknown.clone()]),
            ..DocScope::default()
        })
        .await;
    node.retract(retracted).await;
    let demanded = hive.interests(by).borrow().clone();
    for capability in [
        capability,
        retracted,
        node.authority.root,
        CapId::from_bytes([99; 16]),
    ] {
        for doc_id in [&known, &unknown] {
            assert!(matches!(
                node.observe(
                    RequestContext::root(),
                    ObserveDocAvailability {
                        capability,
                        doc_id: doc_id.clone()
                    },
                )
                .await,
                Err(DocsError::Denied)
            ));
            assert_eq!(*hive.interests(by).borrow(), demanded);
            assert!(!node.holds(&unknown).await);
        }
    }
    node.stop().await;
}

#[tokio::test]
async fn quiet_retraction_closes_even_with_an_unread_initial_snapshot() {
    let node = Node::boot().await;
    let reservation = node.hive.hive.reserve_doc();
    let doc_id = crate::hive::doc_id(reservation.id());
    let capability = node
        .capability(DocScope {
            read: DocScope::read_all([doc_id.clone()]),
            ..DocScope::default()
        })
        .await;
    let mut events = node
        .observe(
            RequestContext::root(),
            ObserveDocAvailability {
                capability,
                doc_id: doc_id.clone(),
            },
        )
        .await
        .unwrap();
    let mut demand = node.hive.hive.interests(node.hive.who);
    let subject = Node::subject(&doc_id);
    demand
        .wait_for(|demanded| demanded.contains(&subject))
        .await
        .unwrap();
    node.hive
        .hive
        .create_doc(
            node.hive.who,
            NewDoc {
                content: Some(Node::unvalidated_content()),
                reservation: Some(&reservation),
                ..NewDoc::default()
            },
        )
        .await
        .unwrap();
    node.retract(capability).await;
    assert_eq!(events.next().await, None);
    node.stop().await;
}

#[tokio::test]
async fn quiet_retraction_ends_a_stream_without_repository_changes() {
    let node = Node::boot().await;
    let doc_id = Node::valid(5);
    let capability = node
        .capability(DocScope {
            write: std::collections::BTreeMap::from([(
                doc_id.clone(),
                big_cabinet_core::doc::DatumKinds::All,
            )]),
            ..DocScope::default()
        })
        .await;
    let mut events = node
        .observe(
            RequestContext::root(),
            ObserveDocAvailability {
                capability,
                doc_id: doc_id.clone(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        events.next().await.unwrap().unwrap(),
        DocAvailability {
            doc_id,
            local_usability: LocalDocUsability::NoLocalContent,
            sync_demand: true,
            stale: false,
            content_source: None,
            last_full_sync_at_ms: None,
        }
    );
    node.retract(capability).await;
    assert_eq!(events.next().await, None);
    node.stop().await;
}

#[tokio::test]
async fn scoped_drawer_membership_loss_ends_availability_quietly() {
    let node = Node::boot().await;
    let drawer_id = DocId::new([6; 32]);
    let doc_id = Node::valid(7);
    node.access
        .set_drawer(drawer_id.clone(), BTreeSet::from([doc_id.clone()]));
    let capability = node
        .capability(DocScope {
            drawers: BTreeMap::from([(
                drawer_id.clone(),
                big_cabinet_core::doc::DrawerReach::all_kinds(
                    big_cabinet_core::drawer::DrawerAccess::Read,
                ),
            )]),
            ..DocScope::default()
        })
        .await;
    let mut events = node
        .observe(
            RequestContext::root(),
            ObserveDocAvailability {
                capability,
                doc_id: doc_id.clone(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        events.next().await.unwrap().unwrap(),
        DocAvailability {
            doc_id,
            local_usability: LocalDocUsability::NoLocalContent,
            sync_demand: true,
            stale: false,
            content_source: None,
            last_full_sync_at_ms: None,
        }
    );
    node.access.set_drawer(drawer_id, BTreeSet::new());
    assert_eq!(events.next().await, None);
    node.stop().await;
}

#[tokio::test]
async fn stream_context_cancellation_and_service_stop_are_quiet() {
    let node = Node::boot().await;
    let doc_id = Node::valid(8);
    let capability = node
        .capability(DocScope {
            read: DocScope::read_all([doc_id.clone()]),
            ..DocScope::default()
        })
        .await;
    let expected = DocAvailability {
        doc_id: doc_id.clone(),
        local_usability: LocalDocUsability::NoLocalContent,
        sync_demand: true,
        stale: false,
        content_source: None,
        last_full_sync_at_ms: None,
    };
    let params = ObserveDocAvailability { capability, doc_id };
    let context = RequestContext::root();
    let mut unread_cancelled = node.observe(context.clone(), params.clone()).await.unwrap();
    let mut cancelled = node.observe(context.clone(), params.clone()).await.unwrap();
    assert_eq!(cancelled.next().await.unwrap().unwrap(), expected);
    context.cancel();
    assert_eq!(cancelled.next().await, None);
    assert_eq!(unread_cancelled.next().await, None);
    let mut unread_stopped = node
        .observe(RequestContext::root(), params.clone())
        .await
        .unwrap();
    let mut stopped = node
        .observe(RequestContext::root(), params.clone())
        .await
        .unwrap();
    assert_eq!(stopped.next().await.unwrap().unwrap(), expected);
    let (release, blocked) = tokio::sync::oneshot::channel();
    let blocker = node
        .docs
        .service
        .tasks
        .spawn(async move { blocked.await.unwrap() })
        .unwrap();
    let mut stopping = Box::pin(node.docs_stop.stop());
    assert!(futures::poll!(&mut stopping).is_pending());
    assert!(node.docs.service.tasks.is_cancelled());
    assert_eq!(futures::poll!(stopped.next()), std::task::Poll::Ready(None));
    assert_eq!(
        futures::poll!(unread_stopped.next()),
        std::task::Poll::Ready(None)
    );
    release.send(()).unwrap();
    stopping.await;
    blocker.await.unwrap();
    assert_eq!(node.docs.service.tasks.live_tasks(), 0);
    assert!(matches!(
        Handler::call(
            node.docs.service.as_ref(),
            Envelope::new(RequestContext::root(), params),
        )
        .await,
        Err(DocsError::Context(ContextError::Cancelled))
    ));
    drop(node.docs);
    node.hive.shutdown().await;
    node.authority_stop.stop().await;
}

#[tokio::test]
async fn dropping_a_consumer_releases_its_observer_task() {
    let node = Node::boot().await;
    let doc_id = Node::valid(9);
    let capability = node
        .capability(DocScope {
            read: DocScope::read_all([doc_id.clone()]),
            ..DocScope::default()
        })
        .await;
    let mut events = node
        .observe(
            RequestContext::root(),
            ObserveDocAvailability { capability, doc_id },
        )
        .await
        .unwrap();
    assert!(events.next().await.unwrap().is_ok());
    assert_eq!(node.docs.service.tasks.live_tasks(), 1);
    drop(events);
    while node.docs.service.tasks.live_tasks() != 0 {
        tokio::task::yield_now().await;
    }
    node.stop().await;
}

#[tokio::test]
async fn expired_contexts_are_rejected_before_repository_observation() {
    let node = Node::boot().await;
    let doc_id = Node::valid(11);
    let capability = node
        .capability(DocScope {
            read: DocScope::read_all([doc_id.clone()]),
            ..DocScope::default()
        })
        .await;
    let context = RequestContext::root().with_time_budget(std::time::Duration::ZERO);
    assert!(matches!(
        Handler::call(
            node.docs.service.as_ref(),
            Envelope::new(
                context.clone(),
                GetDocAvailability {
                    capability,
                    doc_id: doc_id.clone(),
                },
            ),
        )
        .await,
        Err(DocsError::Context(ContextError::DeadlineExceeded))
    ));
    assert!(matches!(
        node.observe(
            context,
            ObserveDocAvailability {
                capability,
                doc_id: doc_id.clone(),
            },
        )
        .await,
        Err(DocsError::Context(ContextError::DeadlineExceeded))
    ));
    assert!(!node.holds(&doc_id).await);
    assert!(node.hive.hive.interests(node.hive.who).borrow().is_empty());
    assert_eq!(node.docs.service.tasks.live_tasks(), 0);
    node.stop().await;
}

#[tokio::test]
async fn handler_honors_context_cancellation_and_service_stop() {
    let node = Node::boot().await;
    let params = GetDocAvailability {
        capability: node.authority.root,
        doc_id: Node::valid(3),
    };
    let context = RequestContext::root();
    context.cancel();
    assert!(matches!(
        Handler::call(
            node.docs.service.as_ref(),
            Envelope::new(context, params.clone())
        )
        .await,
        Err(DocsError::Context(ContextError::Cancelled))
    ));
    node.docs_stop.stop().await;
    assert!(matches!(
        Handler::call(
            node.docs.service.as_ref(),
            Envelope::new(RequestContext::root(), params)
        )
        .await,
        Err(DocsError::Context(ContextError::Cancelled))
    ));
    drop(node.docs);
    node.hive.shutdown().await;
    node.authority_stop.stop().await;
}

#[tokio::test]
async fn freshness_fields_surface_in_get_doc_availability() {
    let node = Node::boot().await;
    let doc_id = node.create(Node::unvalidated_content()).await;
    let document = crate::hive::document_id(&doc_id).unwrap();
    let capability = node
        .capability(DocScope {
            read: DocScope::read_all([doc_id.clone()]),
            ..DocScope::default()
        })
        .await;
    node.hive.hive.mark_doc_stale(&document).await;
    let availability = node
        .query(GetDocAvailability {
            capability,
            doc_id: doc_id.clone(),
        })
        .await
        .unwrap();
    assert_eq!(
        availability,
        DocAvailability {
            doc_id,
            local_usability: LocalDocUsability::Usable,
            sync_demand: false,
            stale: true,
            content_source: None,
            last_full_sync_at_ms: None,
        }
    );
    node.stop().await;
}
