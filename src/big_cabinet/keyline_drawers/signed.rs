//! Drawer-owned core datums use the docs write pipeline, but their actor is the
//! drawer's own device, not an application actor or a node-global identity.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::LazyLock;

use automerge::Automerge;
use automerge::ChangeHash;
use automerge::ReadDoc;
use big_cabinet_core::ActorUrl;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::authority::Actor;
use big_cabinet_core::datum::hydrate_value;
use big_cabinet_core::dmeta::Attribution;
use big_cabinet_core::dmeta::DatumClaim;
use big_cabinet_core::dmeta::MultibaseKey;
use big_cabinet_core::dmeta::SignatureBytes;
use big_cabinet_core::dmeta::SignatureId;
use big_cabinet_core::dmeta::Uuid7;
use big_hive::DocEdit;
use big_hive::OpenOptions;
use keyhive_core::principal::individual::id::IndividualId;
use serde_json::Value;

use crate::doc::HistoryBudget;
use crate::doc::gate::Gate;
use crate::doc::gate::Verdict;
use crate::doc::gate::doc_actor;
use crate::doc::pipeline::Codec;
use crate::doc::pipeline::Plan;
use crate::doc::predecessor_ids;
use crate::hive::DocHandle;
use crate::hive::Hive;
use crate::hive::document_id;
use crate::schema::SchemaHandle;
use crate::schema::SchemaRepo;
use crate::schema::core_schema;

#[cfg(test)]
#[path = "signed_tests.rs"]
mod tests;

const DMETA_KEY: &str = "org.example.daybook.dmeta/main";

static CODEC: LazyLock<Codec> = LazyLock::new(|| {
    Codec::new(Arc::new(
        SchemaRepo::open([]).expect("the core schemas are valid"),
    ))
});

fn error(reason: impl std::fmt::Display) -> String {
    reason.to_string()
}

/// The input to both passes, including the exact snapshot used to decide what
/// changed and which signatures each new claim supersedes.
struct Draft {
    base: Vec<ChangeHash>,
    set: BTreeMap<DatumKey, (SchemaHandle, Value)>,
    remove: BTreeSet<DatumKey>,
    predecessors: BTreeMap<DatumKey, Vec<SignatureId>>,
    writer: IndividualId,
    public_key: MultibaseKey,
    issuer: MultibaseKey,
    url: String,
    actor: Option<Uuid7>,
}

impl Draft {
    fn new(
        device: IndividualId,
        writer: IndividualId,
        values: Vec<(DatumKey, Value)>,
        remove: BTreeSet<DatumKey>,
    ) -> Result<Self, String> {
        let mut set = BTreeMap::new();
        for (key, value) in values {
            if set.insert(key, value).is_some() {
                return Err("duplicate datum key".into());
            }
        }
        // Bind the URL to the pair: a membership batch is authored by the
        // steward, so its attribution is distinct from a device-only edit.
        let issuer = MultibaseKey::try_from(writer.to_bytes().as_slice()).map_err(error)?;
        let public_key = MultibaseKey::try_from(device.to_bytes().as_slice()).map_err(error)?;
        let url = ActorUrl::new(issuer.clone(), format!("drawer/{public_key}"))
            .map_err(error)?
            .to_string();
        Ok(Self {
            base: Vec::new(),
            set: CODEC.schemas(set, &remove).map_err(error)?,
            remove,
            predecessors: BTreeMap::new(),
            writer,
            public_key,
            issuer,
            url,
            actor: None,
        })
    }

    fn against(mut self, doc: &Automerge) -> Result<Self, String> {
        self.base = doc.get_heads();
        let gate = Gate::new(doc, &self.base);
        let datums = doc.get(automerge::ROOT, "datums").map_err(error)?;
        let accepted = |key: &DatumKey| match gate.verify(key) {
            Verdict::Accepted { native, .. } => Ok(native),
            Verdict::Pending { reason, .. } | Verdict::Rejected { reason } => {
                Err(format!("unaccepted base for {key}: {reason}"))
            }
        };
        let predecessors = |key: &DatumKey| {
            predecessor_ids(doc, key, &self.base, HistoryBudget::default())
                .map_err(|e| format!("predecessors of {key}: {e:?}"))
        };
        for key in std::mem::take(&mut self.remove) {
            if accepted(&key)?.is_none() {
                continue;
            }
            self.predecessors.insert(key.clone(), predecessors(&key)?);
            self.remove.insert(key);
        }
        for (key, (schema, value)) in std::mem::take(&mut self.set) {
            let native = accepted(&key)?;
            if native.is_some() {
                let (_, map) = datums.as_ref().expect("a verified value has a datums map");
                let current =
                    hydrate_value(doc, map, key.to_string().as_str().into(), schema.compiled())
                        .map_err(error)?;
                if current == value {
                    continue;
                }
            }
            self.predecessors.insert(key.clone(), predecessors(&key)?);
            self.set.insert(key, (schema, value));
        }
        if self.actor.is_none() && (!self.set.is_empty() || !self.remove.is_empty()) {
            self.actor = self.find_actor(doc)?;
        }
        Ok(self)
    }

    /// Scan `dmeta.actors` at `self.base` (including concurrent/conflicted maps) for an existing
    /// UUID bound to this draft's `(actorUrl, pubkey, issuer)`, choosing the smallest match.
    /// Runs after the `set`/`remove` pass so distinct slots and removal-only edits reuse it too.
    fn find_actor(&self, doc: &Automerge) -> Result<Option<Uuid7>, String> {
        let heads = self.base.as_slice();
        let pubkey = self.public_key.to_string();
        let issuer = self.issuer.to_string();
        let maps =
            |object: &automerge::ObjId, prop: &str| -> Result<Vec<automerge::ObjId>, String> {
                let mut objects = Vec::new();
                for (value, id) in doc.get_all_at(object, prop, heads).map_err(error)? {
                    if value == automerge::Value::Object(automerge::ObjType::Map)
                        && !objects.contains(&id)
                    {
                        objects.push(id);
                    }
                }
                Ok(objects)
            };
        let matches_str =
            |object: &automerge::ObjId, prop: &str, expected: &str| -> Result<bool, String> {
                let values = doc.get_all_at(object, prop, heads).map_err(error)?;
                Ok(!values.is_empty()
                    && values.iter().all(|(value, _)| {
                        matches!(
                            value,
                            automerge::Value::Scalar(scalar)
                                if matches!(
                                    scalar.as_ref(),
                                    automerge::ScalarValue::Str(text) if text.as_str() == expected
                                )
                        )
                    }))
            };
        let mut best: Option<Uuid7> = None;
        for datums in maps(&automerge::ROOT, "datums")? {
            for dmeta in maps(&datums, DMETA_KEY)? {
                for actors in maps(&dmeta, "actors")? {
                    for item in doc.map_range_at(&actors, .., heads) {
                        let Ok(raw_uuid) = item.key.parse::<uuid::Uuid>() else {
                            continue;
                        };
                        let Ok(uuid) = Uuid7::try_from(raw_uuid) else {
                            continue;
                        };
                        if best.is_some_and(|current| uuid >= current) {
                            continue;
                        }
                        for actor in maps(&actors, &item.key)? {
                            if !matches_str(&actor, "actorUrl", &self.url)?
                                || !matches_str(&actor, "pubkey", &pubkey)?
                            {
                                continue;
                            }
                            let mut issued = false;
                            for delegations in maps(&actor, "delegations")? {
                                let certs = doc
                                    .get_all_at(&delegations, issuer.as_str(), heads)
                                    .map_err(error)?;
                                if !certs.is_empty()
                                    && certs.iter().all(|(value, _)| {
                                        matches!(
                                            value,
                                            automerge::Value::Scalar(scalar)
                                                if matches!(scalar.as_ref(), automerge::ScalarValue::Bytes(_))
                                        )
                                    })
                                {
                                    issued = true;
                                    break;
                                }
                            }
                            if issued {
                                best = Some(uuid);
                                break;
                            }
                        }
                    }
                }
            }
        }
        Ok(best)
    }

    async fn plan(self, hive: &Hive, doc_id: &DocId) -> Result<Plan, String> {
        let attribution = Attribution {
            issuer: self.issuer,
            actor_uuid: self.actor.unwrap_or_default(),
            pubkey: self.public_key,
            actor_url: self.url,
        };
        let message = attribution.signing_bytes().map_err(error)?;
        let signature = sign(hive, self.writer, &message).await?;
        let actor = Actor {
            certificate: attribution.certificate(signature).map_err(error)?,
            actor_id: attribution.actor_uuid,
            public_key: attribution.pubkey,
            url: attribution.actor_url,
            parent_actor_id: None,
        };
        Ok(Plan::change_datums(
            doc_id.clone(),
            self.writer,
            actor,
            self.set,
            self.remove,
            self.predecessors,
        ))
    }
}

async fn sign(hive: &Hive, by: IndividualId, message: &[u8]) -> Result<SignatureBytes, String> {
    let bytes = hive.sign_as(by, message).await.map_err(error)?;
    Ok(SignatureBytes::try_from(bytes.as_slice()).expect("an Ed25519 signature is 64 bytes"))
}

async fn signatures(
    hive: &Hive,
    device: IndividualId,
    claims: &BTreeMap<DatumKey, DatumClaim>,
) -> Result<BTreeMap<DatumKey, SignatureBytes>, String> {
    let mut signatures = BTreeMap::new();
    for (datum, claim) in claims {
        let message = claim.signing_bytes().map_err(error)?;
        signatures.insert(datum.clone(), sign(hive, device, &message).await?);
    }
    Ok(signatures)
}

/// Build the history before founding the reserved document. Its outer founding
/// may be signed by a steward, but the datum claims are always the device's.
pub(super) async fn stage(
    hive: &Arc<Hive>,
    by: IndividualId,
    doc_id: &DocId,
    values: Vec<(DatumKey, Value)>,
) -> Result<Automerge, String> {
    if values.is_empty() {
        return Ok(crate::hive::seeded_history());
    }
    Seed::sign(hive, by, doc_id, values)
        .await?
        .finish(|_| Ok(()))
}

/// Sign before the founding batch is built. Its synchronous content builder can
/// then add the graph-checked descriptor to the same dependency-free change.
pub(super) struct Seed {
    doc: Automerge,
    plan: Plan,
    claims: BTreeMap<DatumKey, DatumClaim>,
    signatures: BTreeMap<DatumKey, SignatureBytes>,
}

impl Seed {
    pub(super) async fn sign(
        hive: &Hive,
        by: IndividualId,
        doc_id: &DocId,
        values: Vec<(DatumKey, Value)>,
    ) -> Result<Self, String> {
        let draft = Draft::new(by, by, values, BTreeSet::new())?;
        let mut plan = draft.plan(hive, doc_id).await?;
        let mut doc = Automerge::new();
        doc.set_actor(doc_actor(&by.to_bytes(), doc_id));
        let mut tx = doc.transaction();
        let claims = CODEC.stage(&mut tx, &mut plan, None).map_err(error)?;
        tx.rollback();
        let signatures = signatures(hive, by, &claims).await?;
        Ok(Self {
            doc,
            plan,
            claims,
            signatures,
        })
    }

    pub(super) fn finish(
        mut self,
        content: impl FnOnce(&mut automerge::transaction::Transaction<'_>) -> Result<(), String>,
    ) -> Result<Automerge, String> {
        let mut tx = self.doc.transaction();
        CODEC
            .stage(
                &mut tx,
                &mut self.plan,
                Some((&self.claims, &self.signatures)),
            )
            .map_err(error)?;
        content(&mut tx)?;
        tx.commit();
        Ok(self.doc)
    }
}

pub(super) async fn edit(
    hive: &Arc<Hive>,
    by: IndividualId,
    doc_id: &DocId,
    values: Vec<(DatumKey, Value)>,
) -> Result<(), String> {
    if let Some((handle, edit)) = prepare::<Infallible>(hive, by, doc_id, values).await? {
        handle.edit(by, edit).await.map_err(|e| format!("{e:?}"))?;
    }
    Ok(())
}

/// Add the returned edit to a hive plan with `plan.edit(&handle, by, edit)`.
/// A change since the signed snapshot refuses the entire plan. `None` means
/// all the supplied values were already present and gate-accepted.
pub(super) async fn prepare<E: Send + 'static>(
    hive: &Arc<Hive>,
    by: IndividualId,
    doc_id: &DocId,
    values: Vec<(DatumKey, Value)>,
) -> Result<Option<(DocHandle, DocEdit<(), E>)>, String> {
    prepare_as(hive, by, by, doc_id, values, BTreeSet::new()).await
}

/// A membership batch requires every edit to run as its writer (the steward).
/// That writer issues the certificate, but the device still signs each claim. A datum of `remove`
/// that is not there is left out, like a value that is already present.
pub(super) async fn prepare_as<E: Send + 'static>(
    hive: &Arc<Hive>,
    device: IndividualId,
    writer: IndividualId,
    doc_id: &DocId,
    values: Vec<(DatumKey, Value)>,
    remove: BTreeSet<DatumKey>,
) -> Result<Option<(DocHandle, DocEdit<(), E>)>, String> {
    if values.is_empty() && remove.is_empty() {
        return Ok(None);
    }
    let draft = Draft::new(device, writer, values, remove)?;
    let prepared = prepare_draft(hive, device, doc_id, move |doc| {
        draft.against(doc).map(Some)
    })
    .await?;
    Ok(prepared.map(Prepared::if_unmoved))
}

/// State a datum about something that does not exist yet. Nobody else can be writing it, so this
/// edit does not refuse a document that moved since: creations in one drawer don't wait for each
/// other.
pub(super) async fn prepare_new<E: Send + 'static>(
    hive: &Arc<Hive>,
    by: IndividualId,
    doc_id: &DocId,
    key: DatumKey,
    value: Value,
) -> Result<(DocHandle, DocEdit<(), E>), String> {
    let draft = Draft::new(by, by, vec![(key, value)], BTreeSet::new())?;
    let prepared = prepare_draft(hive, by, doc_id, move |doc| draft.against(doc).map(Some))
        .await?
        .expect("a datum about something new is not there yet");
    Ok((prepared.handle, prepared.edit))
}

/// Edit one datum as a function of its accepted value (`None` when it has none), or leave it as it
/// is by answering `None`. The value is read at the same heads the edit is signed over, so a change
/// `update` did not see refuses the plan instead of being overwritten.
pub(super) async fn prepare_update<E: Send + 'static>(
    hive: &Arc<Hive>,
    by: IndividualId,
    doc_id: &DocId,
    key: DatumKey,
    update: impl FnOnce(Option<Value>) -> Result<Option<Value>, String> + Send + 'static,
) -> Result<Option<(DocHandle, DocEdit<(), E>)>, String> {
    let prepared = prepare_draft(hive, by, doc_id, move |doc| {
        let Some(value) = update(accepted_value(doc, &key)?)? else {
            return Ok(None);
        };
        Draft::new(by, by, vec![(key, value)], BTreeSet::new())?
            .against(doc)
            .map(Some)
    })
    .await?;
    Ok(prepared.map(Prepared::if_unmoved))
}

/// The accepted value of one datum of a document this node holds.
pub(super) async fn read_value(
    hive: &Arc<Hive>,
    doc_id: &DocId,
    key: DatumKey,
) -> Result<Option<Value>, String> {
    let handle = held(hive, doc_id).await?;
    handle
        .read(move |doc| accepted_value(doc, &key))
        .await
        .map_err(|e| format!("{e:?}"))?
}

async fn held(hive: &Arc<Hive>, doc_id: &DocId) -> Result<DocHandle, String> {
    let handle = hive
        .get_doc(&document_id(doc_id).map_err(error)?, OpenOptions::default())
        .await
        .map_err(|e| format!("{e:?}"))?;
    if !handle.is_held().await {
        return Err(format!("document {doc_id} is not held"));
    }
    Ok(handle)
}

/// The value of `key` as the gate accepts it at the document's current heads.
fn accepted_value(doc: &Automerge, key: &DatumKey) -> Result<Option<Value>, String> {
    match Gate::new(doc, &doc.get_heads()).verify(key) {
        Verdict::Accepted { native: None, .. } => return Ok(None),
        Verdict::Accepted { .. } => {}
        Verdict::Pending { reason, .. } | Verdict::Rejected { reason } => {
            return Err(format!("unaccepted {key}: {reason}"));
        }
    }
    let (_, map) = doc
        .get(automerge::ROOT, "datums")
        .map_err(error)?
        .expect("an accepted value has a datums map");
    hydrate_value(
        doc,
        &map,
        key.to_string().as_str().into(),
        core_schema(key.tag().as_str()).compiled(),
    )
    .map(Some)
    .map_err(error)
}

/// A signed edit, made at the heads it was read and signed at.
struct Prepared<E> {
    handle: DocHandle,
    heads: Vec<ChangeHash>,
    edit: DocEdit<(), E>,
}

impl<E: Send + 'static> Prepared<E> {
    /// Refuse the plan when the document moved since.
    fn if_unmoved(self) -> (DocHandle, DocEdit<(), E>) {
        (self.handle, self.edit.if_heads(self.heads))
    }
}

async fn prepare_draft<E: Send + 'static>(
    hive: &Arc<Hive>,
    device: IndividualId,
    doc_id: &DocId,
    draft: impl FnOnce(&Automerge) -> Result<Option<Draft>, String> + Send + 'static,
) -> Result<Option<Prepared<E>>, String> {
    let handle = held(hive, doc_id).await?;
    let draft = handle.read(draft).await.map_err(|e| format!("{e:?}"))??;
    let Some(draft) = draft.filter(|draft| !draft.set.is_empty() || !draft.remove.is_empty())
    else {
        return Ok(None);
    };
    let heads = draft.base.clone();
    let mut plan = draft.plan(hive, doc_id).await?;
    let (mut plan, claims) = handle
        .read_at(heads.clone(), move |tx| {
            let claims = CODEC.stage(tx, &mut plan, None);
            (plan, claims)
        })
        .await
        .map_err(|e| format!("{e:?}"))?;
    let claims = claims.map_err(error)?;
    let signatures = signatures(hive, device, &claims).await?;
    let edit = DocEdit::new(move |tx| {
        CODEC
            .stage(tx, &mut plan, Some((&claims, &signatures)))
            .expect("the identical plan at the signed heads passed the dry run");
        Ok(())
    })
    .at(heads.clone())
    .refuse_absent();
    Ok(Some(Prepared {
        handle,
        heads,
        edit,
    }))
}
