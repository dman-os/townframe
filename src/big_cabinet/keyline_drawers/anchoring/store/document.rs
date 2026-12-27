//! The document locator is local, never discovered by searching for datums. A peer can
//! legitimately send us an identically shaped record; it is not our instruction to host.
use automerge::Automerge;
use automerge::ObjId;
use automerge::ObjType;
use automerge::ROOT;
use automerge::ReadDoc;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::anchoring::Anchorship;
use big_cabinet_core::anchoring::Side;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::datum::hydrate_value;
use big_cabinet_core::invite::decode_b64url;
use big_cabinet_core::invite::decode_b64url_32;
use big_cabinet_core::invite::encode_b64url;
use serde::de::DeserializeOwned;
use serde_json::Value;

use super::Error;
use super::Store;
use crate::doc::gate::Gate;
use crate::doc::gate::Verdict;
use crate::keyline_drawers::invites::doc_ops;
use crate::keyline_drawers::signed;
use crate::schema::core_schema;

impl Store {
    pub async fn document(&self) -> Result<DocId, Error> {
        Ok(self.private().await?.0.clone())
    }

    pub async fn write(&self, values: Vec<(DatumKey, Value)>) -> Result<(), Error> {
        let _writer = self.drawers.agreement_writer.acquire().await.unwrap();
        self.write_locked(values).await
    }

    pub(in crate::keyline_drawers::anchoring) async fn write_locked(
        &self,
        values: Vec<(DatumKey, Value)>,
    ) -> Result<(), Error> {
        let (doc, device) = self.private().await?;
        signed::edit(self.drawers.hive(), device, doc, values)
            .await
            .map_err(Error::Identity)
    }

    /// Read at the actual document heads: the asynchronous datum-set projection can
    /// still be behind the previous writer, even after acquiring the writer permit.
    async fn snapshot<R: Default + Send + 'static>(
        &self,
        read: impl FnOnce(&Automerge, ObjId) -> Result<R, String> + Send + 'static,
    ) -> Result<R, Error> {
        // Reads of an unconfigured node are empty, not a reason to mint private identities.
        // The cache is cold after a restart, so check for the durable locator as well.
        if !self.has_configuration().await? {
            return Ok(R::default());
        }
        let (doc, _) = self.private().await?;
        doc_ops::read_hydrated(self.drawers.hive(), doc, move |history| {
            let Some((automerge::Value::Object(ObjType::Map), datums)) =
                history.get(ROOT, "datums").map_err(|err| err.to_string())?
            else {
                return Err("missing configuration datums".into());
            };
            read(history, datums)
        })
        .await
        .map_err(Box::new)?
        .ok_or(Error::Standing)
    }

    pub async fn read<T: DeserializeOwned>(&self, key: &DatumKey) -> Result<Option<T>, Error> {
        let key = key.clone();
        let value = self
            .snapshot(move |doc, datums| {
                verified(doc, &datums, &Gate::new(doc, &doc.get_heads()), &key)
            })
            .await?;
        value
            .map(serde_json::from_value)
            .transpose()
            .map_err(|err| Error::Identity(err.to_string()))
    }

    pub fn key(id: [u8; 16], counterparty: [u8; 32], side: Side) -> DatumKey {
        let side = match side {
            Side::Requester => "requester",
            Side::Host => "host",
            _ => panic!("only known sides can originate an anchorship"),
        };
        DatumKey::from_text(
            Anchorship::ID,
            format!(
                "{side}/{}/{}",
                encode_b64url(&counterparty),
                encode_b64url(&id)
            ),
        )
        .unwrap()
    }

    pub fn parse_key(key: &DatumKey) -> Option<([u8; 16], [u8; 32], Side)> {
        if key.tag().as_str() != Anchorship::ID {
            return None;
        }
        let (side, rest) = std::str::from_utf8(key.slot_bytes())
            .ok()?
            .split_once('/')?;
        let side = match side {
            "host" => Side::Host,
            "requester" => Side::Requester,
            _ => return None,
        };
        let (other, id) = rest.split_once('/')?;
        Some((
            decode_b64url(id).ok()?.try_into().ok()?,
            decode_b64url_32(other).ok()?,
            side,
        ))
    }

    pub async fn get(
        &self,
        id: [u8; 16],
        counterparty: [u8; 32],
        side: Side,
    ) -> Result<Option<Anchorship>, Error> {
        let key = Self::key(id, counterparty, side.clone());
        let record = self.read::<Anchorship>(&key).await?;
        if record
            .as_ref()
            .is_some_and(|r| r.counterparty.0 != counterparty || r.side != side)
        {
            return Err(Error::Conflict);
        }
        Ok(record)
    }

    pub async fn records(&self) -> Result<Vec<([u8; 16], Anchorship)>, Error> {
        self.snapshot(|doc, datums| {
            let heads = doc.get_heads();
            let gate = Gate::new(doc, &heads);
            let mut rows = Vec::new();
            for name in doc.keys(&datums) {
                let Ok(key) = name.parse::<DatumKey>() else {
                    continue;
                };
                let Some((id, counterparty, side)) = Self::parse_key(&key) else {
                    continue;
                };
                let value = verified(doc, &datums, &gate, &key)?.ok_or("missing anchorship")?;
                let record: Anchorship =
                    serde_json::from_value(value).map_err(|err| err.to_string())?;
                if record.counterparty.0 != counterparty || record.side != side {
                    return Err("anchorship key disagrees with signed value".into());
                }
                rows.push((id, record));
            }
            Ok(rows)
        })
        .await
    }

    pub async fn put(&self, id: [u8; 16], record: Anchorship) -> Result<(), Error> {
        let _writer = self.drawers.agreement_writer.acquire().await.unwrap();
        self.put_locked(id, &record).await
    }

    pub(super) async fn put_locked(&self, id: [u8; 16], record: &Anchorship) -> Result<(), Error> {
        let key = Self::key(id, record.counterparty.0, record.side.clone());
        self.write_locked(vec![(key, serde_json::to_value(record).unwrap())])
            .await
    }
}

fn verified(
    doc: &Automerge,
    datums: &ObjId,
    gate: &Gate<'_>,
    key: &DatumKey,
) -> Result<Option<Value>, String> {
    match gate.verify(key) {
        Verdict::Accepted { native: None, .. } => Ok(None),
        Verdict::Accepted {
            native: Some(_), ..
        } => hydrate_value(
            doc,
            datums,
            key.to_string().as_str().into(),
            core_schema(key.tag().as_str()).compiled(),
        )
        .map(Some)
        .map_err(|err| err.to_string()),
        Verdict::Pending { reason, .. } | Verdict::Rejected { reason } => Err(reason),
    }
}
