//! Private session reading for explicit publication. The capability this caller holds must reach
//! only the capture drawer and the session record kinds.

use big_cabinet_core::doc::ListDatums;
use big_cabinet_core::drawer::node::DrawerId;
use serde::Serialize;

use super::*;
use crate::work::AgentSession;
use crate::work::PromptTurn;

/// One recorded session header: the private document that owns its turns and header.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionHeader {
    pub doc: DocId,
    pub session: AgentSession,
}

/// One turn slot and its recorded value, in turn order.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnRecord {
    pub id: String,
    pub turn: PromptTurn,
}

fn accepted<T: DeserializeOwned>(
    read: &mut DatumsRead,
    doc: &DocId,
    key: &DatumKey,
) -> Result<T, IntxtError> {
    let Some(DatumRead::Accepted { value, .. }) = read.datums.remove(key) else {
        return Err(IntxtError::Capture(format!(
            "{key} in {doc} is not available as an accepted record"
        )));
    };
    serde_json::from_value(value)
        .map_err(|error| IntxtError::Capture(format!("reading {key} in {doc}: {error}")))
}

impl<H: HttpTransport> Caller<H> {
    /// Every recorded session header in `capture`, in document order. Reads only the header
    /// record; no turn text is read.
    pub async fn sessions(&self, capture: DrawerId) -> Result<Vec<SessionHeader>, IntxtError> {
        let key = key::<AgentSession>();
        let headers = self.capture_headers(capture, [key.clone()]).await?;
        let mut sessions = Vec::new();
        for (doc, keys) in headers {
            if !keys.contains(&key) {
                continue;
            }
            let mut read = self.read_capture_key(&doc, &key).await?;
            let session = accepted(&mut read, &doc, &key)?;
            sessions.push(SessionHeader { doc, session });
        }
        Ok(sessions)
    }

    /// Read the selected session document's turns in recording order. The caller supplies the
    /// private document returned by [`Self::sessions`]; a reference cannot widen this handle.
    pub async fn turns(&self, doc: &DocId) -> Result<Vec<TurnRecord>, IntxtError> {
        let listing = self
            .client
            .call(
                RequestContext::root(),
                ListDatums {
                    capability: self.capability,
                    doc_id: doc.clone(),
                    at: At::Current,
                    with_authors: false,
                },
            )
            .await?;
        let tag = key::<PromptTurn>().tag().clone();
        let keys: Vec<_> = listing
            .datums
            .into_keys()
            .filter(|entry| entry.tag() == &tag)
            .collect();
        let mut turns = Vec::with_capacity(keys.len());
        for batch in keys.chunks(64) {
            let wanted: BTreeSet<_> = batch.iter().cloned().collect();
            let mut read = self
                .client
                .call(
                    RequestContext::root(),
                    ReadDatums {
                        capability: self.capability,
                        doc_id: doc.clone(),
                        at: At::Current,
                        datums: Some(wanted),
                        optimistic: false,
                    },
                )
                .await?;
            for entry in batch {
                let turn: PromptTurn = accepted(&mut read, doc, entry)?;
                let id = std::str::from_utf8(entry.slot_bytes())
                    .map_err(|_| IntxtError::Capture(format!("turn slot in {doc} is not UTF-8")))?
                    .to_owned();
                turns.push(TurnRecord { id, turn });
            }
        }
        turns.sort_by(|left, right| {
            left.turn
                .seq
                .cmp(&right.turn.seq)
                .then_with(|| left.id.cmp(&right.id))
        });
        Ok(turns)
    }
}
