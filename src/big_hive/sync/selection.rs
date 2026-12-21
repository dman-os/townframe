//! Optional, deny-by-default restriction on a serving individual's content path. The node
//! pump alone changes the set, after checking the current session. Keyline is still required.
use keyhive_crypto::identifier::Identifier;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use subduction_core::peer::id::PeerId;

type Documents = BTreeSet<[u8; 32]>;
type ByPeer = BTreeMap<[u8; 32], Documents>;

#[derive(Default, Clone)]
pub(crate) struct Selection(Arc<OnceLock<Mutex<ByPeer>>>);
impl Selection {
    pub(crate) fn restrict(&self) {
        self.0
            .set(Mutex::default())
            .expect("restrict once before serving");
    }
    pub(crate) fn restricted(&self) -> bool {
        self.0.get().is_some()
    }
    pub(crate) fn replace(&self, peer: PeerId, docs: Documents) -> Documents {
        let mut map = self.0.get().expect("controlled mode").lock().unwrap();
        if docs.is_empty() {
            map.remove(peer.as_bytes())
        } else {
            map.insert(*peer.as_bytes(), docs)
        }
        .unwrap_or_default()
    }
    #[cfg(test)]
    pub(crate) fn selected(&self, peer: PeerId) -> Documents {
        self.0
            .get()
            .expect("controlled mode")
            .lock()
            .unwrap()
            .get(peer.as_bytes())
            .cloned()
            .unwrap_or_default()
    }

    pub(crate) fn permits(&self, peer: Identifier, doc: Identifier) -> bool {
        self.0.get().is_none_or(|map| {
            map.lock()
                .unwrap()
                .get(&peer.to_bytes())
                .is_some_and(|docs| docs.contains(&doc.to_bytes()))
        })
    }
}
