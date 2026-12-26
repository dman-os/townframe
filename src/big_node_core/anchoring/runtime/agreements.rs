//! The private Walk is keyed by counterparty as well as request. Keep the old
//! realm until a replacement is indexed: a deletion carries no drawer at all.
use super::*;

#[derive(Default)]
pub(super) struct Agreements {
    rows: BTreeMap<Key, Enrollment>,
    realms: BTreeMap<Realm, BTreeSet<Key>>,
    deadlines: BTreeSet<(i64, Key)>,
    pub(super) dirty: BTreeSet<Realm>,
}

impl Agreements {
    pub(super) fn apply(&mut self, id: Key, row: Option<Enrollment>) {
        // A crash may have separated a durable withdrawal from retiring the
        // publication. Even without an in-memory predecessor we owe that check.
        let row = row.filter(|row| match row.phase {
            Phase::Reserved | Phase::Active => true,
            Phase::Withdrawn | Phase::Expired => {
                self.dirty.insert(row.realm);
                false
            }
        });
        if self.rows.get(&id) == row.as_ref() {
            return;
        }
        if let Some(old) = self.rows.remove(&id) {
            self.deadlines.remove(&(old.deadline, id));
            let group = self.realms.get_mut(&old.realm).unwrap();
            group.remove(&id);
            if group.is_empty() {
                self.realms.remove(&old.realm);
            }
            self.dirty.insert(old.realm);
        }
        if let Some(row) = row {
            assert_eq!(key(&row), id);
            self.deadlines.insert((row.deadline, id));
            self.realms.entry(row.realm).or_default().insert(id);
            self.dirty.insert(row.realm);
            self.rows.insert(id, row);
        }
    }

    pub(super) fn current(&self, id: Key) -> Option<&Enrollment> {
        self.rows.get(&id)
    }

    pub(super) fn next(&self) -> Option<(i64, Key)> {
        self.deadlines.first().copied()
    }

    pub(super) fn take_dirty(&mut self) -> BTreeSet<Realm> {
        std::mem::take(&mut self.dirty)
    }

    fn members(&self, realm: Realm) -> impl Iterator<Item = &Enrollment> {
        self.realms
            .get(&realm)
            .into_iter()
            .flatten()
            .map(|id| &self.rows[id])
    }

    pub(super) fn group(&self, realm: Realm) -> Vec<Enrollment> {
        self.members(realm).cloned().collect()
    }

    pub(super) fn term(&self, current: &Enrollment) -> i64 {
        self.members(current.realm)
            .filter(|other| other.phase == Phase::Active)
            .map(|other| other.request.expires_at_ms)
            .fold(current.request.expires_at_ms, i64::max)
    }
}
