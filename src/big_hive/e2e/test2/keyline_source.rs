//! The Keyline certificate sequence as the source of a walk: the shared source contract suite
//! (`big_automata::kit::walk::contract`, ADR 071) against the real query, so the strict fake the
//! walk's laws run against cannot drift from it.

use std::num::NonZeroUsize;

use big_automata::kit::walk::Pos;
use big_automata::kit::walk::contract;
use big_automata::kit::walk::contract::Observed;
use big_automata::kit::walk::contract::Source;
use futures::executor::block_on;
use keyline::contract::Keyline;
use keyline::power::Power;
use keyline::test_utils::assume_verified;
use keyline::test_utils::delegation;
use keyline::test_utils::id;
use keyline_sqlite::SqliteKeyline;
use sqlite_rs::Database;

use crate::executor::suite::fresh_db;

type Store = SqliteKeyline<(), Database>;

struct CertificateSeq {
    db: Database,
    store: Store,
    made: u8,
}

impl CertificateSeq {
    fn new() -> Self {
        let db = block_on(fresh_db());
        Self {
            store: Store::new(db.clone()),
            db,
            made: 0,
        }
    }

    fn certificate(&mut self) -> keyline::certificate::VerifiedCertificate<()> {
        self.made += 1;
        assume_verified(delegation(id(1), id(self.made + 1), id(1), Power::Edit))
    }
}

impl Source for CertificateSeq {
    /// New delegations; a batch past the first also repeats an earlier one, which keeps its
    /// `seq` and wastes the ordinal it was offered: the gaps the contract allows.
    fn append(&mut self, count: usize) -> Vec<Pos> {
        let before = block_on(Store::head_in(&self.db)).unwrap();
        let mut batch: Vec<_> = (0..count).map(|_| self.certificate()).collect();
        if before > 0 {
            batch.insert(
                count / 2,
                assume_verified(delegation(id(1), id(2), id(1), Power::Edit)),
            );
        }
        block_on(Keyline::<future_form::Sendable>::insert(&self.store, batch)).unwrap();
        let page = block_on(self.store.certificates_after(before, 10_000)).unwrap();
        page.entries.iter().map(|entry| entry.seq).collect()
    }

    fn head(&mut self) -> Pos {
        block_on(Store::head_in(&self.db)).unwrap()
    }

    fn read(&mut self, after: Pos, limit: NonZeroUsize) -> Observed {
        let page = block_on(self.store.certificates_after(after, limit.get())).unwrap();
        Observed {
            through: page.through(limit.get()),
            head: page.head,
            items: page.entries.iter().map(|entry| entry.seq).collect(),
        }
    }
}

#[test]
fn the_certificate_sequence_meets_the_source_contract() {
    let limits = [1, 2, 3, 7].map(|n| NonZeroUsize::new(n).expect("nonzero"));
    contract::check(&mut CertificateSeq::new(), &[3, 1, 5, 2], &limits);
}
