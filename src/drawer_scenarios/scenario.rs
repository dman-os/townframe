//! The scenario builder: named principals, grants and revocations inserted into Keyline's
//! in-memory evaluator, assertions on standing, and a rain diagram generated from the same
//! certificates.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use future_form::Local;
use keyline::certificate::CertificateId;
use keyline::delegation::Delegation;
use keyline::power::Power;
use keyline::test_utils::Issued;
use keyline::test_utils::assume_verified;
use keyline::test_utils::conformance::Harness;
use keyline::test_utils::conformance::Polled;
use keyline::test_utils::conformance::d;
use keyline::test_utils::conformance::power;
use keyline::test_utils::conformance::r;
use keyline::test_utils::id;
use keyline_memory::MemoryKeyline;

type Graph = Harness<Polled<MemoryKeyline<()>, Local>>;

/// A named principal: a person, a role, a document, a device. Keyline marks no kind, and neither
/// does this.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct P(pub(crate) u8);

/// A delegation the scenario signed, to revoke it or to ask whether it is live.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Grant(usize);

struct Signed {
    issuer: P,
    audience: P,
    subject: P,
    power: Power,
    issued: Issued<Delegation>,
}

enum Event {
    Grant {
        grant: Grant,
        note: String,
    },
    Revoke {
        by: P,
        target: Grant,
        note: String,
    },
    Use {
        who: P,
        subject: P,
        power: Power,
        note: String,
    },
}

pub(crate) struct Scenario {
    slug: String,
    title: String,
    names: Vec<String>,
    grants: Vec<Signed>,
    events: Vec<Event>,
    pub(crate) graph: Graph,
}

/// Starts a scenario named after the test function it is written in, so its snapshot is too.
macro_rules! scenario {
    ($title:expr) => {{
        fn here() {}
        $crate::scenario::Scenario::new(std::any::type_name_of_val(&here), $title)
    }};
}
pub(crate) use scenario;

impl Scenario {
    pub(crate) fn new(here: &str, title: &str) -> Self {
        let path = here
            .strip_suffix("::here")
            .expect("`scenario!` names its marker function `here`");
        let slug = path.split("::").skip(1).collect::<Vec<_>>().join("__");
        Scenario {
            slug,
            title: title.to_owned(),
            names: Vec::new(),
            grants: Vec::new(),
            events: Vec::new(),
            graph: Graph::default(),
        }
    }

    /// The principals of the cast, in column order.
    pub(crate) fn cast<const N: usize>(&mut self, names: [&str; N]) -> [P; N] {
        names.map(|name| {
            assert!(
                !self.names.iter().any(|n| n == name),
                "{name} is already cast"
            );
            self.names.push(name.to_owned());
            P(u8::try_from(self.names.len()).expect("fewer than 256 principals"))
        })
    }

    pub(crate) fn name(&self, who: P) -> &str {
        &self.names[usize::from(who.0) - 1]
    }

    /// `issuer` delegates `power` over `subject` to `audience`.
    pub(crate) fn grant(
        &mut self,
        issuer: P,
        audience: P,
        subject: P,
        power: Power,
        note: &str,
    ) -> Grant {
        let issued = d(issuer.0, audience.0, subject.0, power);
        assert!(
            self.graph.insert(assume_verified(issued)),
            "{note}: this exact delegation is already in the set"
        );
        let grant = Grant(self.grants.len());
        self.grants.push(Signed {
            issuer,
            audience,
            subject,
            power,
            issued,
        });
        self.events.push(Event::Grant {
            grant,
            note: note.to_owned(),
        });
        grant
    }

    /// `by` revokes `target`. Keyline stores it whether or not `by` may revoke: a revocation
    /// from someone without reach is inert, and the scenario then asserts that.
    pub(crate) fn revoke(&mut self, by: P, target: Grant, note: &str) {
        let issued = &self.grants[target.0].issued;
        assert!(
            self.graph.insert(assume_verified(r(by.0, issued))),
            "{note}: this exact revocation is already in the set"
        );
        self.events.push(Event::Revoke {
            by,
            target,
            note: note.to_owned(),
        });
    }

    /// `who`'s effective power over `subject` is exactly `expected`. A held power is drawn as
    /// `who` using it.
    #[track_caller]
    pub(crate) fn assert_power(&mut self, subject: P, who: P, expected: Option<Power>, note: &str) {
        assert_eq!(
            power(&self.graph, subject.0, who.0),
            expected,
            "{note}: {} over {}",
            self.name(who),
            self.name(subject)
        );
        if let Some(power) = expected {
            self.events.push(Event::Use {
                who,
                subject,
                power,
                note: note.to_owned(),
            });
        }
    }

    #[track_caller]
    pub(crate) fn assert_live(&self, grant: Grant, note: &str) {
        assert!(self.is_live(grant), "{note}: expected live");
    }

    #[track_caller]
    pub(crate) fn assert_dead(&self, grant: Grant, note: &str) {
        assert!(!self.is_live(grant), "{note}: expected dead");
    }

    pub(crate) fn is_live(&self, grant: Grant) -> bool {
        self.graph.is_live(&self.grants[grant.0].issued.digest())
    }

    /// Every delegation that is live now, as `(issuer, audience, subject, power)`.
    pub(crate) fn live_grants(&self) -> impl Iterator<Item = (P, P, P, Power)> + '_ {
        self.grants
            .iter()
            .filter(|g| self.graph.is_live(&g.issued.digest()))
            .map(|g| (g.issuer, g.audience, g.subject, g.power))
    }

    /// How many certificates (grants and revocations) the set holds: the cost of whatever the
    /// scenario did since the last count.
    pub(crate) fn cost(&self) -> usize {
        self.graph.certificates().len()
    }

    /// Who holds a membership in `subject`, with the power of each, from one `members` query.
    pub(crate) fn members_of(&self, subject: P) -> BTreeMap<P, Power> {
        let held = self.graph.members(id(subject.0));
        (1..=self.names.len())
            .map(|n| P(u8::try_from(n).expect("fewer than 256 principals")))
            .filter_map(|p| held.get(&id(p.0)).map(|power| (p, *power)))
            .collect()
    }

    /// The power `grant` conveys right now (what its issuer's standing lets through).
    pub(crate) fn conveyed(&self, grant: Grant) -> Option<Power> {
        self.graph
            .conveyed_power(&self.grants[grant.0].issued.digest())
    }

    /// Whether `grant`'s certificate is in `closure(subject)`: what a replica of `subject` holds
    /// and a relay of it learns.
    pub(crate) fn closure_holds(&self, subject: P, grant: Grant) -> bool {
        let want = CertificateId::Delegation(self.grants[grant.0].issued.digest());
        self.graph
            .closure(id(subject.0))
            .iter()
            .any(|c| c.id() == want)
    }

    /// `who`'s power over `over`, from one standing query over everything `who` reaches.
    pub(crate) fn standing(&self, who: P, over: P) -> Option<Power> {
        self.graph
            .standing_over(id(who.0))
            .live
            .get(&id(over.0))
            .copied()
    }

    /// The scenario as a rain diagram, one line per certificate in the order they were inserted.
    pub(crate) fn rain(&self) -> String {
        let revoked: BTreeSet<usize> = self
            .events
            .iter()
            .filter_map(|e| match e {
                Event::Revoke { target, .. } => Some(target.0),
                _ => None,
            })
            .collect();
        let mut seen = BTreeSet::new();
        for event in &self.events {
            match event {
                Event::Grant { grant, .. } => {
                    let g = &self.grants[grant.0];
                    seen.extend([g.issuer, g.audience, g.subject]);
                }
                Event::Revoke { by, .. } => {
                    seen.insert(*by);
                }
                Event::Use { who, subject, .. } => {
                    seen.extend([*who, *subject]);
                }
            }
        }
        let cast = seen
            .iter()
            .map(|p| self.name(*p))
            .collect::<Vec<_>>()
            .join(", ");
        let mut out = format!("rain\ntitle {}\nprincipals: {cast}\n", self.title);
        for event in &self.events {
            match event {
                Event::Grant { grant, note } => {
                    let g = &self.grants[grant.0];
                    let label = if revoked.contains(&grant.0) {
                        format!("g{}: ", grant.0)
                    } else {
                        String::new()
                    };
                    out += &format!(
                        "{label}({})-[{}({})]->({}) : {note}\n",
                        self.name(g.issuer),
                        level(g.power),
                        self.name(g.subject),
                        self.name(g.audience),
                    );
                }
                Event::Revoke { by, target, note } => {
                    out += &format!("({})-<revoke>-x[g{}] : {note}\n", self.name(*by), target.0);
                }
                Event::Use {
                    who,
                    subject,
                    power,
                    note,
                } => {
                    out += &format!(
                        "({})=[[{}]]=>({}) : {note}\n",
                        self.name(*who),
                        level(*power),
                        self.name(*subject),
                    );
                }
            }
        }
        out
    }

    /// Snapshot the rain diagram, named after the test.
    pub(crate) fn finish(self) {
        let rain = self.rain();
        insta::with_settings!({
            snapshot_path => "snapshots",
            prepend_module_to_snapshot => false,
        }, {
            insta::assert_snapshot!(self.slug.as_str(), rain);
        });
    }
}

fn level(power: Power) -> &'static str {
    match power {
        Power::Relay => "relay",
        Power::Read => "read",
        Power::Edit => "edit",
        Power::Admin => "admin",
    }
}
