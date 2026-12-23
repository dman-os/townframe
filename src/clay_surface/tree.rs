//! The retained surface arena: ingress validation, the `WriteMutations` stack machine, and
//! identity/budget bookkeeping for one mounted surface.
use crate::render::CUSTOM_ELEMENTS;
use crate::render::DATA_ATTRIBUTES;
use crate::render::NamesExhausted;
use crate::render::attribute_value_policy;
use crate::render::intern_custom_element;
use crate::render::is_custom_element_name;
use crate::render::is_data_attribute_name;
use crate::render::static_attribute;
use crate::render::supported_listener;
use crate::render::supported_tag;
use crate::replay::replay;
use crate::stylesheet::sanitize_stylesheet;
use crate::wire::AttributeValue;
use crate::wire::Mutation;
use crate::wire::NodeId;
use crate::wire::PresentationError;
use dioxus_core::BorrowedAttributeValue;
use dioxus_core::ElementId;
use dioxus_core::WriteMutations;
use std::collections::BTreeMap;
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct SurfaceNodeId(usize, pub(crate) u64);

impl SurfaceNodeId {
    pub(crate) const ROOT: Self = Self(0, 0);
}

#[derive(Clone, Copy, Debug)]
struct StackEntry {
    node: SurfaceNodeId,
    element_id: Option<ElementId>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum SurfaceNodeKind<C> {
    Root,
    Element {
        tag: String,
        namespace: Option<String>,
        attributes: BTreeMap<(String, Option<String>), AttributeValue>,
        /// First committed revision of each uninterrupted (element id, listener) binding.
        listeners: BTreeMap<String, u64>,
        element_id: Option<ElementId>,
    },
    Text(String),
    Component(C),
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SurfaceNode<C> {
    generation: u64,
    pub(crate) kind: SurfaceNodeKind<C>,
    parent: Option<SurfaceNodeId>,
    pub(crate) children: Vec<SurfaceNodeId>,
}

/// Retained logical tree for one mounted surface.
///
/// Replaying wire batches into [`SurfaceTree`] executes the `WriteMutations` stack machine against
/// an arena of surface-local nodes so that [`SurfaceTree::render`] can project the subtree into a
/// host `VirtualDom` while translating host events back to the guest's surface-local `ElementId`s.
#[derive(Clone, Debug)]
pub struct SurfaceTree<C = ()> {
    nodes: Vec<Option<SurfaceNode<C>>>,
    vacant_slots: Vec<usize>,
    next_generation: u64,
    stack: Vec<StackEntry>,
    element_to_node: Vec<Option<SurfaceNodeId>>,
    pub(crate) revision: u64,
    retained_bytes: usize,
    /// The sanitized stylesheet of this mount (empty when the guest sent none). Bounded by the
    /// per-string limit at ingress and its length is part of `retained_bytes`.
    pub(crate) stylesheet: String,
    /// Distinct `data-*` names this surface has used, bounded by [`Self::MAX_DATA_ATTRIBUTE_NAMES`].
    /// Kept across `clear` so a surface cannot reset its budget by resetting its tree.
    data_attribute_names: std::collections::BTreeSet<&'static str>,
    /// Distinct custom element names this surface has used, bounded by
    /// [`Self::MAX_CUSTOM_ELEMENT_NAMES`]. Kept across `clear` for the same reason.
    custom_element_names: std::collections::BTreeSet<&'static str>,
    failure: Option<PresentationError>,
    /// Guest element ids whose element left the tree (removed, replaced, its id taken by another
    /// node, or the tree cleared) since the last [`Self::take_retired_elements`]. A set, so it
    /// is bounded by the element id space whether or not anyone drains it.
    retired_elements: BTreeSet<NodeId>,
}

impl<C: Clone> Default for SurfaceTree<C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<C: PartialEq> PartialEq for SurfaceTree<C> {
    fn eq(&self, other: &Self) -> bool {
        self.revision == other.revision
            && self.nodes == other.nodes
            && self.stylesheet == other.stylesheet
            && self.failure == other.failure
    }
}

impl<C: Clone> SurfaceTree<C> {
    /// The guest's sanitized stylesheet, empty when it set none. The host that mounts the
    /// projection delivers it (a sheet adopted by the mount's shadow root, or a light-DOM
    /// `<style>` where the renderer has no shadow roots).
    pub fn stylesheet(&self) -> &str {
        &self.stylesheet
    }

    // A batch is one render's edits. The wire has no templates, so a subtree costs one edit per
    // element, attribute, push and pop, and each edit is charged its in-memory size on top of
    // its strings: CodeView's first window over five files is ~2,900 edits and ~266 KB. These
    // bound what one hostile batch can make the host hold, with room for a heavy view.
    pub const MAX_BATCH_MUTATIONS: usize = 16 * 1024;
    pub const MAX_BATCH_BYTES: usize = 1024 * 1024;
    pub const MAX_STRING_BYTES: usize = 64 * 1024;
    pub const MAX_NODE_SLOTS: usize = 8192;
    pub const MAX_ELEMENT_ID: NodeId = 8191;
    pub const MAX_STACK_DEPTH: usize = 256;
    pub const MAX_TREE_DEPTH: usize = 64;
    pub const MAX_RETAINED_BYTES: usize = 1024 * 1024;
    pub const MAX_ATTRIBUTES_PER_NODE: usize = 64;
    pub const MAX_LISTENERS_PER_NODE: usize = 32;
    pub const MAX_BATCH_WORK: usize = 512 * 1024;
    pub const MAX_DATA_ATTRIBUTE_NAMES: usize = 512;
    pub const MAX_CUSTOM_ELEMENT_NAMES: usize = 64;

    pub fn new() -> Self {
        Self {
            nodes: vec![Some(SurfaceNode {
                generation: 0,
                kind: SurfaceNodeKind::Root,
                parent: None,
                children: Vec::new(),
            })],
            vacant_slots: Vec::new(),
            next_generation: 1,
            stack: vec![StackEntry {
                node: SurfaceNodeId::ROOT,
                element_id: Some(ElementId::ROOT),
            }],
            element_to_node: vec![Some(SurfaceNodeId::ROOT)],
            revision: 0,
            retained_bytes: 0,
            stylesheet: String::new(),
            data_attribute_names: std::collections::BTreeSet::new(),
            custom_element_names: std::collections::BTreeSet::new(),
            failure: None,
            retired_elements: BTreeSet::new(),
        }
    }

    pub fn apply(&mut self, batch: &[Mutation<C>]) -> Result<u64, PresentationError> {
        if self.failure.is_some() {
            return Err(PresentationError::Revoked);
        }
        let result = self.apply_batch(batch);
        if let Err(error) = &result {
            self.clear();
            self.failure = Some(error.clone());
        }
        result
    }

    fn apply_batch(&mut self, batch: &[Mutation<C>]) -> Result<u64, PresentationError> {
        if batch.len() > Self::MAX_BATCH_MUTATIONS {
            return Err(PresentationError::Unsupported(
                "batch mutation limit".into(),
            ));
        }
        if self.stack.len() != 1 || self.top().node != SurfaceNodeId::ROOT {
            return Err(PresentationError::InvalidBatch(
                "unbalanced initial stack".into(),
            ));
        }
        let revision = self
            .revision
            .checked_add(1)
            .ok_or_else(|| PresentationError::Unsupported("surface revision limit".into()))?;
        let mut bytes = 0;
        let mut work = 0;
        for mutation in batch {
            self.validate_mutation(mutation, &mut bytes, &mut work)?;
            match mutation {
                Mutation::MountComponent(reference) => {
                    let node = self.alloc_node(SurfaceNodeKind::Component(reference.clone()));
                    self.stack.push(StackEntry {
                        node,
                        element_id: None,
                    });
                }
                Mutation::SetStyleSheet(sheet) => {
                    let sanitized = sanitize_stylesheet(sheet);
                    self.retained_bytes =
                        self.retained_bytes - self.stylesheet.len() + sanitized.len();
                    self.stylesheet = sanitized;
                }
                _ => replay(std::slice::from_ref(mutation), self)?,
            }
            // Only edits that can drop a subtree can invalidate another stack entry.
            // Scanning after every edit makes building a wide row window quadratic.
            if matches!(
                mutation,
                Mutation::Remove | Mutation::ReplaceWith(_) | Mutation::SetText(_)
            ) {
                Self::charge_work(&mut work, self.stack.len())?;
                if self
                    .stack
                    .iter()
                    .any(|entry| self.live_node(entry.node).is_none())
                {
                    return Err(PresentationError::InvalidBatch(
                        "removed node remains on stack".into(),
                    ));
                }
            }
        }
        if self.stack.len() != 1 || self.top().node != SurfaceNodeId::ROOT {
            return Err(PresentationError::InvalidBatch(
                "unbalanced final stack".into(),
            ));
        }
        self.revision = revision;
        Ok(revision)
    }

    pub fn error(&self) -> Option<&PresentationError> {
        self.failure.as_ref()
    }

    pub fn clear(&mut self) {
        let revision = self.revision.saturating_add(1);
        let failure = self.failure.take();
        let next_generation = self.next_generation;
        let mut retired = std::mem::take(&mut self.retired_elements);
        retired.extend(
            self.nodes
                .iter()
                .flatten()
                .filter_map(|node| match &node.kind {
                    SurfaceNodeKind::Element { element_id, .. } => *element_id,
                    _ => None,
                })
                .map(|id| NodeId::try_from(id.raw()).expect("element id fits NodeId")),
        );
        let data_attribute_names = std::mem::take(&mut self.data_attribute_names);
        let custom_element_names = std::mem::take(&mut self.custom_element_names);
        *self = Self::new();
        self.custom_element_names = custom_element_names;
        self.retired_elements = retired;
        self.data_attribute_names = data_attribute_names;
        self.revision = revision;
        self.next_generation = next_generation;
        self.failure = failure;
    }

    /// The guest element ids that left the tree since the last call. A renderer that keeps
    /// per-element state (host handles, mounted flags) drops it for these: Dioxus recycles element
    /// ids, so an entry kept past its element would later address a different or detached node.
    pub fn take_retired_elements(&mut self) -> BTreeSet<NodeId> {
        std::mem::take(&mut self.retired_elements)
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// Input must match the projected revision. Resize and intersection observers
    /// deliver a group of measurements, though: the first can commit edits before
    /// the rest arrive, and an unchanged size or intersection won't be reported
    /// again. Keep the original measurement revision, but only for a continuously
    /// registered listener on the same, still attached element.
    pub fn accepts_event(&self, event: &crate::Event) -> bool {
        if event.revision == self.revision {
            return true;
        }
        if event.revision > self.revision || !matches!(event.name.as_str(), "resize" | "visible") {
            return false;
        }
        let index = event.element as usize;
        let Some(mut id) = self.element_to_node.get(index).copied().flatten() else {
            return false;
        };
        let Some(SurfaceNodeKind::Element {
            element_id: Some(element),
            listeners,
            ..
        }) = self.live_node(id).map(|node| &node.kind)
        else {
            return false;
        };
        if element.raw() != index
            || listeners
                .get(&event.name)
                .is_none_or(|since| *since > event.revision)
        {
            return false;
        }
        while let Some(parent) = self.node(id).parent {
            id = parent;
        }
        id == SurfaceNodeId::ROOT
    }

    pub fn is_empty(&self) -> bool {
        self.node(SurfaceNodeId::ROOT).children.is_empty()
    }

    pub fn text_content(&self) -> String {
        text_of(self, SurfaceNodeId::ROOT)
    }

    pub fn listener_id(&self, tag: &str, event: &str) -> Option<ElementId> {
        fn resolve<C: Clone>(
            tree: &SurfaceTree<C>,
            id: SurfaceNodeId,
            tag: &str,
            event: &str,
        ) -> Option<ElementId> {
            let node = tree.node(id);
            if let SurfaceNodeKind::Element {
                tag: node_tag,
                listeners,
                element_id: Some(element_id),
                ..
            } = &node.kind
                && node_tag == tag
                && listeners.contains_key(event)
            {
                return Some(*element_id);
            }
            node.children
                .iter()
                .find_map(|&child| resolve(tree, child, tag, event))
        }

        resolve(self, SurfaceNodeId::ROOT, tag, event)
    }

    /// Replaces the text of each of `children` that is a text node with its sanitized stylesheet,
    /// when `parent` is a `<style>` element. The browser (or Blitz) reads a `<style>` element's
    /// text as a stylesheet, which is the same fetch path (`url()`, `@import`, `@font-face`) as
    /// `SetStyleSheet`, so it passes through the same sanitizer; the retained tree then never
    /// holds style text the renderer could fetch through. Text reaches a style element by being
    /// created and attached, by `SetText`, or by being moved under it, and every one of those
    /// calls this with the nodes that just arrived. Sanitized text is a sequence of complete
    /// rules, so sibling text nodes cannot join into a rule the sanitizer never saw.
    fn sanitize_style_text(&mut self, parent: SurfaceNodeId, children: &[SurfaceNodeId]) {
        if !matches!(
            &self.node(parent).kind,
            SurfaceNodeKind::Element { tag, namespace: None, .. } if tag == "style"
        ) {
            return;
        }
        for &child in children {
            let retained = &mut self.retained_bytes;
            let SurfaceNodeKind::Text(text) = &mut self
                .nodes
                .get_mut(child.0)
                .and_then(Option::as_mut)
                .filter(|node| node.generation == child.1)
                .unwrap_or_else(|| panic!("surface node {child:?} does not exist"))
                .kind
            else {
                continue;
            };
            let sanitized = sanitize_stylesheet(text);
            *retained = *retained - text.len() + sanitized.len();
            *text = sanitized;
        }
    }

    fn alloc_node(&mut self, kind: SurfaceNodeKind<C>) -> SurfaceNodeId {
        let index = self.vacant_slots.pop().unwrap_or(self.nodes.len());
        let id = SurfaceNodeId(index, self.next_generation);
        self.next_generation = self
            .next_generation
            .checked_add(1)
            .expect("validated node generation");
        self.retained_bytes += Self::kind_bytes(&kind);
        let node = Some(SurfaceNode {
            generation: id.1,
            kind,
            parent: None,
            children: Vec::new(),
        });
        if index == self.nodes.len() {
            self.nodes.push(node);
        } else {
            self.nodes[index] = node;
        }
        id
    }

    fn live_node(&self, id: SurfaceNodeId) -> Option<&SurfaceNode<C>> {
        self.nodes
            .get(id.0)
            .and_then(Option::as_ref)
            .filter(|node| node.generation == id.1)
    }

    pub(crate) fn node(&self, id: SurfaceNodeId) -> &SurfaceNode<C> {
        self.live_node(id)
            .unwrap_or_else(|| panic!("surface node {id:?} does not exist"))
    }

    fn node_mut(&mut self, id: SurfaceNodeId) -> &mut SurfaceNode<C> {
        self.nodes
            .get_mut(id.0)
            .and_then(Option::as_mut)
            .filter(|node| node.generation == id.1)
            .unwrap_or_else(|| panic!("surface node {id:?} does not exist"))
    }

    fn lookup(&self, id: ElementId) -> SurfaceNodeId {
        self.element_to_node
            .get(id.raw())
            .copied()
            .flatten()
            .unwrap_or_else(|| panic!("surface asked for unknown ElementId {}", id.raw()))
    }

    fn set_mapping(&mut self, id: ElementId, node: SurfaceNodeId) {
        let index = id.raw();
        if self.element_to_node.len() <= index {
            self.element_to_node.resize(index + 1, None);
        }
        if let Some(previous) = self.element_to_node[index]
            && previous != node
            && let Some(SurfaceNode {
                kind: SurfaceNodeKind::Element { element_id, .. },
                generation,
                ..
            }) = self.nodes.get_mut(previous.0).and_then(Option::as_mut)
            && *generation == previous.1
            && *element_id == Some(id)
        {
            *element_id = None;
            self.retired_elements
                .insert(NodeId::try_from(id.raw()).expect("element id fits NodeId"));
        }
        self.element_to_node[index] = Some(node);
        let revision = self.revision + 1;
        if let SurfaceNodeKind::Element {
            element_id,
            listeners,
            ..
        } = &mut self.node_mut(node).kind
            && *element_id != Some(id)
        {
            // A node can be remapped without being recreated. No observation from
            // its previous binding may follow the id, even if it is mapped back.
            *element_id = Some(id);
            for since in listeners.values_mut() {
                *since = revision;
            }
        }
    }

    fn top(&self) -> StackEntry {
        *self.stack.last().expect("surface stack unexpectedly empty")
    }

    fn pop_entry(&mut self) -> StackEntry {
        self.stack.pop().expect("surface stack unexpectedly empty")
    }

    fn pop_nodes(&mut self, m: usize) -> Vec<SurfaceNodeId> {
        let split = self.stack.len() - m;
        self.stack
            .split_off(split)
            .into_iter()
            .map(|entry| entry.node)
            .collect()
    }

    fn detach_from_parent(&mut self, child: SurfaceNodeId) {
        if let Some(parent) = self.node_mut(child).parent.take()
            && let Some(parent_node) = self
                .nodes
                .get_mut(parent.0)
                .and_then(Option::as_mut)
                .filter(|node| node.generation == parent.1)
        {
            parent_node.children.retain(|&existing| existing != child);
        }
    }

    fn drop_subtree(&mut self, root: SurfaceNodeId) {
        let Some(slot) = self
            .nodes
            .get_mut(root.0)
            .filter(|slot| slot.as_ref().is_some_and(|node| node.generation == root.1))
        else {
            return;
        };
        let node = slot.take().unwrap();
        self.retained_bytes -= Self::kind_bytes(&node.kind);
        if let SurfaceNodeKind::Element {
            element_id: Some(id),
            ..
        } = node.kind
            && let Some(slot) = self.element_to_node.get_mut(id.raw())
            && *slot == Some(root)
        {
            *slot = None;
            self.retired_elements
                .insert(NodeId::try_from(id.raw()).expect("element id fits NodeId"));
        }
        for child in node.children {
            self.drop_subtree(child);
        }
        self.vacant_slots.push(root.0);
    }

    fn deep_clone(&mut self, source: SurfaceNodeId) -> SurfaceNodeId {
        let (kind, children) = {
            let node = self.node(source);
            let kind = match &node.kind {
                SurfaceNodeKind::Root => panic!("cannot clone surface root"),
                SurfaceNodeKind::Element {
                    tag,
                    namespace,
                    attributes,
                    ..
                } => SurfaceNodeKind::Element {
                    tag: tag.clone(),
                    namespace: namespace.clone(),
                    attributes: attributes.clone(),
                    listeners: BTreeMap::new(),
                    element_id: None,
                },
                SurfaceNodeKind::Text(text) => SurfaceNodeKind::Text(text.clone()),
                SurfaceNodeKind::Component(reference) => {
                    SurfaceNodeKind::Component(reference.clone())
                }
            };
            (kind, node.children.clone())
        };
        let cloned = self.alloc_node(kind);
        let cloned_children: Vec<SurfaceNodeId> =
            children.into_iter().map(|c| self.deep_clone(c)).collect();
        for &child in &cloned_children {
            self.node_mut(child).parent = Some(cloned);
        }
        self.node_mut(cloned).children = cloned_children;
        cloned
    }
}

fn text_of<C: Clone>(tree: &SurfaceTree<C>, root: SurfaceNodeId) -> String {
    fn collect<C: Clone>(tree: &SurfaceTree<C>, id: SurfaceNodeId, out: &mut String) {
        let node = tree.node(id);
        if let SurfaceNodeKind::Text(text) = &node.kind {
            out.push_str(text);
        }
        for &child in &node.children {
            collect(tree, child, out);
        }
    }

    let mut out = String::new();
    collect(tree, root, &mut out);
    out
}

/// Every element listening for `event` that a person would call `name`: by its
/// `aria-label`, or by its text when it has none. In document order.
pub fn listeners_named<C: Clone>(
    tree: &SurfaceTree<C>,
    name: &str,
    event: &str,
) -> Vec<ElementId> {
    let mut found = Vec::new();
    let mut pending = vec![SurfaceNodeId::ROOT];
    while let Some(id) = pending.pop() {
        let node = tree.node(id);
        pending.extend(node.children.iter().rev());
        let SurfaceNodeKind::Element {
            attributes,
            listeners,
            element_id: Some(element),
            ..
        } = &node.kind
        else {
            continue;
        };
        if !listeners.contains_key(event) {
            continue;
        }
        let called = match attributes.get(&("aria-label".to_owned(), None)) {
            Some(AttributeValue::Text(label)) => label.clone(),
            _ => text_of(tree, id),
        };
        if called == name {
            found.push(*element);
        }
    }
    found
}

mod outline;
mod validate;
mod write;

#[cfg(test)]
mod tests;
