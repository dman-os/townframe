//! The deck's HTML as this micro reads it, parsed by html5ever (the parser browsers and Blitz
//! share, so a deck means here what it means there) into the subset a deck uses: elements with
//! a `class` and text. The renderer turns the parsed nodes into Dioxus elements so the host's
//! DOM and CSS engine lay them out. Content carries no scripts or handlers, and nothing a deck
//! can say reaches the host beyond an element name, a class and text.

use dioxus::prelude::*;
use html5ever::tendril::TendrilSink;
use markup5ever_rcdom::Handle;
use markup5ever_rcdom::NodeData;
use markup5ever_rcdom::RcDom;

/// One node of the deck's HTML.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Node {
    Element {
        tag: String,
        class: Option<String>,
        children: Vec<Node>,
    },
    Text(String),
}

/// A deck: its CSS and its slides, each a list of nodes.
#[derive(Debug, Clone, PartialEq, Default)]
pub(super) struct Deck {
    pub style: String,
    pub slides: Vec<Vec<Node>>,
}

/// Parses `html` into a deck. Every top-level `<section>` is one slide, kept as the section
/// element itself with its class, so the deck's CSS selects against it as written; whatever
/// else sits at the top level outside a `<style>` is ignored. A document with no `<section>` is
/// one slide of its loose elements. The deck's CSS is the text of its first `<style>`.
pub(super) fn parse(html: &str) -> Deck {
    // A fragment in a `div` context: nothing is moved into a synthesized head or body, so the
    // deck's sections are the fragment's own children.
    let dom = html5ever::parse_fragment(
        RcDom::default(),
        html5ever::ParseOpts::default(),
        markup5ever::QualName::new(
            None,
            markup5ever::ns!(html),
            markup5ever::local_name!("div"),
        ),
        vec![],
        false,
    )
    .from_utf8()
    .one(html.as_bytes());
    let top = dom.document.children.borrow();
    let [root] = top.as_slice() else {
        return Deck::default();
    };
    let mut deck = Deck::default();
    let mut loose = Vec::new();
    for child in root.children.borrow().iter() {
        let NodeData::Element { name, .. } = &child.data else {
            continue;
        };
        if &*name.local == "style" {
            if deck.style.is_empty() {
                deck.style = text_of(child).trim().to_owned();
            }
            continue;
        }
        let Some(node) = read(child, false) else {
            continue;
        };
        if node.tag() == "section" {
            deck.slides.push(vec![node]);
        } else {
            loose.push(node);
        }
    }
    if deck.slides.is_empty() {
        deck.slides.push(loose);
    }
    deck
}

/// `node` as this micro reads it: an element with its class and its children, or text with
/// runs of whitespace folded — except inside `<pre>`, where whitespace is content. Comments
/// and blank text outside `<pre>` are nothing.
fn read(node: &Handle, pre: bool) -> Option<Node> {
    match &node.data {
        NodeData::Element { name, attrs, .. } => {
            let tag = name.local.to_string();
            let class = attrs
                .borrow()
                .iter()
                .find(|attr| &*attr.name.local == "class")
                .map(|attr| collapse(&attr.value).trim().to_owned())
                .filter(|class| !class.is_empty());
            let preserve = pre || tag == "pre";
            let read_children: Vec<Node> = node
                .children
                .borrow()
                .iter()
                .filter_map(|child| read(child, preserve))
                .collect();
            // Outside `<pre>`, a whitespace-only run matters only between inline content: it is
            // the space between `<strong>A</strong> <strong>B</strong>`, whereas indentation
            // between block children or flex items is not rendered. Keeping every such run would
            // turn source formatting into flex items on hosts that lay out text nodes directly.
            let children = if preserve {
                read_children
            } else {
                retain_inline_whitespace(read_children, &tag)
            };
            Some(Node::Element {
                tag,
                class,
                children,
            })
        }
        NodeData::Text { contents } => {
            let text = if pre {
                contents.borrow().to_string()
            } else {
                collapse(&contents.borrow())
            };
            (!text.is_empty() || pre).then_some(Node::Text(text))
        }
        _ => None,
    }
}

/// Whether `tag` is phrasing content that shares a line with its siblings.
fn inline_tag(tag: &str) -> bool {
    matches!(
        tag,
        "span" | "strong" | "em" | "b" | "i" | "u" | "small" | "code" | "br"
    )
}

/// Drops whitespace-only text children that are not between inline content. `parent` itself
/// being inline keeps them, and so does inline or text content on both sides. A run beside a
/// block sibling is indentation, not a space the flow renders.
fn retain_inline_whitespace(children: Vec<Node>, parent: &str) -> Vec<Node> {
    if inline_tag(parent) {
        return children;
    }
    let inline_sibling = |node: &Node| match node {
        Node::Element { tag, .. } => inline_tag(tag),
        Node::Text(text) => !text.chars().all(char::is_whitespace),
    };
    let keep: Vec<bool> = children
        .iter()
        .enumerate()
        .map(|(index, node)| match node {
            Node::Text(text) if text.chars().all(char::is_whitespace) => {
                let before = index
                    .checked_sub(1)
                    .and_then(|prev| children.get(prev))
                    .is_some_and(inline_sibling);
                before && children.get(index + 1).is_some_and(inline_sibling)
            }
            _ => true,
        })
        .collect();
    children
        .into_iter()
        .zip(keep)
        .filter_map(|(node, keep)| keep.then_some(node))
        .collect()
}

/// All the text under `node`, joined: a `<style>`'s CSS.
fn text_of(node: &Handle) -> String {
    match &node.data {
        NodeData::Text { contents } => contents.borrow().to_string(),
        NodeData::Element { .. } => node.children.borrow().iter().map(text_of).collect(),
        _ => String::new(),
    }
}

impl Node {
    /// The element's tag name, lowercased as html5ever reports it.
    pub(super) fn tag(&self) -> &str {
        match self {
            Node::Element { tag, .. } => tag,
            Node::Text(_) => "",
        }
    }
}

/// Text with runs of whitespace folded to one space. A run at either edge stays one space: it
/// is the space between this text and an inline element beside it (`Press <strong>Edit</strong>`).
fn collapse(text: &str) -> String {
    let mut out = String::new();
    let mut space = false;
    for ch in text.chars() {
        if ch.is_whitespace() {
            space = true;
        } else {
            if space {
                out.push(' ');
            }
            out.push(ch);
            space = false;
        }
    }
    if space {
        out.push(' ');
    }
    out
}

/// The elements a deck may name; anything else renders as a `div` that keeps its class.
const TAGS: &[&str] = &[
    "section",
    "article",
    "aside",
    "header",
    "footer",
    "div",
    "span",
    "p",
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "ul",
    "ol",
    "li",
    "pre",
    "code",
    "em",
    "strong",
    "b",
    "i",
    "u",
    "small",
    "br",
    "hr",
    "blockquote",
    "table",
    "thead",
    "tbody",
    "tr",
    "th",
    "td",
    "figure",
    "figcaption",
];

/// Renders `node` as an element of the same name when the deck may name it, in order.
pub(super) fn render(node: &Node, index: usize) -> Element {
    match node {
        Node::Text(text) => rsx! { {text.to_owned()} },
        Node::Element {
            tag,
            class,
            children,
        } => {
            let tag = if TAGS.contains(&tag.as_str()) {
                tag.as_str()
            } else {
                "div"
            };
            let class = class.clone().unwrap_or_default();
            let rendered = render_all(children);
            match tag {
                "section" => rsx! { section { key: "{index}", class, {rendered.into_iter()} } },
                "article" => rsx! { article { key: "{index}", class, {rendered.into_iter()} } },
                "aside" => rsx! { aside { key: "{index}", class, {rendered.into_iter()} } },
                "header" => rsx! { header { key: "{index}", class, {rendered.into_iter()} } },
                "footer" => rsx! { footer { key: "{index}", class, {rendered.into_iter()} } },
                "div" => rsx! { div { key: "{index}", class, {rendered.into_iter()} } },
                "span" => rsx! { span { key: "{index}", class, {rendered.into_iter()} } },
                "p" => rsx! { p { key: "{index}", class, {rendered.into_iter()} } },
                "h1" => rsx! { h1 { key: "{index}", class, {rendered.into_iter()} } },
                "h2" => rsx! { h2 { key: "{index}", class, {rendered.into_iter()} } },
                "h3" => rsx! { h3 { key: "{index}", class, {rendered.into_iter()} } },
                "h4" => rsx! { h4 { key: "{index}", class, {rendered.into_iter()} } },
                "h5" => rsx! { h5 { key: "{index}", class, {rendered.into_iter()} } },
                "h6" => rsx! { h6 { key: "{index}", class, {rendered.into_iter()} } },
                "ul" => rsx! { ul { key: "{index}", class, {rendered.into_iter()} } },
                "ol" => rsx! { ol { key: "{index}", class, {rendered.into_iter()} } },
                "li" => rsx! { li { key: "{index}", class, {rendered.into_iter()} } },
                "pre" => rsx! { pre { key: "{index}", class, {rendered.into_iter()} } },
                "code" => rsx! { code { key: "{index}", class, {rendered.into_iter()} } },
                "em" => rsx! { em { key: "{index}", class, {rendered.into_iter()} } },
                "strong" => rsx! { strong { key: "{index}", class, {rendered.into_iter()} } },
                "b" => rsx! { b { key: "{index}", class, {rendered.into_iter()} } },
                "i" => rsx! { i { key: "{index}", class, {rendered.into_iter()} } },
                "u" => rsx! { u { key: "{index}", class, {rendered.into_iter()} } },
                "small" => rsx! { small { key: "{index}", class, {rendered.into_iter()} } },
                "blockquote" => {
                    rsx! { blockquote { key: "{index}", class, {rendered.into_iter()} } }
                }
                "table" => rsx! { table { key: "{index}", class, {rendered.into_iter()} } },
                "thead" => rsx! { thead { key: "{index}", class, {rendered.into_iter()} } },
                "tbody" => rsx! { tbody { key: "{index}", class, {rendered.into_iter()} } },
                "tr" => rsx! { tr { key: "{index}", class, {rendered.into_iter()} } },
                "th" => rsx! { th { key: "{index}", class, {rendered.into_iter()} } },
                "td" => rsx! { td { key: "{index}", class, {rendered.into_iter()} } },
                "figure" => rsx! { figure { key: "{index}", class, {rendered.into_iter()} } },
                "figcaption" => {
                    rsx! { figcaption { key: "{index}", class, {rendered.into_iter()} } }
                }
                "br" => rsx! { br { key: "{index}", class, {rendered.into_iter()} } },
                "hr" => rsx! { hr { key: "{index}", class } },
                _ => rsx! { div { key: "{index}", class, {rendered.into_iter()} } },
            }
        }
    }
}

/// Renders a slide's nodes in order.
pub(super) fn render_all(nodes: &[Node]) -> Vec<Element> {
    nodes
        .iter()
        .enumerate()
        .map(|(index, node)| render(node, index))
        .collect()
}

#[cfg(test)]
#[path = "markup_tests.rs"]
mod tests;
