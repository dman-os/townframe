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
mod tests {
    use super::*;

    // A same-tag element inside an element must not close it.
    #[test]
    fn a_same_tag_inside_an_element_does_not_close_it() {
        let deck = parse(
            "<div class=\"row\"><div class=\"card\"><p>a</p></div><div class=\"card\"><p>b</p></div></div>",
        );
        let [row] = deck.slides[0].as_slice() else {
            panic!("one loose slide: {:?}", deck.slides);
        };
        let Node::Element {
            class, children, ..
        } = row
        else {
            panic!("the row is an element: {row:?}");
        };
        assert_eq!(class.as_deref(), Some("row"));
        let tags = children
            .iter()
            .map(|card| match card {
                Node::Element {
                    class, children, ..
                } => (class.as_deref(), children.len()),
                text => panic!("the row holds cards: {text:?}"),
            })
            .collect::<Vec<_>>();
        assert_eq!(tags, [(Some("card"), 1), (Some("card"), 1)]);
    }

    #[test]
    fn the_bundled_deck_parses_into_slides_with_its_style() {
        let deck = parse(super::super::deck::DEFAULT_DECK);
        assert!(deck.style.contains(".slide h1"), "{}", deck.style);
        assert!(deck.slides.len() >= 3, "{} slides", deck.slides.len());
        // Every slide is the author's own section, class and all, with its children intact.
        assert!(deck.slides.iter().all(|slide| matches!(
            slide.as_slice(),
            [Node::Element { tag, class: Some(class), children }]
                if tag == "section" && class.starts_with("slide") && !children.is_empty()
        )));
        let Node::Element {
            class, children, ..
        } = &deck.slides[0][0]
        else {
            unreachable!("checked above");
        };
        assert_eq!(class.as_deref(), Some("slide title"));
        let texts = children
            .iter()
            .filter_map(|node| match node {
                Node::Element { tag, .. } => Some(tag.as_str()),
                Node::Text(_) => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(texts, ["span", "h1", "div", "p", "p"]);
        // The second slide's row holds both cards, both numbered bodies.
        let Node::Element { children, .. } = &deck.slides[1][0] else {
            unreachable!("checked above");
        };
        let Node::Element {
            tag, children: row, ..
        } = &children[2]
        else {
            panic!("a kicker, a heading and a row: {children:?}");
        };
        assert_eq!(tag, "div");
        assert_eq!(row.len(), 2);
        assert!(row.iter().all(|card| matches!(
            card,
            Node::Element { class: Some(class), children, .. }
                if class == "card" && children.len() == 3
        )));
    }

    // Inside `<pre>` whitespace is content: the code block keeps its lines and indentation.
    #[test]
    fn pre_keeps_whitespace() {
        let deck = parse(
            "<section class=\"slide\"><pre><span class=\"t\">&lt;p&gt;</span>\n  hello\n    world</pre></section>",
        );
        let Node::Element { children, .. } = &deck.slides[0][0] else {
            panic!("one section");
        };
        let Node::Element {
            tag, children: pre, ..
        } = &children[0]
        else {
            panic!("a pre: {children:?}");
        };
        assert_eq!(tag, "pre");
        assert!(matches!(
            pre.as_slice(),
            [Node::Element { .. }, Node::Text(text)] if text == "\n  hello\n    world"
        ));
    }

    // Spaces around an inline element are text of their own and must survive; a whitespace-only
    // run between inline siblings is one too, while indentation between blocks is dropped.
    #[test]
    fn inline_spacing_survives() {
        let deck = parse(
            "<section><p>Press <strong>Edit</strong> to change it; <strong>Save</strong> writes it</p>\
             <p><strong>A</strong> <strong>B</strong></p></section>",
        );
        let Node::Element { children, .. } = &deck.slides[0][0] else {
            panic!("one section");
        };
        assert_eq!(children.len(), 2, "whitespace between blocks is dropped");
        let Node::Element {
            children: press, ..
        } = &children[0]
        else {
            panic!("a paragraph");
        };
        assert_eq!(
            press
                .iter()
                .map(|node| match node {
                    Node::Text(text) => text.as_str(),
                    Node::Element { tag, children, .. } => match (tag.as_str(), children.as_slice()) {
                        ("strong", [Node::Text(text)]) => text.as_str(),
                        other => panic!("a strong holding text: {other:?}"),
                    },
                })
                .collect::<Vec<_>>(),
            [
                "Press ",
                "Edit",
                " to change it; ",
                "Save",
                " writes it"
            ]
        );
        let Node::Element {
            children: pair, ..
        } = &children[1]
        else {
            panic!("a paragraph");
        };
        assert!(matches!(
            pair.as_slice(),
            [
                Node::Element { tag: t1, .. },
                Node::Text(space),
                Node::Element { tag: t2, .. }
            ] if t1 == "strong" && t2 == "strong" && space == " "
        ));
    }

    #[test]
    fn sections_are_slides_and_style_is_the_decks() {
        let deck = parse(
            "<!doctype html><!-- a comment --><style>.a{color:red}</style>\
             <section class=\"title\"><h1>Hi &amp; bye</h1> <B>bold</B></section>\
             <section><p>One</p><p>Two</p></section>",
        );
        assert_eq!(deck.style, ".a{color:red}");
        assert_eq!(deck.slides.len(), 2);
        assert_eq!(
            deck.slides[0],
            [Node::Element {
                tag: "section".into(),
                class: Some("title".into()),
                children: vec![
                    Node::Element {
                        tag: "h1".into(),
                        class: None,
                        children: vec![Node::Text("Hi & bye".into())],
                    },
                    // html5ever lowercases tag names.
                    Node::Element {
                        tag: "b".into(),
                        class: None,
                        children: vec![Node::Text("bold".into())],
                    },
                ],
            }]
        );
        let [
            Node::Element {
                tag,
                class,
                children,
            },
        ] = deck.slides[1].as_slice()
        else {
            panic!("the second slide is one section: {:?}", deck.slides[1]);
        };
        assert_eq!((tag.as_str(), class.as_deref()), ("section", None));
        assert_eq!(
            children
                .iter()
                .map(|node| match node {
                    Node::Element { tag, .. } => tag.as_str(),
                    Node::Text(_) => "text",
                })
                .collect::<Vec<_>>(),
            ["p", "p"]
        );
    }

    #[test]
    fn a_document_without_sections_is_one_slide_and_unknown_tags_keep_their_class() {
        let deck = parse("<div class=\"deck\"><Widget class=\"x\"/><br><p>Text</p></div>");
        assert_eq!(deck.slides.len(), 1);
        // html5ever reads `/>` on an unknown element as nothing, so the widget holds the rest.
        assert!(matches!(
            &deck.slides[0][0],
            Node::Element { tag, class: Some(class), children }
                if tag == "div" && class == "deck" && matches!(children.as_slice(), [Node::Element { tag, class: Some(class), children }]
                    if tag == "widget" && class == "x" && children.len() == 2)
        ));
    }
}
