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
        ["Press ", "Edit", " to change it; ", "Save", " writes it"]
    );
    let Node::Element { children: pair, .. } = &children[1] else {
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
