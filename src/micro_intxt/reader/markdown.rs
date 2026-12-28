//! Safe Markdown rendering for intxt messages and descriptions.
//!
//! Parses Markdown into a small block/inline tree and renders only tags admitted by `clay_surface`.
//! Authored links (`[label](target)`) are never emitted as clickable `<a>` anchors: the label is
//! shown inline as inert text and the exact target is listed under the message as authored text.
//! Images and raw HTML are rendered as plain text, never loaded or injected.

use clay_dioxus_kit::Separator;
use dioxus::prelude::*;
use pulldown_cmark::CodeBlockKind;
use pulldown_cmark::Event as MdEvent;
use pulldown_cmark::HeadingLevel;
use pulldown_cmark::Options;
use pulldown_cmark::Parser;
use pulldown_cmark::Tag;
use pulldown_cmark::TagEnd;

use crate::reader_state::AuthoredLink;

/// Parsed Markdown blocks and every authored link found inside them, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ParsedMarkdown {
    pub(super) blocks: Vec<Block>,
    pub(super) links: Vec<AuthoredLink>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Block {
    Heading {
        level: u8,
        inlines: Vec<Inline>,
    },
    Paragraph(Vec<Inline>),
    Quote(Vec<Block>),
    List {
        ordered_start: Option<u64>,
        items: Vec<Vec<Block>>,
    },
    Code {
        language: Option<String>,
        text: String,
    },
    Table {
        headers: Vec<Vec<Inline>>,
        rows: Vec<Vec<Vec<Inline>>>,
    },
    Rule,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Inline {
    Text(String),
    Code(String),
    Strong(Vec<Inline>),
    Emphasis(Vec<Inline>),
    Strikethrough(Vec<Inline>),
    AuthoredLink(Vec<Inline>),
    LineBreak,
}

/// Frames open while walking `pulldown_cmark` events.
enum Frame {
    Root(Vec<Block>),
    Heading {
        level: u8,
        inlines: Vec<Inline>,
    },
    Paragraph(Vec<Inline>),
    BlockQuote(Vec<Block>),
    List {
        ordered_start: Option<u64>,
        items: Vec<Vec<Block>>,
    },
    Item(Vec<Block>),
    CodeBlock {
        language: Option<String>,
        text: String,
    },
    Table {
        headers: Vec<Vec<Inline>>,
        rows: Vec<Vec<Vec<Inline>>>,
    },
    TableHead(Vec<Vec<Inline>>),
    TableRow(Vec<Vec<Inline>>),
    TableCell(Vec<Inline>),
    Strong(Vec<Inline>),
    Emphasis(Vec<Inline>),
    Strikethrough(Vec<Inline>),
    Link {
        target: String,
        inlines: Vec<Inline>,
    },
    Image {
        inlines: Vec<Inline>,
    },
}

pub(super) fn parse(source: &str) -> ParsedMarkdown {
    let options =
        Options::ENABLE_STRIKETHROUGH | Options::ENABLE_TABLES | Options::ENABLE_TASKLISTS;
    let mut stack = vec![Frame::Root(Vec::new())];
    let mut links = Vec::new();
    for event in Parser::new_ext(source, options) {
        match event {
            MdEvent::Start(tag) => start_tag(&mut stack, tag),
            MdEvent::End(end) => end_tag(&mut stack, end, &mut links),
            MdEvent::Text(text) | MdEvent::Html(text) | MdEvent::InlineHtml(text) => {
                push_text(&mut stack, text.as_ref());
            }
            MdEvent::Code(code) => push_inline(&mut stack, Inline::Code(code.into_string())),
            MdEvent::SoftBreak => push_text(&mut stack, " "),
            MdEvent::HardBreak => push_inline(&mut stack, Inline::LineBreak),
            MdEvent::Rule => push_block(&mut stack, Block::Rule),
            MdEvent::TaskListMarker(checked) => {
                push_text(&mut stack, if checked { "[x] " } else { "[ ] " });
            }
            MdEvent::FootnoteReference(name) => push_text(&mut stack, &format!("[{name}]")),
            MdEvent::InlineMath(math) | MdEvent::DisplayMath(math) => {
                push_inline(&mut stack, Inline::Code(math.into_string()));
            }
        }
    }
    while stack.len() > 1 {
        let Some(frame) = stack.pop() else {
            break;
        };
        finish_frame(&mut stack, frame, &mut links);
    }
    let blocks = match stack.pop() {
        Some(Frame::Root(blocks)) => blocks,
        _ => Vec::new(),
    };
    ParsedMarkdown { blocks, links }
}

fn start_tag(stack: &mut Vec<Frame>, tag: Tag<'_>) {
    match tag {
        Tag::Heading { level, .. } => stack.push(Frame::Heading {
            level: heading_level(level),
            inlines: Vec::new(),
        }),
        Tag::Paragraph => stack.push(Frame::Paragraph(Vec::new())),
        Tag::BlockQuote(_) => stack.push(Frame::BlockQuote(Vec::new())),
        Tag::List(ordered_start) => stack.push(Frame::List {
            ordered_start,
            items: Vec::new(),
        }),
        Tag::Item => stack.push(Frame::Item(Vec::new())),
        Tag::CodeBlock(kind) => {
            let language = match kind {
                CodeBlockKind::Fenced(info) => info
                    .split_whitespace()
                    .next()
                    .filter(|lang| !lang.is_empty())
                    .map(str::to_owned),
                CodeBlockKind::Indented => None,
            };
            stack.push(Frame::CodeBlock {
                language,
                text: String::new(),
            });
        }
        Tag::Table(_) => stack.push(Frame::Table {
            headers: Vec::new(),
            rows: Vec::new(),
        }),
        Tag::TableHead => stack.push(Frame::TableHead(Vec::new())),
        Tag::TableRow => stack.push(Frame::TableRow(Vec::new())),
        Tag::TableCell => stack.push(Frame::TableCell(Vec::new())),
        Tag::Strong => stack.push(Frame::Strong(Vec::new())),
        Tag::Emphasis => stack.push(Frame::Emphasis(Vec::new())),
        Tag::Strikethrough => stack.push(Frame::Strikethrough(Vec::new())),
        Tag::Link { dest_url, .. } => stack.push(Frame::Link {
            target: dest_url.into_string(),
            inlines: Vec::new(),
        }),
        Tag::Image { .. } => stack.push(Frame::Image {
            inlines: Vec::new(),
        }),
        Tag::HtmlBlock
        | Tag::FootnoteDefinition(_)
        | Tag::MetadataBlock(_)
        | Tag::DefinitionList
        | Tag::DefinitionListTitle
        | Tag::DefinitionListDefinition
        | Tag::Superscript
        | Tag::Subscript => {}
    }
}

fn end_tag(stack: &mut Vec<Frame>, end: TagEnd, links: &mut Vec<AuthoredLink>) {
    let closes_frame = matches!(
        end,
        TagEnd::Heading(_)
            | TagEnd::Paragraph
            | TagEnd::BlockQuote(_)
            | TagEnd::List(_)
            | TagEnd::Item
            | TagEnd::CodeBlock
            | TagEnd::Table
            | TagEnd::TableHead
            | TagEnd::TableRow
            | TagEnd::TableCell
            | TagEnd::Strong
            | TagEnd::Emphasis
            | TagEnd::Strikethrough
            | TagEnd::Link
            | TagEnd::Image
    );
    if !closes_frame || stack.len() <= 1 {
        return;
    }
    if let Some(frame) = stack.pop() {
        finish_frame(stack, frame, links);
    }
}

fn finish_frame(stack: &mut [Frame], frame: Frame, links: &mut Vec<AuthoredLink>) {
    match frame {
        Frame::Root(_) => {}
        Frame::Heading { level, inlines } => push_block(stack, Block::Heading { level, inlines }),
        Frame::Paragraph(inlines) => push_block(stack, Block::Paragraph(inlines)),
        Frame::BlockQuote(blocks) => push_block(stack, Block::Quote(blocks)),
        Frame::List {
            ordered_start,
            items,
        } => push_block(
            stack,
            Block::List {
                ordered_start,
                items,
            },
        ),
        Frame::Item(blocks) => {
            if let Some(Frame::List { items, .. }) = stack.last_mut() {
                items.push(blocks);
            } else {
                for block in blocks {
                    push_block(stack, block);
                }
            }
        }
        Frame::CodeBlock { language, text } => {
            push_block(stack, Block::Code { language, text });
        }
        Frame::Table { headers, rows } => push_block(stack, Block::Table { headers, rows }),
        Frame::TableHead(cells) => {
            if let Some(Frame::Table { headers, .. }) = stack.last_mut() {
                *headers = cells;
            }
        }
        Frame::TableRow(cells) => {
            if let Some(Frame::Table { rows, .. }) = stack.last_mut() {
                rows.push(cells);
            }
        }
        Frame::TableCell(inlines) => match stack.last_mut() {
            Some(Frame::TableHead(cells) | Frame::TableRow(cells)) => cells.push(inlines),
            _ => push_block(stack, Block::Paragraph(inlines)),
        },
        Frame::Strong(inlines) => push_inline(stack, Inline::Strong(inlines)),
        Frame::Emphasis(inlines) => push_inline(stack, Inline::Emphasis(inlines)),
        Frame::Strikethrough(inlines) => push_inline(stack, Inline::Strikethrough(inlines)),
        Frame::Link { target, inlines } => {
            let label = plain_text(&inlines);
            if !target.is_empty() {
                links.push(AuthoredLink {
                    label: if label.is_empty() {
                        target.clone()
                    } else {
                        label
                    },
                    target,
                });
            }
            push_inline(stack, Inline::AuthoredLink(inlines));
        }
        Frame::Image { inlines } => {
            let alt = plain_text(&inlines);
            let fallback = if alt.is_empty() {
                "[image]".to_owned()
            } else {
                format!("[image: {alt}]")
            };
            push_inline(stack, Inline::Text(fallback));
        }
    }
}

fn push_block(stack: &mut [Frame], block: Block) {
    if let Some(Frame::Root(blocks) | Frame::BlockQuote(blocks) | Frame::Item(blocks)) =
        stack.last_mut()
    {
        blocks.push(block);
    }
}

fn push_text(stack: &mut [Frame], text: &str) {
    if let Some(Frame::CodeBlock { text: code, .. }) = stack.last_mut() {
        code.push_str(text);
        return;
    }
    push_inline(stack, Inline::Text(text.to_owned()));
}

fn push_inline(stack: &mut [Frame], inline: Inline) {
    match stack.last_mut() {
        Some(
            Frame::Heading { inlines, .. }
            | Frame::Paragraph(inlines)
            | Frame::TableCell(inlines)
            | Frame::Strong(inlines)
            | Frame::Emphasis(inlines)
            | Frame::Strikethrough(inlines)
            | Frame::Link { inlines, .. }
            | Frame::Image { inlines },
        ) => inlines.push(inline),
        Some(Frame::Item(blocks) | Frame::Root(blocks) | Frame::BlockQuote(blocks)) => {
            if let Some(Block::Paragraph(inlines)) = blocks.last_mut() {
                inlines.push(inline);
            } else {
                blocks.push(Block::Paragraph(vec![inline]));
            }
        }
        _ => {}
    }
}

fn heading_level(level: HeadingLevel) -> u8 {
    match level {
        HeadingLevel::H1 => 1,
        HeadingLevel::H2 => 2,
        HeadingLevel::H3 => 3,
        HeadingLevel::H4 => 4,
        HeadingLevel::H5 => 5,
        HeadingLevel::H6 => 6,
    }
}

fn plain_text(inlines: &[Inline]) -> String {
    let mut out = String::new();
    for inline in inlines {
        match inline {
            Inline::Text(text) | Inline::Code(text) => out.push_str(text),
            Inline::Strong(children)
            | Inline::Emphasis(children)
            | Inline::Strikethrough(children)
            | Inline::AuthoredLink(children) => out.push_str(&plain_text(children)),
            Inline::LineBreak => out.push(' '),
        }
    }
    out
}

/// Render parsed Markdown blocks inside `.ct-intxt-prose`.
pub(super) fn render_blocks(blocks: &[Block]) -> Element {
    rsx! {
        div { class: "ct-intxt-prose",
            for block in blocks {
                {render_block(block)}
            }
        }
    }
}

fn render_block(block: &Block) -> Element {
    match block {
        Block::Heading { level, inlines } => match level {
            // Shift headings down inside a card so the page outline stays well-formed.
            1 | 2 => rsx! { h4 { {render_inlines(inlines)} } },
            3 => rsx! { h5 { {render_inlines(inlines)} } },
            _ => rsx! { h6 { {render_inlines(inlines)} } },
        },
        Block::Paragraph(inlines) => rsx! { p { {render_inlines(inlines)} } },
        Block::Quote(children) => rsx! {
            blockquote {
                for child in children {
                    {render_block(child)}
                }
            }
        },
        Block::List {
            ordered_start,
            items,
        } => {
            let rendered = items.iter().map(|item| {
                rsx! {
                    li {
                        for child in item {
                            {render_block(child)}
                        }
                    }
                }
            });
            match ordered_start {
                Some(1) => rsx! { ol { {rendered} } },
                Some(start) => rsx! { ol { start: "{start}", {rendered} } },
                None => rsx! { ul { {rendered} } },
            }
        }
        Block::Code { language, text } => rsx! {
            div { class: "ct-intxt-tight",
                if let Some(lang) = language {
                    small { class: "ct-intxt-kicker", "{lang}" }
                }
                pre { code { "{text}" } }
            }
        },
        Block::Table { headers, rows } => rsx! {
            table {
                if !headers.is_empty() {
                    thead {
                        tr {
                            for cell in headers {
                                th { {render_inlines(cell)} }
                            }
                        }
                    }
                }
                tbody {
                    for row in rows {
                        tr {
                            for cell in row {
                                td { {render_inlines(cell)} }
                            }
                        }
                    }
                }
            }
        },
        Block::Rule => rsx! { Separator { decorative: true } },
    }
}

fn render_inlines(inlines: &[Inline]) -> Element {
    rsx! {
        for inline in inlines {
            {match inline {
                Inline::Text(text) => rsx! { "{text}" },
                Inline::Code(code) => rsx! { code { "{code}" } },
                Inline::Strong(children) => rsx! { strong { {render_inlines(children)} } },
                Inline::Emphasis(children) => rsx! { em { {render_inlines(children)} } },
                Inline::Strikethrough(children) => rsx! { s { {render_inlines(children)} } },
                Inline::AuthoredLink(children) => rsx! {
                    span { class: "ct-intxt-authored-link", {render_inlines(children)} }
                },
                Inline::LineBreak => rsx! { br {} },
            }}
        }
    }
}
