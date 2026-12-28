//! Intent lines: one line in which an agent says, as it works, what it is about to do and why.
//!
//! An agent asked to ([`INSTRUCTION`]) writes them into its ordinary messages, on a line of their
//! own starting `Intent:`. Both recorders move such a line out of the message into a message of
//! its own, of kind [`MessageKind::Intent`], in the place it was written. It opens a section of
//! the turn: what follows, up to the next one, is what the agent did under it.
//!
//! It is a line of text rather than a command or a tool because text is the one thing every
//! harness already delivers in order with the tool calls. Nothing has to be installed where the
//! agent runs, no call waits for permission, and the line is there to read in the session itself.
//! An agent that was never asked writes none, and its session is recorded as it always was.

use big_cabinet_core::datum::Extra;
use intxt_core::work::Message;
use intxt_core::work::MessageKind;
use intxt_core::work::PromptTurn;

/// What asks an agent for intent lines, for its instructions file or its first prompt. It is
/// plain and factual on purpose: a harness that sees urgent text it did not write is right to
/// treat it as an injection.
pub const INSTRUCTION: &str = "\
This session is recorded so that a reviewer can later see why each change was made.

While you work, write an intent line at these moments:
- before you start on a request
- when you change direction, and why
- when you find something you did not expect
- before you check or finish the work

An intent line is one line of your normal reply, on its own, starting with `Intent:`. It says what
you are about to do and what led you to it: the part of the request, or what you just saw, that
makes this the next step. The reviewer can see what you did, but not why. For example:

Intent: Reproduce the empty-title bug with a test first, because the report does not say which input fails.

Write one for each step of the work, not for each command. Leave out secrets and private paths:
these lines are published with the change.
";

/// One piece of an agent's message, in the order it was written.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Piece {
    Intent(String),
    Text(String),
}

impl Piece {
    pub(crate) fn kind(&self) -> MessageKind {
        match self {
            Self::Intent(_) => MessageKind::Intent,
            Self::Text(_) => MessageKind::AgentMessage,
        }
    }

    pub(crate) fn into_text(self) -> String {
        match self {
            Self::Intent(text) | Self::Text(text) => text,
        }
    }
}

/// The intent a line states, with the bold some models put on the label removed.
fn stated(line: &str) -> Option<&str> {
    let line = line.trim();
    ["Intent:", "**Intent:**", "**Intent**:"]
        .iter()
        .find_map(|label| line.strip_prefix(label))
        .map(str::trim)
        .filter(|intent| !intent.is_empty())
}

/// `text` as the intent lines in it and the text around them. A line inside a code fence is code.
/// Text without an intent line comes back whole and unchanged.
pub(crate) fn split(text: &str) -> Vec<Piece> {
    fn close(around: &mut Vec<&str>, pieces: &mut Vec<Piece>) {
        let text = around.join("\n");
        around.clear();
        if !text.trim().is_empty() {
            pieces.push(Piece::Text(text.trim_matches('\n').to_owned()));
        }
    }
    let mut pieces = Vec::new();
    let mut around = Vec::new();
    let mut fence = None;
    for line in text.lines() {
        let start = line.trim_start();
        let mark = ["```", "~~~"]
            .into_iter()
            .find(|mark| start.starts_with(mark));
        match (fence, mark) {
            (None, Some(_)) => fence = mark,
            (Some(open), Some(mark)) if open == mark => fence = None,
            (None, None) => {
                if let Some(intent) = stated(line) {
                    close(&mut around, &mut pieces);
                    pieces.push(Piece::Intent(intent.to_owned()));
                    continue;
                }
            }
            _ => {}
        }
        around.push(line);
    }
    if pieces.is_empty() {
        return vec![Piece::Text(text.to_owned())];
    }
    close(&mut around, &mut pieces);
    pieces
}

/// Give the intent lines of a finished turn's agent messages their own messages, and number the
/// turn's items again so the pieces keep their place among the tool calls. For a recorder that
/// receives its messages in chunks, where a line is whole only once the turn is.
pub(crate) fn separate(turn: &mut PromptTurn) {
    let holds_intent = |message: &Message| {
        message.kind == MessageKind::AgentMessage
            && message.text.lines().any(|line| stated(line).is_some())
    };
    if !turn.messages.iter().any(holds_intent) {
        return;
    }
    // How many places the pieces before each old place add to it.
    let mut added = Vec::new();
    let mut messages = Vec::with_capacity(turn.messages.len());
    for message in std::mem::take(&mut turn.messages) {
        let pieces = if message.kind == MessageKind::AgentMessage {
            split(&message.text)
        } else {
            messages.push((message.seq, 0, message));
            continue;
        };
        added.push((message.seq, pieces.len() as u64 - 1));
        for (index, piece) in pieces.into_iter().enumerate() {
            let kind = piece.kind();
            messages.push((
                message.seq,
                index as u64,
                Message {
                    id: if index == 0 {
                        message.id.clone()
                    } else {
                        // Not a `.`: that names a later message of the same source message.
                        format!("{}-{index}", message.id)
                    },
                    seq: message.seq,
                    at: message.at,
                    kind,
                    text: piece.into_text(),
                    extra: Extra::default(),
                },
            ));
        }
    }
    let shift = |seq: u64| -> u64 {
        added
            .iter()
            .filter(|(before, _)| *before < seq)
            .map(|(_, more)| more)
            .sum()
    };
    turn.messages = messages
        .into_iter()
        .map(|(seq, index, mut message)| {
            message.seq = seq + shift(seq) + index;
            message
        })
        .collect();
    for call in &mut turn.tool_calls {
        call.seq += shift(call.seq);
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn intent(text: &str) -> Piece {
        Piece::Intent(text.to_owned())
    }

    fn text(text: &str) -> Piece {
        Piece::Text(text.to_owned())
    }

    #[test]
    fn a_line_is_an_intent_only_on_its_own_and_outside_code() {
        assert_eq!(
            split("Intent: Read the parser, because the bug names it."),
            [intent("Read the parser, because the bug names it.")]
        );
        assert_eq!(
            split("Found it.\n\n**Intent:** Fix the parser.\n\nThe check is wrong.\nIntent: Test."),
            [
                text("Found it."),
                intent("Fix the parser."),
                text("The check is wrong."),
                intent("Test."),
            ]
        );
        for whole in [
            "My Intent: is not a line of its own.",
            "Intent:",
            "```\nIntent: shown as code\n```\n",
            "~~~\n```\nIntent: still code\n~~~",
            "  leading space and a trailing newline are kept\n",
        ] {
            assert_eq!(split(whole), [text(whole)], "{whole:?}");
        }
    }

    #[test]
    fn the_instructions_own_example_is_an_intent_line() {
        let intents = split(INSTRUCTION)
            .into_iter()
            .filter(|piece| matches!(piece, Piece::Intent(_)))
            .count();
        assert_eq!(intents, 1);
    }

    #[test]
    fn separating_a_turn_keeps_every_items_place() {
        let mut turn: PromptTurn = serde_json::from_value(json!({
            "seq": 0, "at": "2026-12-21T10:00:00Z",
            "messages": [
                {"id": "p", "seq": 0, "at": "2026-12-21T10:00:00Z", "kind": "userMessage", "text": "Intent: mine"},
                {"id": "a", "seq": 1, "at": "2026-12-21T10:00:01Z", "kind": "agentMessage",
                 "text": "On it.\nIntent: Read first.\nReading."},
                {"id": "b", "seq": 3, "at": "2026-12-21T10:00:03Z", "kind": "agentMessage",
                 "text": "Intent: Fix it."},
            ],
            "toolCalls": [
                {"id": "t1", "seq": 2, "title": "read", "kind": "read", "status": "completed"},
                {"id": "t2", "seq": 4, "title": "edit", "kind": "edit", "status": "completed"},
            ]
        }))
        .unwrap();
        separate(&mut turn);
        let mut items: Vec<_> = turn
            .messages
            .iter()
            .map(|message| (message.seq, message.id.as_str(), message.text.as_str()))
            .chain(
                turn.tool_calls
                    .iter()
                    .map(|call| (call.seq, call.id.as_str(), call.title.as_str())),
            )
            .collect();
        items.sort_unstable();
        assert_eq!(
            items,
            [
                (0, "p", "Intent: mine"),
                (1, "a", "On it."),
                (2, "a-1", "Read first."),
                (3, "a-2", "Reading."),
                (4, "t1", "read"),
                (5, "b", "Fix it."),
                (6, "t2", "edit"),
            ]
        );
        assert_eq!(turn.messages[0].kind, MessageKind::UserMessage);
        assert_eq!(turn.messages[2].kind, MessageKind::Intent);
    }
}
