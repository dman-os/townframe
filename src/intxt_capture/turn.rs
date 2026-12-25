//! What both recorders do to the turn they are building.

use intxt_core::work::ModelUse;
use intxt_core::work::PromptTurn;

/// The message of `turn` that a further piece of the source's message `id` belongs to: the latest
/// one recorded under that id, unless a tool call has run since. Text written after a call is
/// recorded after it, in a message of its own (`next_message_id`), so a turn reads in the order it
/// happened even when the source gives one id to all the text of a turn.
pub(crate) fn message_to_extend(turn: &PromptTurn, id: &str) -> Option<usize> {
    let index = turn.messages.iter().rposition(|message| {
        message
            .id
            .strip_prefix(id)
            .is_some_and(|rest| rest.is_empty() || is_continuation(rest))
    })?;
    let seq = turn.messages[index].seq;
    turn.tool_calls
        .iter()
        .all(|call| call.seq < seq)
        .then_some(index)
}

fn is_continuation(suffix: &str) -> bool {
    suffix
        .strip_prefix('.')
        .is_some_and(|seq| !seq.is_empty() && seq.bytes().all(|byte| byte.is_ascii_digit()))
}

/// The id for a new message of `turn` at `seq`, from the source's `id`.
pub(crate) fn next_message_id(turn: &PromptTurn, id: &str, seq: u64) -> String {
    if turn.messages.iter().any(|message| message.id == id) {
        format!("{id}.{seq}")
    } else {
        id.to_owned()
    }
}

/// Add `used` to what its model already did in the turn.
pub(crate) fn count(models: &mut Vec<ModelUse>, used: ModelUse) {
    let Some(held) = models.iter_mut().find(|held| held.model == used.model) else {
        models.push(used);
        return;
    };
    for (total, more) in [
        (&mut held.input_tokens, used.input_tokens),
        (&mut held.output_tokens, used.output_tokens),
        (&mut held.cached_read_tokens, used.cached_read_tokens),
        (&mut held.cached_write_tokens, used.cached_write_tokens),
    ] {
        if let Some(more) = more {
            *total = Some(total.unwrap_or(0) + more);
        }
    }
}
