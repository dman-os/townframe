//! The published record shapes this reader decodes. Unknown fields are ignored, as an open datum
//! carries extensions the reader does not need; enums are read as their strings so a newer
//! vocabulary value is still shown rather than refusing the whole record.

use big_cabinet_core::DatumReference;
use serde::Deserialize;

use crate::reader_state::DiffView;
use crate::reader_state::MessageView;
use crate::reader_state::ToolCallView;
use crate::reader_state::TurnItem;
use crate::reader_state::TurnView;
use crate::reader_state::input_fields;
use crate::reader_state::took;
use crate::reader_state::when;

#[derive(Deserialize)]
pub(super) struct TitleRecord {
    pub(super) title: String,
    #[serde(default)]
    pub(super) description: Option<String>,
}

#[derive(Deserialize)]
pub(super) struct BodyRecord {
    #[serde(default)]
    pub(super) order: Vec<DatumReference>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct SessionEntryRecord {
    pub(super) session: DatumReference,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct AgentSessionRecord {
    pub(super) harness: String,
    pub(super) session_id: String,
    #[serde(default)]
    pub(super) title: Option<String>,
    pub(super) cwd: String,
    #[serde(default)]
    pub(super) additional_directories: Vec<String>,
    #[serde(default)]
    pub(super) withheld: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct PromptTurnRecord {
    pub(super) seq: u64,
    pub(super) at: String,
    #[serde(default)]
    pub(super) ended_at: Option<String>,
    #[serde(default)]
    pub(super) parent_turn: Option<String>,
    #[serde(default)]
    pub(super) stop_reason: Option<String>,
    #[serde(default)]
    pub(super) models: Vec<ModelUseRecord>,
    #[serde(default)]
    pub(super) withheld: Vec<String>,
    #[serde(default)]
    pub(super) messages: Vec<MessageRecord>,
    #[serde(default)]
    pub(super) tool_calls: Vec<ToolCallRecord>,
}

impl PromptTurnRecord {
    /// The turn as the page draws it, its messages and tool calls in one order.
    pub(super) fn view(self, id: String) -> TurnView {
        let mut items = Vec::new();
        for message in self.messages {
            items.push(TurnItem::Message(MessageView {
                seq: message.seq,
                kind: message.kind,
                text: message.text,
            }));
        }
        for call in self.tool_calls {
            let locations = call
                .locations
                .iter()
                .map(|location| match location.line {
                    Some(line) => format!("{}:{}", location.path, line),
                    None => location.path.clone(),
                })
                .collect();
            items.push(TurnItem::ToolCall(Box::new(ToolCallView {
                seq: call.seq,
                title: call.title,
                name: call.name,
                kind: call.kind,
                status: call.status,
                took: took(call.at.as_deref(), call.ended_at.as_deref()),
                input: call.input.as_deref().map(input_fields).unwrap_or_default(),
                cwd: call.cwd,
                locations,
                diffs: call
                    .diffs
                    .into_iter()
                    .map(|diff| DiffView {
                        path: diff.path,
                        patch: diff.patch,
                        lines_unknown: diff.lines_unknown,
                    })
                    .collect(),
                output: call.output,
                withheld: call.withheld,
            })));
        }
        items.sort_by_key(TurnItem::seq);
        TurnView {
            id,
            seq: self.seq,
            took: took(Some(&self.at), self.ended_at.as_deref()),
            at: when(&self.at),
            parent_turn: self.parent_turn,
            stop_reason: self.stop_reason,
            models: self.models.iter().map(ModelUseRecord::label).collect(),
            withheld: self.withheld,
            items,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ModelUseRecord {
    #[serde(default)]
    pub(super) model: Option<String>,
    #[serde(default)]
    pub(super) input_tokens: Option<u64>,
    #[serde(default)]
    pub(super) output_tokens: Option<u64>,
    #[serde(default)]
    pub(super) cached_read_tokens: Option<u64>,
}

impl ModelUseRecord {
    /// The model and what it used, in the counts the harness gave: `cached` is part of the input.
    fn label(&self) -> String {
        let mut label = self
            .model
            .clone()
            .unwrap_or_else(|| "Model not named".to_owned());
        if let Some(tokens) = self.input_tokens {
            label.push_str(&format!(" · {tokens} tokens in"));
            if let Some(cached) = self.cached_read_tokens.filter(|cached| *cached > 0) {
                label.push_str(&format!(" ({cached} cached)"));
            }
        }
        if let Some(tokens) = self.output_tokens {
            label.push_str(&format!(" · {tokens} out"));
        }
        label
    }
}

#[derive(Deserialize)]
pub(super) struct MessageRecord {
    pub(super) seq: u64,
    pub(super) kind: String,
    pub(super) text: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ToolCallRecord {
    pub(super) seq: u64,
    #[serde(default)]
    pub(super) at: Option<String>,
    #[serde(default)]
    pub(super) ended_at: Option<String>,
    pub(super) title: String,
    #[serde(default)]
    pub(super) name: Option<String>,
    pub(super) kind: String,
    pub(super) status: String,
    #[serde(default)]
    pub(super) input: Option<String>,
    #[serde(default)]
    pub(super) cwd: Option<String>,
    #[serde(default)]
    pub(super) locations: Vec<LocationRecord>,
    #[serde(default)]
    pub(super) diffs: Vec<DiffRecord>,
    #[serde(default)]
    pub(super) output: Option<String>,
    #[serde(default)]
    pub(super) withheld: Vec<String>,
}

#[derive(Deserialize)]
pub(super) struct LocationRecord {
    pub(super) path: String,
    #[serde(default)]
    pub(super) line: Option<u32>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct DiffRecord {
    pub(super) path: String,
    pub(super) patch: String,
    #[serde(default)]
    pub(super) lines_unknown: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct GitCommitEntryRecord {
    #[serde(default)]
    pub(super) repository: Option<String>,
    pub(super) tip: String,
    #[serde(default)]
    pub(super) base: Option<String>,
    #[serde(default)]
    pub(super) patch: Option<DatumReference>,
}

#[derive(Deserialize)]
pub(super) struct GitCommitRecord {
    pub(super) message: String,
    pub(super) author: IdentRecord,
    #[serde(default)]
    pub(super) files: Vec<FileRecord>,
}

#[derive(Deserialize)]
pub(super) struct IdentRecord {
    pub(super) name: String,
    pub(super) email: String,
    pub(super) at: String,
}

#[derive(Deserialize)]
pub(super) struct FileRecord {
    pub(super) path: String,
    pub(super) status: String,
}

#[derive(Deserialize)]
pub(super) struct BlobRecord {
    #[serde(default)]
    pub(super) inline: Option<Vec<u8>>,
}
