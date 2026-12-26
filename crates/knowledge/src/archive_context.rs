//! The bounded text of one archived conversation: for the model and for search.

use ratatoskr_ai_archive_contracts::{AiContentPart, AiConversation, AiMessage};

use crate::family_analysis::role_name;
use crate::text_rules::Script;

/// The most characters of a conversation that one request sends to the model.
///
/// It is about 25,000 tokens of English, so one call takes about 3% of the default daily archive
/// limit. Text in a dense script can need one token for each character. With the prompt and the
/// answer that is still below the 131,072 tokens of the smallest model that the README names.
pub const ARCHIVE_CONTEXT_CHARACTERS: usize = 100_000;

/// Stands between the beginning and the end of a conversation that is too long.
const LEFT_OUT: &str = "[a part of the conversation is left out here]\n";

/// Stands after the last attachment text when not all of it fits.
const ATTACHMENTS_LEFT_OUT: &str = "[the rest of the attachments is left out here]\n";

/// The longest `lead` of a conversation's search document, in characters.
const ARCHIVE_LEAD_CHARACTERS: usize = 280;

/// How much of a message the model received.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Supplied {
    Whole,
    Part,
    Nothing,
}

/// The evidence of one conversation for one provider call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveContext {
    /// The provider-visible text.
    pub source: String,
    /// The messages of the conversation by their provider ids, in order.
    messages: Vec<(String, Supplied)>,
    /// The script of the conversation.
    script: Option<Script>,
}

impl ArchiveContext {
    /// Whether the model received at least a part of the message, so that an answer can cite it.
    #[must_use]
    pub fn has(&self, message_id: &str) -> bool {
        self.messages
            .iter()
            .any(|(id, supplied)| id == message_id && *supplied != Supplied::Nothing)
    }

    /// The script that an answer has to have.
    pub(crate) const fn script(&self) -> Option<Script> {
        self.script
    }

    /// For each message in order, whether the model received all its text.
    pub fn whole_messages(&self) -> impl Iterator<Item = bool> {
        self.messages
            .iter()
            .map(|(_, supplied)| *supplied == Supplied::Whole)
    }
}

/// The context builder version that a conversation run records: the builder and its character cap.
#[must_use]
pub fn archive_context_version() -> String {
    format!("archive_context_v1-max-characters-{ARCHIVE_CONTEXT_CHARACTERS}")
}

/// Builds the deterministic evidence of a conversation, at most [`ARCHIVE_CONTEXT_CHARACTERS`] long.
///
/// The own text of all messages comes first and the text of the attachments takes what is left. When
/// the own text alone is too long, its beginning and its end stay and no attachment is included.
#[must_use]
pub fn archive_context(conversation: &AiConversation) -> ArchiveContext {
    let mut source = format!(
        "family: ai_archive\nconversation_id: {}\n",
        conversation.ai_conversation_id
    );
    let own: Vec<OwnText> = conversation.messages.iter().map(OwnText::of).collect();
    let attachments: Vec<(usize, String)> = (0..)
        .zip(&conversation.messages)
        .flat_map(|(index, message)| {
            attachment_texts(message).map(move |text| {
                let id = message.external_message_id.as_str();
                (index, format!("attachment of message_id: {id}\n{text}\n"))
            })
        })
        .collect();
    let mut left = ARCHIVE_CONTEXT_CHARACTERS
        .saturating_sub(characters(&source))
        .saturating_sub(characters(LEFT_OUT))
        .saturating_sub(characters(ATTACHMENTS_LEFT_OUT));
    let mut supplied = vec![Supplied::Whole; own.len()];
    let length: usize = own.iter().map(OwnText::characters).sum();
    let fits = length <= left;
    if fits {
        for message in &own {
            source.push_str(&message.head);
            source.push_str(&message.body);
        }
        left -= length;
    } else {
        supplied.fill(Supplied::Nothing);
        push_both_ends(&mut source, &own, left, &mut supplied);
        left = 0;
    }

    let mut cut = false;
    for (index, text) in attachments {
        let length = characters(&text);
        if !cut && length <= left {
            source.push_str(&text);
            left -= length;
            continue;
        }
        if !cut && left > 0 {
            source.extend(text.chars().take(left - 1));
            source.push('\n');
        }
        cut = true;
        if let Some(state @ Supplied::Whole) = supplied.get_mut(index) {
            *state = Supplied::Part;
        }
    }
    if cut {
        source.push_str(ATTACHMENTS_LEFT_OUT);
    }
    let messages = conversation
        .messages
        .iter()
        .map(|message| message.external_message_id.as_str().to_owned())
        .zip(supplied)
        .collect();
    ArchiveContext {
        source,
        messages,
        script: script(conversation),
    }
}

/// The script of the messages, when the attachments do not have another one. A long attachment can be
/// in another language than the talk about it, and then no answer is wrong.
fn script(conversation: &AiConversation) -> Option<Script> {
    let of = |attachments: bool| {
        let parts = conversation.messages.iter().flat_map(texts);
        let kept: Vec<&str> = parts
            .map(|(_, text)| text)
            .filter(|text| attachments || !is_attachment(text))
            .collect();
        Script::of_source(&kept.join("\n"))
    };
    of(false).filter(|script| of(true) == Some(*script))
}

/// Adds the first and the last messages of a conversation whose own text is longer than `left`, half
/// of the space for each side, with [`LEFT_OUT`] between them.
fn push_both_ends(source: &mut String, own: &[OwnText], left: usize, supplied: &mut [Supplied]) {
    let mut space = left / 2;
    for (message, state) in own.iter().zip(supplied.iter_mut()) {
        let (text, taken) = message.cut(space, |body, count| body.chars().take(count).collect());
        source.push_str(&text);
        *state = taken;
        if taken != Supplied::Whole {
            break;
        }
        space -= message.characters();
    }
    source.push_str(LEFT_OUT);

    let mut space = left - left / 2;
    let mut end = Vec::new();
    for (message, state) in own.iter().zip(supplied).rev() {
        let (text, taken) = message.cut(space, |body, count| {
            let skipped = characters(body).saturating_sub(count);
            body.chars().skip(skipped).collect()
        });
        end.push(text);
        if taken != Supplied::Whole {
            // The same message can already be there with its beginning.
            if *state == Supplied::Nothing {
                *state = taken;
            }
            break;
        }
        *state = taken;
        space -= message.characters();
    }
    source.extend(end.into_iter().rev());
}

/// The own text of one message as the model reads it.
struct OwnText {
    head: String,
    body: String,
}

impl OwnText {
    fn of(message: &AiMessage) -> Self {
        let head = format!(
            "message_id: {}\nrole: {}\n",
            message.external_message_id.as_str(),
            role_name(message.author_role)
        );
        let mut body = String::new();
        for (label, text) in texts(message).filter(|(_, text)| !is_attachment(text)) {
            body.extend([label, ": ", text, "\n"]);
        }
        Self { head, body }
    }

    fn characters(&self) -> usize {
        characters(&self.head) + characters(&self.body)
    }

    /// The message in at most `space` characters. `part` takes that many characters of the body.
    fn cut(&self, space: usize, part: impl Fn(&str, usize) -> String) -> (String, Supplied) {
        let head = characters(&self.head);
        if self.characters() <= space {
            (format!("{}{}", self.head, self.body), Supplied::Whole)
        } else if head + 1 < space {
            let mut text = format!("{}{}", self.head, part(&self.body, space - head - 1));
            if !text.ends_with('\n') {
                text.push('\n');
            }
            (text, Supplied::Part)
        } else {
            (String::new(), Supplied::Nothing)
        }
    }
}

fn characters(text: &str) -> usize {
    text.chars().count()
}

/// The text and Markdown parts of a message with their kind.
fn texts(message: &AiMessage) -> impl Iterator<Item = (&'static str, &str)> {
    message.parts.iter().filter_map(|part| match part {
        AiContentPart::Text { text } => Some(("text", text.as_str())),
        AiContentPart::Markdown { markdown } => Some(("markdown", markdown.as_str())),
        _ => None,
    })
}

fn attachment_texts(message: &AiMessage) -> impl Iterator<Item = &str> {
    texts(message)
        .map(|(_, text)| text)
        .filter(|text| is_attachment(text))
}

/// Whether a part is the text of an attachment. The archive services say it only with the first line
/// of the part. A person can write the same line, which changes nothing but the order.
fn is_attachment(text: &str) -> bool {
    let first = text.lines().next().unwrap_or_default();
    first.starts_with("Attachment: ") || first == "Attachment without a name"
}

/// The `lead` and `body` of a conversation's search document: what a person wrote and read, with
/// no identifiers, role labels or prompt scaffold (XR-021 CONTRACTS.md R3-09).
///
/// The body is the own text of every message that has any, one message per line, and after it the text
/// of the attachments, because a long entry is cut at its end. The lead is the first of these texts
/// cut at [`ARCHIVE_LEAD_CHARACTERS`] characters.
pub(crate) fn archive_search_text(conversation: &AiConversation) -> (String, String) {
    let messages = &conversation.messages;
    let own = messages.iter().map(|message| {
        let own: Vec<&str> = texts(message)
            .map(|(_, text)| text)
            .filter(|text| !is_attachment(text))
            .collect();
        own.join("\n")
    });
    let attachments = messages
        .iter()
        .flat_map(attachment_texts)
        .map(str::to_owned);
    let texts: Vec<String> = own
        .chain(attachments)
        .filter(|text| !text.is_empty())
        .collect();
    let lead = texts
        .first()
        .map_or_default(|text| text.chars().take(ARCHIVE_LEAD_CHARACTERS).collect());
    (lead, texts.join("\n"))
}
