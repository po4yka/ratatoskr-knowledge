//! The parts of the task that several families share, and what a repair says.

const LANGUAGE: &str = include_str!("../../../prompts/shared/output-language.txt");
const EXCERPT: &str = include_str!("../../../prompts/shared/evidence-excerpt.txt");

/// The task of a family, with the rule about the language of the answer.
pub(crate) fn task(own: &str) -> String {
    format!("{}\n{}", own.trim_end(), LANGUAGE.trim_end())
}

/// The task of a family whose answer quotes a passage of the source.
pub(crate) fn task_with_excerpt(own: &str) -> String {
    task(&format!("{}\n{EXCERPT}", own.trim_end()))
}

/// What the second call adds to the task. The model does not see its first answer, so the text states
/// the rule that this answer broke. It is fixed text, with nothing of the answer in it.
pub(crate) fn repair(code: &str) -> String {
    let rule = match code {
        "json_syntax" => {
            "Return one JSON value and nothing else: no code fence and no text around it."
        }
        "nul_character" => "Do not use the character U+0000 in a string.",
        "citation" => {
            "Cite only an index of a block that the source content has, and each index once for a key \
             point."
        }
        "excerpt" => EXCERPT.trim_end(),
        "message_id" => {
            "Cite only an id that stands after \"message_id: \" in the source content, copied whole."
        }
        "evidence" => {
            "Set readme_evidence to present when the source content has text between README_BEGIN and \
             README_END, and to absent when it has none."
        }
        "grounding" => {
            "Cite only a revision_ref of the supplied sources, copied whole, and each one once for a \
             topic or item. State each warning once. Write no link or address."
        }
        "passage" => {
            "Give each statement the numbers of the passages that say it, only numbers that the source \
             content has, and each number once."
        }
        "uncited" => {
            "A statement used the words of a passage without its number. Say only what the listed \
             passages say."
        }
        "wordless" => {
            "A text had no word. Write each text in words, and leave out an item of a list that has \
             nothing to say."
        }
        "language" => {
            "The answer was in the wrong language. Write each text of your own in the language that \
             the task names, and translate what the source content says in another one."
        }
        "unfinished" => {
            "A text broke off. Each text holds only what the task asks for, in whole sentences, with no \
             remark about the format or about your work."
        }
        "link" => "Write no link and no address of a site.",
        _ => {
            "Keep to the schema: every required property, no other property, no more items than \
             maxItems and no more characters than maxLength."
        }
    };
    format!(
        "\nRepair validation code: {code}. A first answer to this task was rejected. {rule} Return the \
         whole answer again."
    )
}
