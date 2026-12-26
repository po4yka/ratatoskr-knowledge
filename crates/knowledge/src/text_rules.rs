//! What the own texts of a model have to be, in every family and in the answers to questions.

/// The characters of the summary of a family. The provider cuts a longer one there.
pub(crate) const SUMMARY_CHARACTERS: usize = 2_000;

/// The characters of a key point or a decision.
pub(crate) const POINT_CHARACTERS: usize = 500;

/// The letters that a text needs before its script says something about its language.
const ENOUGH_LETTERS: usize = 40;

/// A rule that a text of the model broke.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TextFault {
    /// A text has no letter and no digit.
    Wordless,
    /// The text is in another script than it has to be.
    Language,
    /// A text stops before its end.
    Unfinished,
}

impl TextFault {
    /// The closed code that an attempt records and a repair names.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::Wordless => "wordless",
            Self::Language => "language",
            Self::Unfinished => "unfinished",
        }
    }
}

/// The two scripts that the check of the language tells apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Script {
    Cyrillic,
    Latin,
}

/// The letters of a text by their script.
#[derive(Default)]
struct Letters {
    cyrillic: usize,
    latin: usize,
    all: usize,
}

impl Letters {
    fn of(text: &str) -> Self {
        let mut letters = Self::default();
        for letter in text.chars().filter(|letter| letter.is_alphabetic()) {
            letters.all += 1;
            match letter {
                '\u{400}'..='\u{52f}' => letters.cyrillic += 1,
                'a'..='z' | 'A'..='Z' | '\u{c0}'..='\u{24f}' => letters.latin += 1,
                _ => {}
            }
        }
        letters
    }
}

impl Script {
    /// The script of at least 90 % of the letters of a source. None for a mixed or a short one.
    pub(crate) fn of_source(text: &str) -> Option<Self> {
        let letters = Letters::of(&prose(text));
        (letters.all >= ENOUGH_LETTERS).then(|| Self::most(&letters))?
    }

    /// The script of a question. One or two words can be a name, which has no language.
    pub(crate) fn of_question(text: &str) -> Option<Self> {
        (text.split_whitespace().count() > 2).then(|| Self::most(&Letters::of(&prose(text))))?
    }

    const fn most(letters: &Letters) -> Option<Self> {
        if letters.cyrillic > 0 && letters.cyrillic * 10 >= letters.all * 9 {
            Some(Self::Cyrillic)
        } else if letters.latin > 0 && letters.latin * 10 >= letters.all * 9 {
            Some(Self::Latin)
        } else {
            None
        }
    }

    /// Whether three quarters of the letters of a text that is long enough are of the other script.
    /// Half of them would refuse a Russian text that names many products.
    fn refuses(self, text: &str) -> bool {
        let letters = Letters::of(&prose(text));
        let other = match self {
            Self::Cyrillic => letters.latin,
            Self::Latin => letters.cyrillic,
        };
        letters.all >= ENOUGH_LETTERS && other * 4 >= letters.all * 3
    }
}

/// The text without code and addresses, which are Latin in a text of any language.
fn prose(text: &str) -> String {
    let mut fenced = false;
    let mut prose = String::new();
    for line in text.lines() {
        if line.trim_start().starts_with("```") {
            fenced = !fenced;
        } else if !fenced {
            let words = line.split('`').step_by(2).flat_map(str::split_whitespace);
            for word in words.filter(|word| !word.contains("://")) {
                prose.extend([word, " "]);
            }
        }
    }
    prose
}

/// The texts that a model wrote itself. A quoted excerpt is none of them.
pub(crate) struct OwnTexts<'a> {
    /// The script that the texts have to have, when the source says one.
    pub(crate) script: Option<Script>,
    /// The summary with its maximum length.
    pub(crate) summary: Option<(&'a str, usize)>,
    /// The other texts in sentences, each with its maximum length.
    pub(crate) points: Vec<(&'a str, usize)>,
    /// Topics, titles and labels. They need no sentence and no language.
    pub(crate) names: Vec<&'a str>,
}

impl OwnTexts<'_> {
    /// Checks the three rules.
    ///
    /// # Errors
    ///
    /// Returns the first rule that a text breaks.
    pub(crate) fn check(&self) -> Result<(), TextFault> {
        let sentences = || self.summary.iter().chain(&self.points);
        let mut texts = sentences().map(|(text, _)| text).chain(&self.names);
        if texts.any(|text| !text.contains(char::is_alphanumeric)) {
            return Err(TextFault::Wordless);
        }
        if sentences().any(|(text, most)| breaks_off(text, *most)) {
            return Err(TextFault::Unfinished);
        }
        let points: Vec<&str> = self.points.iter().map(|(text, _)| *text).collect();
        let summary = self.summary.map_or("", |(text, _)| text);
        let refused = |script: Script| script.refuses(summary) || script.refuses(&points.join(" "));
        if self.script.is_some_and(refused) {
            return Err(TextFault::Language);
        }
        Ok(())
    }
}

/// Whether a text stops before its end. The schema leaves the model no place for a remark, and one
/// inside a text ends in one of three ways: it announces something that does not come, the schema cut
/// it at the full length, or a sentence is over and the next one has no end.
fn breaks_off(text: &str, most: usize) -> bool {
    let end = text.trim_end();
    if end.ends_with(['{', '[', '(', ':', ',', ';']) {
        return true;
    }
    !ends_sentence(end) && (text.chars().count() >= most || holds_sentence_end(end))
}

fn ends_sentence(text: &str) -> bool {
    text.trim_end_matches(['"', '\'', '”', '“', '’', '»', ')', ']', '`'])
        .ends_with(['.', '!', '?', '…'])
}

/// Whether a sentence ends inside the text and another one follows. A short word before the mark is
/// an abbreviation or a number, such as `Dr. Smith` or `2. Open`, and so is a mark before a small
/// letter.
fn holds_sentence_end(text: &str) -> bool {
    let words: Vec<&str> = text.split_whitespace().collect();
    words.windows(2).any(|pair| {
        let [word, next] = pair else { return false };
        ends_sentence(word)
            && word.chars().filter(|part| part.is_alphanumeric()).count() > 2
            && !next.starts_with(char::is_lowercase)
    })
}
