//! The fusion of the two rankings, and the share of the room that each source gets.

use std::collections::{HashMap, HashSet};

use uuid::Uuid;

use super::{PASSAGE_CHARACTERS, PASSAGE_LIMIT, PASSAGES_PER_SOURCE, Passage};
use crate::search::RRF_K;

/// Fuses the rankings and takes the best passages that fit.
///
/// A source first gets at most [`PASSAGES_PER_SOURCE`] places, so a long one cannot push out the
/// others. The places that are left then go to the next best passages of any source.
pub(super) fn select(rankings: [Vec<Passage>; 2]) -> Vec<Passage> {
    let fused = fuse(rankings);
    let mut taken = Room::default();
    let mut texts: HashSet<&str> = HashSet::new();
    let mut of_source: HashMap<Uuid, usize> = HashMap::new();
    let mut chosen = vec![false; fused.len()];
    for shared in [true, false] {
        for (passage, chosen) in fused.iter().zip(chosen.iter_mut()) {
            let places = of_source.entry(passage.source_ref_id).or_default();
            // The same page that was captured twice has the same text in two sources.
            if *chosen
                || (shared && *places >= PASSAGES_PER_SOURCE)
                || texts.contains(passage.text.as_str())
                || !taken.fits(passage)
            {
                continue;
            }
            *chosen = true;
            *places += 1;
            texts.insert(&passage.text);
        }
    }
    drop(texts);
    fused
        .into_iter()
        .zip(chosen)
        .filter_map(|(passage, chosen)| chosen.then_some(passage))
        .collect()
}

/// Reciprocal rank fusion, the best first. A tie keeps the order of the first ranking.
fn fuse(rankings: [Vec<Passage>; 2]) -> Vec<Passage> {
    let mut places: HashMap<(Uuid, String), usize> = HashMap::new();
    let mut scored: Vec<(f64, Passage)> = Vec::new();
    for ranking in rankings {
        for (rank, passage) in (RRF_K + 1..).zip(ranking) {
            #[expect(clippy::cast_precision_loss, reason = "a rank is a small number")]
            let score = 1.0 / rank as f64;
            let key = (passage.source_ref_id, passage.text.clone());
            let place = *places.entry(key).or_insert(scored.len());
            match scored.get_mut(place) {
                Some((total, _)) => *total += score,
                None => scored.push((score, passage)),
            }
        }
    }
    scored.sort_by(|(left, _), (right, _)| right.total_cmp(left));
    scored.into_iter().map(|(_, passage)| passage).collect()
}

#[derive(Default)]
struct Room {
    passages: usize,
    characters: usize,
}

impl Room {
    /// Takes a place for the passage when there is one.
    fn fits(&mut self, passage: &Passage) -> bool {
        let characters = self.characters + passage.text.chars().count();
        let fits = self.passages < PASSAGE_LIMIT && characters <= PASSAGE_CHARACTERS;
        if fits {
            self.passages += 1;
            self.characters = characters;
        }
        fits
    }
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::super::{LibraryFamily, PASSAGE_CHARACTERS, PASSAGE_LIMIT, Passage};
    use super::select;

    fn passage(source: u128, text: impl Into<String>) -> Passage {
        Passage {
            source_ref_id: Uuid::from_u128(source),
            analysis_id: Uuid::from_u128(source),
            family: LibraryFamily::Note,
            title: "title".to_owned(),
            text: text.into(),
        }
    }

    fn texts(passages: &[Passage]) -> Vec<&str> {
        passages
            .iter()
            .map(|passage| passage.text.as_str())
            .collect()
    }

    #[test]
    fn a_passage_of_both_rankings_comes_first() {
        let words = vec![passage(1, "a"), passage(2, "b")];
        let meaning = vec![passage(3, "c"), passage(2, "b")];
        assert_eq!(texts(&select([words, meaning])), ["b", "a", "c"]);
    }

    #[test]
    fn a_long_source_leaves_room_for_the_others_and_takes_what_is_left() {
        let mut words: Vec<Passage> = (0..20).map(|n| passage(1, format!("long {n}"))).collect();
        words.push(passage(2, "short"));
        let found = select([words, Vec::new()]);
        assert_eq!(found.len(), PASSAGE_LIMIT);
        assert!(texts(&found).contains(&"short"));
    }

    #[test]
    fn the_passages_fit_into_the_room() {
        let words = (0..12)
            .map(|n| passage(n, format!("{n:02}{}", "я".repeat(1_800))))
            .collect();
        let found = select([words, Vec::new()]);
        let characters: usize = found.iter().map(|found| found.text.chars().count()).sum();
        assert_eq!(found.len(), 8);
        assert!(characters <= PASSAGE_CHARACTERS);
    }

    #[test]
    fn a_page_that_was_captured_twice_is_given_once() {
        let words = vec![passage(1, "same"), passage(2, "same")];
        assert_eq!(select([words, Vec::new()]).len(), 1);
    }
}
