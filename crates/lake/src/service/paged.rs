//! A read's cursor (M2 section 5 rules 1 and 3): where its next page starts,
//! the cut-off every page reads at, the marks the first page read before it
//! fixed that cut-off, how many rows its answer held and the sources it was
//! chosen from. A later page is marked where its first was, is never made by
//! a member behind it, and is cut from no answer of another count or choice.

use std::collections::{BTreeMap, HashMap};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use meridian_bus::read_after;
use meridian_domain::v1::SourceSwitchReason;
use meridian_pb::v1::{PartitionSequence, Watermark};
use prost::Message as _;

use super::{Lake, ReadAnswer, ReadRequest, SourceChoice};
use crate::config::Reader;
use crate::read;
use crate::row::DataType;
use crate::store::When;

/// What a cursor carries.
// INTERIM(v32): a cursor carries each partition's sequence and not the token it was read under, so a page made after a restore, or after a takeover that lost rows, whose sequences have since passed the first page's is answered from the new lineage as the same read, and may repeat a row or leave one out; ended with the watermark's token (M2 section 5 rule 1); a later page is then refused at a new generation, and at a takeover only until the lake's commits are synchronous (v32 item 2), after which one loses no row
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Cursor {
    pub as_of_ns: i64,
    /// The rows of the answer before the page's own.
    pub offset: usize,
    /// The rows the first page's whole answer held.
    pub count: usize,
    /// The first page's [`choice`]; none where its caller named the cut-off,
    /// which passes over no source: a later page may name neither.
    pub choice: Option<i64>,
    /// The first page's heads, each partition's.
    pub heads: BTreeMap<String, u64>,
}

impl Cursor {
    pub fn text(&self) -> String {
        let (as_of_ns, offset, count) = (self.as_of_ns, self.offset, self.count);
        let choice = self.choice.map(|choice| choice.to_string());
        let choice = choice.unwrap_or_default();
        let mut bytes = format!("lake:{as_of_ns}:{offset}:{count}:{choice}:").into_bytes();
        bytes.extend(self.marks().encode_to_vec());
        URL_SAFE_NO_PAD.encode(bytes)
    }

    /// The cursor `text` is, none where it is empty; one this lake did not
    /// give refused, one with no marks included.
    pub fn of(text: &str) -> Result<Option<Cursor>, String> {
        if text.is_empty() {
            return Ok(None);
        }
        let read = || {
            let bytes = URL_SAFE_NO_PAD.decode(text).ok()?;
            let mut parts = bytes.splitn(6, |byte| *byte == b':');
            let lake = parts.next()? == b"lake";
            let mut number = || std::str::from_utf8(parts.next()?).ok()?.parse::<i64>().ok();
            let (as_of_ns, offset, count) = (number()?, number()?, number()?);
            let choice = match parts.next()? {
                b"" => None,
                said => Some(std::str::from_utf8(said).ok()?.parse().ok()?),
            };
            let marks = Watermark::decode(parts.next()?).ok()?;
            let heads = marks.partitions.into_iter();
            lake.then_some(Cursor {
                as_of_ns,
                offset: usize::try_from(offset).ok()?,
                count: usize::try_from(count).ok()?,
                choice,
                heads: heads.map(|at| (at.partition, at.sequence)).collect(),
            })
        };
        let bad = || "cursor: not a cursor this lake gave".to_string();
        read().map(Some).ok_or_else(bad)
    }

    /// Refused where the answer this cursor's page would be cut from holds
    /// another count of rows than the first page's did: its place counts the
    /// rows before it, and some were removed since (retention), or are no
    /// longer the reader's (an entitlement withdrawn).
    // A stated limit: rows removed and as many others added to the answer
    // since its first page, at the same cut-off, leave the count as it was.
    pub fn counts(&self, rows: usize) -> Result<(), String> {
        if rows == self.count {
            return Ok(());
        }
        Err(format!(
            "cursor: this read had {} rows at its first page and now has {rows}: ask again from \
             the first page",
            self.count
        ))
    }

    /// Refused where a page made again would be chosen from other sources
    /// than the first page's: one stalled at the read's cut-off may be alive
    /// since, liveness being its latest alone. The read asked again finds it
    /// alive at its first page.
    pub fn chose(&self, choice: Option<i64>) -> Result<(), String> {
        if choice == self.choice {
            return Ok(());
        }
        let refused = "cursor: this read's sources are not those of its first page: ask again \
                       from the first page";
        Err(refused.into())
    }

    fn marks(&self) -> Watermark {
        let at = |(partition, sequence): (&String, &u64)| PartitionSequence {
            partition: partition.clone(),
            sequence: *sequence,
            // No store says a head's token here.
            epoch: 0,
            generation: 0,
        };
        Watermark {
            partitions: self.heads.iter().map(at).collect(),
        }
    }
}

/// What a default read of the latest chose, for its cursor: a digest of each
/// source that served a subject and kind and each passed over there as stalled
/// or quarantined, in one order. The same at every member and build. A silent
/// source is not in it: its rows say so at the cut-off, at every page.
pub(super) fn choice(switching: &[read::Switching]) -> i64 {
    let mut said: Vec<String> = switching
        .iter()
        .map(|at| {
            let mut one = format!("{}\u{1f}{}\u{1f}{}", at.kind, at.subject, at.served);
            for (dataset, reason) in &at.passed {
                if *reason != SourceSwitchReason::Silent {
                    one.push_str(&format!("\u{1f}{dataset}\u{1f}{}", *reason as i32));
                }
            }
            one
        })
        .collect();
    said.sort_unstable();
    let digest = meridian_changes::integrity::digest(said.join("\u{1e}").as_bytes());
    i64::from_be_bytes(*digest.first_chunk().expect("a SHA-256 is 32 bytes"))
}

/// Refused where `sources` is more than one choice, or names too many.
pub(super) fn one_choice(sources: &SourceChoice) -> Result<(), String> {
    let named = sources.named_datasets.len();
    let given = [sources.default, named > 0, sources.side_by_side];
    if given.iter().filter(|given| **given).count() > 1 {
        return Err("sources: one of default, named_datasets or side_by_side".into());
    }
    if named > 16 {
        return Err(format!("sources.named_datasets names {named}; at most 16"));
    }
    Ok(())
}

impl Lake {
    /// The marks of a read of `kind` whose caller fixes its cut-off itself,
    /// once it has them, and names it to each read it makes: `of_the_past`, or
    /// the latest.
    pub(crate) fn marks_before(
        &self,
        reader: &Reader,
        kind: DataType,
        sources: Option<&SourceChoice>,
        of_the_past: bool,
    ) -> Result<crate::pages::Marks, String> {
        let sources = sources.cloned().unwrap_or_default();
        let latest = When::Latest { at_ns: 0 };
        let config = self.config_read()?;
        let of = crate::pages::marked(&config, reader, kind, &sources, &latest);
        let store = self.store.as_ref();
        Ok(crate::pages::Marks::before(store, of, of_the_past))
    }

    /// A read as `reader`; `wants` says whether what it finds missing is
    /// asked of the data plugins (a list read's; never QueryLake's, which
    /// is read-only, W10.10). It keeps only the rows `narrowed` keeps
    /// besides (contract v28, the filings slice: a fact's concepts, a
    /// holding's reports), before the page is cut; and is marked at `marks`,
    /// where its caller read them before it fixed the cut-off it names.
    pub(crate) fn read_within(
        &self,
        reader: Reader,
        request: ReadRequest,
        wants: bool,
        narrowed: read::Narrowed,
        marks: Option<crate::pages::Marks>,
    ) -> Result<ReadAnswer, String> {
        // What a held answer is found by (rulings 798, 808): this read, but
        // for its page, and the configuration it is answered under.
        let held_as = {
            let mut asked = request.clone();
            asked.cursor.clear();
            asked.page_size = 0;
            format!(
                "{}|{wants}|{reader:?}|{narrowed:?}|{asked:?}",
                self.generation.load(std::sync::atomic::Ordering::SeqCst)
            )
        };
        // A later page of an answer held is read from it; one made again, by
        // a member at or past where the first page stood. So is one whose
        // held answer has a row no longer read where its place says.
        let cursor = Cursor::of(&request.cursor)?;
        let held = cursor
            .as_ref()
            .and_then(|at| self.page_held(&format!("{}|{held_as}", at.as_of_ns)));
        if held.is_some() {
            let (request, narrowed) = (request.clone(), narrowed.clone());
            let from = (cursor.clone(), held, held_as.clone());
            let page = crate::reader::noted_if_given(|| {
                self.read_page(reader.clone(), request, wants, narrowed, None, from)
            });
            if let Some(page) = page? {
                return Ok(page);
            }
        }
        let again = cursor.clone();
        let page = || {
            let from = (cursor, None, held_as);
            self.read_page(reader, request, wants, narrowed, marks, from)?
                .ok_or_else(|| {
                    "the rows this page would answer are no longer kept; read it again".into()
                })
        };
        match &again {
            Some(cursor) => self.held_to(cursor, page),
            None => page(),
        }
    }

    /// `answer` made at or past the marks `cursor` carries, as a read naming
    /// them its `read_after` is: waited for within the member's bound, then
    /// the primary's or refused. One already held to them, by its caller's
    /// `read_after` or a page around it, waits no more.
    pub(super) fn held_to<R>(
        &self,
        cursor: &Cursor,
        answer: impl FnOnce() -> Result<R, String>,
    ) -> Result<R, String> {
        let already = read_after::answering_after().unwrap_or_default();
        let said = already.partitions.into_iter();
        let mut asked: HashMap<String, u64> = HashMap::new();
        read_after::raise(&mut asked, said.map(|at| (at.partition, at.sequence)));
        if read_after::behind(&cursor.marks(), &asked).is_empty() {
            return answer();
        }
        read_after::raise(&mut asked, cursor.heads.clone());
        let asked = read_after::watermark_of(&asked);
        self.bus
            .reads_after()
            .answer(super::LIST_TRADES, &asked, answer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Written down, so a build that would digest another way is found here:
    /// members of two builds answer one read's pages.
    #[test]
    fn a_choice_is_one_number_whatever_order_it_was_made_in() {
        let (stalled, silent) = (SourceSwitchReason::Stalled, SourceSwitchReason::Silent);
        let at = |subject: &str, reason| read::Switching {
            kind: 1,
            subject: subject.into(),
            served: "b".into(),
            passed: vec![("a".into(), reason)],
        };
        let made = choice(&[at("x", stalled), at("y", silent)]);
        assert_eq!(made, choice(&[at("y", silent), at("x", stalled)]));
        assert_ne!(made, choice(&[at("x", silent), at("y", silent)]));
        assert_ne!(made, choice(&[at("x", stalled), at("y", stalled)]));
        assert_eq!(made, 2_991_769_185_707_670_674);
    }

    #[test]
    fn a_cursor_says_its_cut_off_its_place_and_its_marks() {
        let heads = [("a:daily", 7), ("a:daily/00000000-7fffffff", 58)];
        let given = Cursor {
            as_of_ns: 12,
            offset: 100,
            count: 1_440,
            choice: Some(-7),
            heads: heads.map(|(at, head)| (at.to_string(), head)).into(),
        };
        assert_eq!(Cursor::of(&given.text()).unwrap(), Some(given.clone()));
        let named = Cursor {
            choice: None,
            ..given
        };
        assert_eq!(Cursor::of(&named.text()).unwrap(), Some(named));
        assert_eq!(Cursor::of("").unwrap(), None);
        for bad in [
            "lake:12:100:1440:7",
            "lake:12:100:1440:",
            "lake:12:100:",
            "lake:12",
            "book:12:100:1440:7:",
            "lake:12:-1:1440:7:",
            "lake:12:1:-1:7:",
            "lake:12:1:2:7:x",
            "lake:12:1:2:x:",
        ] {
            let refused = Cursor::of(&URL_SAFE_NO_PAD.encode(bad)).unwrap_err();
            assert_eq!(refused, "cursor: not a cursor this lake gave", "{bad}");
        }
    }
}
