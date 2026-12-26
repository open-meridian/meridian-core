//! A read's cursor (M2 section 5 rules 1 and 3): where its next page starts,
//! the cut-off every page reads at, and the marks the first page read before
//! it fixed that cut-off. A later page is marked where its first was, and is
//! never made by a member behind it.

use std::collections::{BTreeMap, HashMap};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use meridian_bus::read_after;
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
    pub offset: usize,
    /// The first page's heads, each partition's.
    pub heads: BTreeMap<String, u64>,
}

impl Cursor {
    pub fn text(&self) -> String {
        let mut bytes = format!("lake:{}:{}:", self.as_of_ns, self.offset).into_bytes();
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
            let mut parts = bytes.splitn(4, |byte| *byte == b':');
            let lake = parts.next()? == b"lake";
            let mut number = || std::str::from_utf8(parts.next()?).ok()?.parse::<i64>().ok();
            let (as_of_ns, offset) = (number()?, number()?);
            let marks = Watermark::decode(parts.next()?).ok()?;
            let heads = marks.partitions.into_iter();
            lake.then_some(Cursor {
                as_of_ns,
                offset: usize::try_from(offset).ok()?,
                heads: heads.map(|at| (at.partition, at.sequence)).collect(),
            })
        };
        let bad = || "cursor: not a cursor this lake gave".to_string();
        read().map(Some).ok_or_else(bad)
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

impl Lake {
    /// The marks of a read of `kind` whose caller fixes its cut-off itself,
    /// once it has them, and names it to each read it makes.
    pub(crate) fn marks_of_the_past(
        &self,
        reader: &Reader,
        kind: DataType,
        sources: Option<&SourceChoice>,
    ) -> crate::pages::Marks {
        let sources = sources.cloned().unwrap_or_default();
        let latest = When::Latest { at_ns: 0 };
        let of = crate::pages::marked(&self.config(), reader, kind, &sources, &latest);
        crate::pages::Marks::before(self.store.as_ref(), of, true)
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

    /// Refused where the later page at `cursor`, its answer just made again,
    /// may start past rows it owes: its place counts the rows before it, and
    /// retention removed some of a dataset it answers from since its cut-off.
    /// Asked once the rows are chosen, so a removal they show is found.
    // A removal's own `recorded_before_ns` spares no read: a page's window is
    // by valid time or by sequence, and no rule holds a row's valid time to
    // when it was recorded.
    // A stated limit: a removal is stamped before it commits, by its writer's
    // clock, and the cut-off is its member's: one stamped before the cut-off
    // and first seen after the first page's rows were chosen is not found.
    pub(super) fn none_removed(
        &self,
        cursor: Option<&Cursor>,
        marks: &crate::pages::Marks,
    ) -> Result<(), String> {
        let Some(cursor) = cursor else {
            return Ok(());
        };
        let removed = self
            .store
            .removed_since(&marks.datasets(), cursor.as_of_ns)
            .map_err(|failed| failed.to_string())?;
        if removed {
            return Err(
                "cursor: retention removed rows of a dataset this read answers from after its \
                 first page's cut-off: ask again from the first page"
                    .into(),
            );
        }
        Ok(())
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

    #[test]
    fn a_cursor_says_its_cut_off_its_place_and_its_marks() {
        let heads = [("a:daily", 7), ("a:daily/00000000-7fffffff", 58)];
        let given = Cursor {
            as_of_ns: 12,
            offset: 100,
            heads: heads.map(|(at, head)| (at.to_string(), head)).into(),
        };
        assert_eq!(Cursor::of(&given.text()).unwrap(), Some(given));
        assert_eq!(Cursor::of("").unwrap(), None);
        for bad in [
            "lake:12:100",
            "lake:12",
            "book:12:100:",
            "lake:12:-1:",
            "lake:12:1:x",
        ] {
            let refused = Cursor::of(&URL_SAFE_NO_PAD.encode(bad)).unwrap_err();
            assert_eq!(refused, "cursor: not a cursor this lake gave", "{bad}");
        }
    }
}
