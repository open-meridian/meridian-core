//! A write the lake takes from its write-ahead stream, held to its sender
//! (M5 3.4): no request delivered it, so [`super::admit`] never saw it. Its
//! subject names the one credential the broker lets publish there.

use super::asked::{answered_for, Counted};
use super::{class_of, component_of, count_of, release, Dropped, Sender, Verified};

/// Who published a write the stream held, as its subject names it.
#[derive(Clone)]
pub struct Streamed {
    asked: Verified,
    counted: Counted,
}

impl Streamed {
    /// The write of `instance`, its subject's own segment; empty where its
    /// subject names none, and it is nobody's. A refusal is counted by
    /// `clock` where `counts`: of the writer groups taking parts of one
    /// write, the one that answers it.
    pub fn by(
        instance: &str,
        clock: &std::sync::Arc<dyn meridian_clock::Clock>,
        counts: bool,
    ) -> Streamed {
        let asked = if instance.is_empty() {
            Verified::Unnamed
        } else {
            Verified::Sender(Sender {
                name: instance.to_string(),
                class: class_of(instance),
            })
        };
        Streamed {
            asked,
            counted: Counted {
                bound: true,
                clock: Some(clock.clone()),
                elsewhere: !counts,
            },
        }
    }

    /// Whether `meta` names the write's own sender as its publisher; else
    /// its refusal, as a request's is ([`super::admit`], step 2).
    // INTERIM(v32): of a write the lake takes from its write-ahead stream the envelope's topic is not compared with the stream's topic header, nor a core-only field of the envelope a plugin set refused (none is believed: its handler reads the sender its subject names; a field of its message core alone says is refused, by its handler), so step 2's topic and step 5 of M5 3.4 hold for a request alone; until A2 (v32.2) takes the stream off the write path
    pub fn agrees(&self, meta: Option<&crate::MessageMeta>) -> Result<(), String> {
        let said = meta.map_or("", |meta| meta.publisher_instance_id.as_str());
        let name = match &self.asked {
            Verified::Sender(sender) => sender.name.as_str(),
            _ => "",
        };
        let own = match component_of(name, release()) {
            Some(component) => component_of(said, release()) == Some(component),
            None => !name.is_empty() && said == name,
        };
        if own {
            return Ok(());
        }
        let why = Dropped::Publisher;
        if !self.counted.elsewhere {
            let now = self.counted.clock.as_ref().map(|clock| clock.now_ns());
            let topic = meta.map_or("", |meta| meta.topic.as_str());
            count_of(why, name, topic, now, self.counted.bound);
        }
        Err(why.refusal(&["publisher_instance_id"]).unwrap_or_default())
    }

    /// Run `answer` with the write's sender as its verified one.
    pub fn within<R>(&self, answer: impl FnOnce() -> R) -> R {
        answered_for(self.asked.clone(), self.counted.clone(), answer)
    }
}
