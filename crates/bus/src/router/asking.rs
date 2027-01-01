//! The bus as an asker routes and as a member serves by owner (M5 4.2,
//! 5.2, 5.4): its sender, its owner values, and each request sent to its
//! owner by the map, re-routed once and held while nobody serves.

use std::sync::Arc;
use std::time::Duration;

use meridian_clock::Deadline;
use meridian_domain::v1::Envelope;

use super::Bus;
use crate::backend::{BusError, Handler};
use crate::routing::{self, Address, Heard, Next, OwnerMap, OwnerMapReader, Retry};

/// The items a request names, in its row's order: an account, a range, the
/// sender's kept-state range. Every asker's is [`routing::items_of`]; until
/// one is given every request is addressed `any`.
pub type ItemsOf = Arc<dyn Fn(&str, &Envelope) -> Vec<String> + Send + Sync>;

/// The map a bus routes its requests by.
#[derive(Clone)]
pub enum RoutedBy {
    /// With its reader: an account it doesn't hold is looked up, and it is
    /// read first where a refusal says to (M5 5.1, 5.4).
    Reader(Arc<OwnerMapReader>),
    /// Alone, on what it holds.
    Map(Arc<OwnerMap>),
}

impl RoutedBy {
    fn map(&self) -> &OwnerMap {
        match self {
            RoutedBy::Reader(reader) => reader.map(),
            RoutedBy::Map(map) => map,
        }
    }
}

impl From<Arc<OwnerMapReader>> for RoutedBy {
    fn from(reader: Arc<OwnerMapReader>) -> Self {
        RoutedBy::Reader(reader)
    }
}

impl From<Arc<OwnerMap>> for RoutedBy {
    fn from(map: Arc<OwnerMap>) -> Self {
        RoutedBy::Map(map)
    }
}

/// What the asker's routing holds: its map, and how a request's items are
/// read.
#[derive(Clone)]
pub(super) struct Asking {
    by: RoutedBy,
    items_of: ItemsOf,
}

/// What one request names: its row, its item, and whether that is an
/// account, routed by the partition the map holds it in (5.1).
struct Asked<'a> {
    row: &'a routing::Row,
    item: &'a str,
    account: bool,
    /// Whether its asker named its owner ([`Bus::call_named`]): never sent
    /// to `any`.
    named: bool,
}

/// The item a request of `row` that names `items` is routed by, and whether
/// it is an account: routed by the partition the map holds it in everywhere
/// after (5.1). None for a row the asker splits or fans out, or one naming no
/// item: `any`, the member's split and hand-on answering until the asker's
/// split and assembly land.
fn item_of(row: &routing::Row, items: &[String]) -> (String, bool) {
    match (row.key, items.first()) {
        (routing::Key::Control, _) | (routing::Key::AccountElseControl, None) => {
            ("control".to_string(), false)
        }
        (routing::Key::Account | routing::Key::AccountElseControl, Some(account)) => {
            (account.clone(), true)
        }
        // An item the request names: a partition, the sender's range.
        (routing::Key::Field(_) | routing::Key::SenderInstance, Some(item)) => {
            (item.clone(), false)
        }
        _ => (String::new(), false),
    }
}

impl RoutedBy {
    /// Where the request that names `asked` goes: its account looked up
    /// first where the map holds no owner for it, for no longer than
    /// [`looking_up`] gives of its `deadline`. One the record places
    /// nowhere, or whose lookup is not answered, goes to `any`.
    async fn address(&self, asked: &Asked<'_>, deadline: &Deadline) -> Address {
        let &Asked {
            row, item, account, ..
        } = asked;
        let map = self.map();
        let unowned = || {
            let owned = row.answerer != routing::Answerer::Any;
            account && owned && map.owner(row.store, item, true).is_none()
        };
        if let (RoutedBy::Reader(reader), true) = (self, unowned()) {
            let read = reader.look_up(row.store, item, &looking_up(deadline)).await;
            // A member that passes it on names no asker, so which way it
            // went shows in no other line.
            if unowned() {
                let why = read
                    .err()
                    .map_or("placed nowhere".into(), |why| why.to_string());
                tracing::info!("{item} of {} is asked of any: {why}", row.store);
            }
        }
        routing::address(map, row, item, account)
    }

    /// Learn again who owns what `asked` names, once nobody serves the owner
    /// the map holds: it may have moved, and nobody there can say so. Its
    /// account is looked up, for no longer than a miss's is; of anything
    /// else the reader's next read is made now, and not waited for.
    async fn ask_again(&self, asked: &Asked<'_>, deadline: &Deadline) {
        let (RoutedBy::Reader(reader), false) = (self, asked.item.is_empty()) else {
            return;
        };
        let (store, item) = (asked.row.store, asked.item);
        if !asked.account {
            reader.read_soon();
        } else if let Err(why) = reader.look_up(store, item, &looking_up(deadline)).await {
            tracing::debug!("{item} of {store} is held for the owner it had: {why}");
        }
    }

    /// Where the request that names `asked`, last sent to `sent`, goes now:
    /// only where the map names a newer owner, or the account in another
    /// partition. A re-route followed at an equal token (a reader naming its
    /// writer) keeps asking where it went.
    fn newer(&self, asked: &Asked<'_>, sent: &Address) -> Option<Address> {
        let &Asked {
            row, item, account, ..
        } = asked;
        let (by, owner) = self.map().owner(row.store, item, account)?;
        let newer = sent.routed.as_ref().is_none_or(|sent| {
            sent.item != by || owner.token > routing::Token::new(sent.generation, sent.epoch)
        });
        newer.then(|| Address {
            owner: routing::addressed(row.answerer, &owner),
            routed: Some(owner.token.routed(&by)),
        })
    }
}

/// When a request's lookup, or the map's read before its re-send, must have
/// ended: after
/// [`routing::LOOK_UP_WITHIN`], or half of what its `deadline` leaves where
/// that is less, the rest being the request's own.
fn looking_up(deadline: &Deadline) -> Deadline {
    Deadline::after(routing::LOOK_UP_WITHIN.min(deadline.left() / 2))
}

impl Bus {
    /// How long this bus waits for a request asked with `timeout`, its
    /// default where that is none: no later than the deadline its `stamp`
    /// carries, by this bus's clock.
    pub(super) fn wait_of(&self, timeout: Option<Duration>, stamp: &super::Stamp) -> Duration {
        let wait = timeout.unwrap_or(self.default_timeout);
        match stamp.deadline_ns {
            0 => wait,
            ends => {
                let left = ends.saturating_sub(self.clock.now_ns());
                wait.min(Duration::from_nanos(u64::try_from(left).unwrap_or(0)))
            }
        }
    }

    /// What a server of the broker has refused this bus of `topic` on the
    /// connection it has now ([`crate::backend::Backend::refused`]): its
    /// subscription to it, and its publishes to it.
    pub fn refused(&self, topic: &str) -> crate::backend::Refusals {
        self.backend_for(topic).refused(topic)
    }

    /// The bytes one message on `topic` may be at most
    /// ([`crate::backend::Backend::payload_most`]).
    pub fn payload_most(&self, topic: &str) -> usize {
        self.backend_for(topic).payload_most()
    }

    /// Give up the connection `topic` is routed on and make it again
    /// ([`crate::backend::Backend::reconnect`]).
    pub async fn reconnect(&self, topic: &str) -> crate::Result<()> {
        self.backend_for(topic).reconnect().await
    }

    /// What every server of the broker `topic` is routed to answers this
    /// member's login, asked at once
    /// ([`crate::backend::Backend::login_refused`]).
    pub async fn login_refused(&self, topic: &str) -> crate::backend::LoginAnswer {
        self.backend_for(topic).login_refused().await
    }

    /// Send as `sender` from now on (M5 4.1): the component's name, which
    /// a store's own login is too (M5 section 9); without this call, the
    /// credential's user, which the bus takes from its URL by itself.
    pub fn send_as(&self, sender: &str) -> Result<(), String> {
        if !routing::is_sender(sender) {
            return Err(format!("{sender:?} cannot stand as a sender segment"));
        }
        for backend in self.backends.values() {
            backend.send_as(sender);
        }
        Ok(())
    }

    /// Serve every topic served here that `serves` names to requests
    /// addressed `owner` too (M5 4.2): `g<n>` once the seat's eager raise is
    /// done, `r<n>` for a member serving reads from group n's database. Each
    /// in a queue group of that owner's own, so one member answers it. A
    /// topic served after this is offered to `owner` as it is served, until
    /// the owner is left ([`Bus::leave_owner`]): which came first says
    /// nothing of what is answered.
    pub fn serve_owner(
        &self,
        owner: &str,
        serves: impl Fn(&str) -> bool + Send + Sync + 'static,
    ) -> Result<(), String> {
        if !routing::is_owner(owner) {
            return Err(format!("{owner:?} cannot stand as an owner segment"));
        }
        let serves: super::Serves = Arc::new(serves);
        let offered: Vec<(String, Handler)> = {
            // Said under the handlers' lock: one registered meanwhile is
            // offered here or by `register`, and never by both.
            let handlers = self.handlers.read().expect("handler lock poisoned");
            self.owners
                .write()
                .expect("owners poisoned")
                .push((owner.to_string(), Arc::clone(&serves)));
            handlers
                .iter()
                .filter(|(topic, _)| routing::takes_tail(topic) && serves(topic))
                .map(|(topic, handler)| (topic.clone(), Arc::clone(handler)))
                .collect()
        };
        for (topic, handler) in offered {
            self.offer_to_owner(&topic, owner, handler);
        }
        Ok(())
    }

    /// Answer as writer group `group`'s writer (M5 4.2): every topic served
    /// here at `g<n>`, and at `r<n>` what its readers answer, the writer one
    /// of them. A store says it once its eager raise is done.
    pub fn serve_as_writer_of(&self, group: u32) -> Result<(), String> {
        self.serve_owner(&routing::writer(group), |_| true)?;
        self.serve_as_reader_of(group)
    }

    /// Answer `r<n>` for writer group `group`, whose database this member
    /// reads (4.2): the topics whose row the contract gives to its readers.
    pub fn serve_as_reader_of(&self, group: u32) -> Result<(), String> {
        self.serve_owner(&routing::readers(group), |topic| {
            routing::row(topic).is_some_and(|row| row.answerer == routing::Answerer::Readers)
        })
    }

    /// `handler` held as `topic`'s here, and offered to each owner value
    /// this member answers ([`Bus::serve_owner`]).
    pub(super) fn register(&self, topic: &str, handler: &Handler) {
        let owners: Vec<String> = {
            let mut handlers = self.handlers.write().expect("handler lock poisoned");
            handlers.insert(topic.to_string(), Arc::clone(handler));
            self.owners
                .read()
                .expect("owners poisoned")
                .iter()
                .filter(|(_, serves)| routing::takes_tail(topic) && serves(topic))
                .map(|(owner, _)| owner.clone())
                .collect()
        };
        for owner in owners {
            self.offer_to_owner(topic, &owner, Arc::clone(handler));
        }
    }

    fn offer_to_owner(&self, topic: &str, owner: &str, handler: Handler) {
        let handler = routing::asked::addressed(owner, handler);
        self.backend_for(topic)
            .serve_owner(topic, &self.instance_id, owner, handler);
    }

    /// Serve `topic` to requests addressed `owner` alone, never `any`
    /// (4.2, 4.3): a row whose owner segment names one writer group, as a
    /// store's shard raise does. Several owners' handlers of one topic may
    /// stand in one process, each answering its own.
    pub fn serve_for<F>(&self, topic: &str, owner: &str, handler: F)
    where
        F: Fn(Envelope) -> crate::HandlerReply + Send + Sync + 'static,
    {
        if self.declines(topic) {
            return;
        }
        let handler = self.held_to_read_after(topic, Arc::new(handler));
        let handler = self.routed(topic, handler);
        // INTERIM(v32): a fenced writer refuses here what the lake's hand-on or `any` still brings it, until A2 (v32.2); its drain of its owner values takes this place.
        let handler = self.refused_once_fenced(topic, handler);
        self.handlers
            .write()
            .expect("handler lock poisoned")
            .insert(served_here(topic, Some(owner)), Arc::clone(&handler));
        self.backend_for(topic)
            .serve_owner(topic, &self.instance_id, owner, handler);
    }

    /// Ask `topic` of `owner` itself, as [`Bus::call`] does otherwise:
    /// answered here only where this process serves that owner
    /// ([`Bus::serve_for`]), else on the request's six tokens to whoever
    /// does (4.1, 4.2).
    pub async fn call_owner(
        &self,
        topic: &str,
        owner: &str,
        payload_type: &str,
        payload: Vec<u8>,
        timeout: Option<Duration>,
    ) -> crate::Result<(String, Vec<u8>)> {
        if !routing::is_owner(owner) {
            return Err(BusError::NotPublishable(format!("{topic} to {owner:?}")));
        }
        let stamp = super::Stamp::default();
        self.asked(
            topic,
            Some(owner),
            payload_type,
            payload,
            None,
            timeout,
            &stamp,
        )
        .await
    }

    /// Ask `topic` of the owner `named` says, by its token: what one of a
    /// store's writers asks another for, the ownership record read already.
    /// From there it is [`Bus::ask_owner`]'s: the routed token stamped,
    /// re-routed once on an ownership refusal, held while nobody serves the
    /// owner asked, all inside `timeout` (M5 5.2 to 5.4). The map this bus
    /// routes by learns what `named` says, and where it holds a newer owner
    /// that one is asked first. Never sent to `any`, nor answered here.
    pub async fn call_named(
        &self,
        topic: &str,
        named: &routing::asked::OwnershipFacts,
        payload_type: &str,
        payload: Vec<u8>,
        timeout: Option<Duration>,
        stamp: &super::Stamp,
    ) -> crate::Result<(String, Vec<u8>)> {
        self.may_send(topic)?;
        let segment = named.owner_segment.as_str();
        let Some(row) = routing::row(topic).filter(|_| routing::is_owner(segment)) else {
            return Err(BusError::NotPublishable(format!("{topic} to {segment:?}")));
        };
        let timeout = self.wait_of(timeout, stamp);
        let deadline = Deadline::after(timeout);
        let envelope = self.request_of(topic, payload_type, payload, None, timeout, stamp);
        let (item, account) = item_of(&row, &routing::items_of(topic, &envelope));
        let by = self
            .asking
            .get()
            .map_or_else(|| Arc::new(OwnerMap::new()).into(), |to| to.by.clone());
        let token = routing::Token::new(named.owner_generation, named.owner_epoch);
        if account {
            by.map().seed_account(row.store, &item, &named.item);
        }
        by.map()
            .correct(row.store, &named.item, segment, token, named.map_position);
        let asked = Asked {
            row: &row,
            item: &item,
            account,
            named: true,
        };
        let said = Address {
            owner: segment.to_string(),
            routed: (!token.is_none()).then(|| token.routed(&named.item)),
        };
        let sent = by.newer(&asked, &said).unwrap_or(said);
        let backend = Arc::clone(self.backend_for(topic));
        let answered = self
            .asked_of(&backend, topic, envelope, &deadline, &by, &asked, sent)
            .await?;
        Ok((answered.payload_type, answered.payload))
    }

    /// The request of `topic` this bus sends, stamped, with when its asker
    /// stops waiting for it.
    pub(super) fn request_of(
        &self,
        topic: &str,
        payload_type: &str,
        payload: Vec<u8>,
        correlation_id: Option<&str>,
        timeout: Duration,
        stamp: &super::Stamp,
    ) -> Envelope {
        let message_id = uuid::Uuid::new_v4().to_string();
        let mut meta = self.meta(&message_id, topic, correlation_id, None, stamp);
        // Contract 31, row 1: a request core sends carries when its caller
        // stops waiting, beside its sending.
        let sent_at_ns = meta.published_at_ns;
        crate::time_left::stamp(&mut meta, sent_at_ns, timeout);
        Envelope {
            meta: Some(meta),
            payload_type: payload_type.to_string(),
            payload,
        }
    }

    /// A request nobody here serves, asked of whoever does: of `owner`
    /// itself where one is named, else by the map ([`Bus::ask_owner`]).
    pub(super) async fn ask_elsewhere(
        &self,
        topic: &str,
        owner: Option<&str>,
        envelope: Envelope,
        timeout: Duration,
    ) -> crate::Result<Envelope> {
        match owner {
            Some(owner) => {
                let backend = Arc::clone(self.backend_for(topic));
                backend.request_to(topic, owner, envelope, timeout).await
            }
            None => self.ask_owner(topic, envelope, timeout).await,
        }
    }

    /// Stop serving requests addressed `owner`, first, before what was
    /// delivered is answered (M5 5.5: letting a seat go is a drain).
    pub fn leave_owner(&self, owner: &str) {
        self.owners
            .write()
            .expect("owners poisoned")
            .retain(|(served, _)| served != owner);
        for backend in self.backends.values() {
            backend.leave_owner(owner);
        }
    }

    /// [`Bus::leave_owner`] for every owner value this member answers: what
    /// a store's member does first when it stops, or lets its seat go.
    pub fn leave_owners(&self) {
        let served = std::mem::take(&mut *self.owners.write().expect("owners poisoned"));
        for (owner, _) in served {
            self.leave_owner(&owner);
        }
    }

    /// Wait, `at_most`, for every request delivered to this member so far to
    /// be answered, and say how many are not: what a writer letting its seat
    /// go does once it has left its owner values (M5 5.5). What it answers
    /// itself, asked in this process, is not counted: its asker ends with it.
    pub async fn answered(&self, at_most: Duration) -> usize {
        let each = self.backends.values().map(|to| to.answered(at_most));
        futures_util::future::join_all(each).await.iter().sum()
    }

    /// Route each request this bus asks by `map` (M5 5.1, 5.2), its items
    /// read by `items_of`. Set once; unset, every request is addressed
    /// `any`, as before.
    pub fn route_by(&self, map: impl Into<RoutedBy>, items_of: ItemsOf) -> Result<(), String> {
        let by = map.into();
        self.asking
            .set(Asking { by, items_of })
            .map_err(|_| "this bus already routes by a map".to_string())
    }

    /// Ask `topic` of whoever owns what it names (M5 5.2, 5.4): to the
    /// owner its map names, an account it doesn't hold looked up first, the
    /// routed token stamped; re-routed once on an
    /// ownership refusal; held while nobody serves the owner asked, to the
    /// deadline less `ANSWER_BACK`. Unrouted, or a row the map says nothing
    /// of, asked of `any`.
    pub(super) async fn ask_owner(
        &self,
        topic: &str,
        envelope: Envelope,
        timeout: Duration,
    ) -> crate::Result<Envelope> {
        let backend = Arc::clone(self.backend_for(topic));
        let Some((asking, row)) = self.asking.get().zip(routing::row(topic)) else {
            return backend.request(topic, envelope, timeout).await;
        };
        // One deadline for the lookup and for every attempt: each is given
        // what is left of it, time spent inside an attempt counted as time
        // spent holding is (5.4, "the time left travels with each attempt").
        let deadline = Deadline::after(timeout);
        let items = (asking.items_of)(topic, &envelope);
        let (item, account) = item_of(&row, &items);
        let asked = Asked {
            row: &row,
            item: &item,
            account,
            named: false,
        };
        let sent = if item.is_empty() {
            Address::any()
        } else {
            asking.by.address(&asked, &deadline).await
        };
        self.asked_of(
            &backend, topic, envelope, &deadline, &asking.by, &asked, sent,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn asked_of(
        &self,
        backend: &Arc<dyn crate::Backend>,
        topic: &str,
        envelope: Envelope,
        deadline: &Deadline,
        by: &RoutedBy,
        asked: &Asked<'_>,
        mut sent: Address,
    ) -> crate::Result<Envelope> {
        let &Asked {
            row, item, account, ..
        } = asked;
        let map = by.map();
        let mut retry = Retry::default();
        // Whether it was held once: its owner is asked after at the first.
        let mut held = false;
        loop {
            let left = deadline.left();
            let attempt = stamped(&envelope, &sent, self.clock.now_ns(), left);
            let answered = backend.request_to(topic, &sent.owner, attempt, left).await;
            let heard = match &answered {
                Ok(_) => Heard::Final,
                Err(BusError::NoHandler(_)) => Heard::NoResponders,
                Err(BusError::Timeout { .. }) => Heard::NotKnown,
                Err(BusError::HandlerFailed { detail, .. })
                    if routing::is_ownership_refusal(detail) =>
                {
                    Heard::Ownership(crate::backend::refusal_facts(detail).and_then(|facts| {
                        match facts.kind {
                            Some(meridian_pb::v1::refusal_facts::Kind::Ownership(said)) => {
                                Some(said)
                            }
                            _ => None,
                        }
                    }))
                }
                Err(_) => Heard::Final,
            };
            let next = retry.after(&heard, map, row, item, account, &sent);
            let row = &retry.asks(row);
            let asked = &Asked { row, ..*asked };
            match next {
                Next::Return => return answered,
                // With no more left than an answer needs to get back, an
                // attempt could only be refused as too short or end "not
                // known": the refusal is answered as it was heard.
                Next::Send(_) if routing::hold_budget(deadline.left()).is_zero() => {
                    return answered;
                }
                Next::Send(to) => sent = to,
                // Read or not, sent once more, by the same rule.
                Next::ReadFirst(unread) => {
                    let read = match by {
                        RoutedBy::Reader(reader) => reader.read_first(&looking_up(deadline)).await,
                        RoutedBy::Map(_) => false,
                    };
                    if routing::hold_budget(deadline.left()).is_zero() {
                        return answered;
                    }
                    sent = match read {
                        true => by.address(asked, deadline).await,
                        false => unread.clone(),
                    };
                    if asked.named && sent.owner == routing::ANY {
                        sent = unread;
                    }
                }
                // The second ownership refusal, as it came: "not the owner"
                // and "fenced" each reach the plugin UNAVAILABLE, retry-after
                // 1, with the reason and the facts (5.3; the sidecar's
                // refusals table).
                Next::Unavailable => return answered,
                Next::Hold => {
                    // Nothing was delivered: asked again at the interval or
                    // when the map changes, never past the deadline less
                    // ANSWER_BACK (5.4).
                    let spent = || routing::HOLD_EVERY > routing::hold_budget(deadline.left());
                    let mut newer = None;
                    if !held && !spent() {
                        held = true;
                        by.ask_again(asked, deadline).await;
                        newer = by.newer(asked, &sent);
                    }
                    if newer.is_none() {
                        if spent() {
                            return Err(BusError::HandlerFailed {
                                topic: topic.to_string(),
                                detail: routing::held_out(topic, &sent.owner),
                            });
                        }
                        tokio::select! {
                            () = meridian_clock::wait(routing::HOLD_EVERY) => {}
                            () = map.changed() => {}
                        }
                        newer = by.newer(asked, &sent);
                    }
                    if let Some(to) = newer {
                        sent = to;
                    }
                }
            }
        }
    }
}

/// The request as sent to `to` at `now_ns`: its routed token stamped (M2
/// section 5 rule 2), on writes as on reads, and this attempt's own pair of
/// times, which end with what the request's deadline leaves (M3 4.4).
fn stamped(envelope: &Envelope, to: &Address, now_ns: i64, left: Duration) -> Envelope {
    let mut envelope = envelope.clone();
    if let Some(meta) = envelope.meta.as_mut() {
        crate::time_left::stamp(meta, now_ns, left);
    }
    if let (Some(meta), Some(routed)) = (envelope.meta.as_mut(), to.routed.as_ref()) {
        meta.routed_tokens.retain(|held| held.item != routed.item);
        meta.routed_tokens.push(routed.clone());
    }
    envelope
}

/// The key a handler of `topic` is held under here: its topic, or where it
/// is served to one owner alone ([`Bus::serve_for`]) the subject it is
/// served on for that owner.
pub(super) fn served_here(topic: &str, owner: Option<&str>) -> String {
    owner.map_or_else(
        || topic.to_string(),
        |owner| routing::served_subject(topic, owner),
    )
}

#[cfg(test)]
#[path = "asking_tests.rs"]
mod tests;
