//! The routing model's checks: the maps on every tick, each answer as it
//! is given, each request at its end, and the whole run's rows and the
//! broker's record.

use super::*;

impl World {
    /// M5 5.1, checked on every tick: each entry only upward, never above
    /// the record.
    pub(super) fn check_maps(&mut self) {
        for asker in ASKERS {
            let map = self.maps[asker].entries.clone();
            if let Some(prev) = self.prev_maps.get(asker) {
                for (item, (was, is)) in prev.iter().zip(&map).enumerate() {
                    if is.1 < was.1 {
                        self.broken.push(format!(
                            "map-downward: {asker}'s entry for item {item} fell from {} to {}",
                            was.1, is.1
                        ));
                    }
                }
            }
            for (item, is) in map.iter().enumerate() {
                if is.1 > self.record.token(item) {
                    self.broken.push(format!(
                        "map-above-record: {asker}'s entry for item {item} at {}, the record's {}",
                        is.1,
                        self.record.token(item)
                    ));
                }
            }
            self.prev_maps.insert(asker, map);
        }
    }

    /// The checks on a member's answer, from the store's own record of the
    /// access, the record's answers and the request.
    pub(super) fn judge(&mut self, name: &'static str, ask: Ask, said: Said) {
        let item = ask.item;
        match said {
            Said::Served(mark) => {
                let access = self.accesses.get(&(ask.key(), name)).copied();
                let mut wrong = None;
                if let Some(access) = access {
                    // R1 (amendment 1): the token the head had admitted.
                    let held = access.own == Some(access.head)
                        && self.named.contains(&(item, access.head, name));
                    if !access.admitted || !held {
                        // The record's own owner at the head's token, its
                        // view behind the switch, is the instant move's
                        // artefact; any other member is deposed.
                        let owner = self.record.owner(item) == Some(name)
                            && self.record.token(item) == access.head;
                        let deposed = if owner {
                            ""
                        } else {
                            ", not the record's owner there"
                        };
                        wrong = Some(format!(
                            "holding {:?}, the head at {}{deposed}",
                            access.own, access.head
                        ));
                    }
                    let presented = access.own.unwrap_or_default();
                    if access.write && !self.named.contains(&(item, presented, name)) {
                        self.broken.push(format!(
                            "token-not-answered: {name} presented {presented} for item {item}, never the record's answer to it"
                        ));
                    }
                } else {
                    // A held copy: judged as a follower's (amendment D).
                    if ask.write || !self.named.iter().any(|n| n.0 == item && n.1 == mark.0) {
                        wrong = Some(format!("from memory at {}", mark.0));
                    }
                    let mut raised = self.raises.get(&item).into_iter().flatten();
                    if let Some((_, at)) = raised.find(|(t, _)| *t > mark.0) {
                        // M2 6.3's window, inside the bound, by route.
                        let member = &self.members[name];
                        let (route, path) = if Member::within(member.cut, now()) {
                            (
                                "cut off",
                                "held answers after the raise, no rule-5 signal yet: cut off",
                            )
                        } else if member.unread {
                            (
                                "woken",
                                "held answers after the raise, no rule-5 signal yet: woken",
                            )
                        } else {
                            (
                                "other",
                                "held answers after the raise, no rule-5 signal yet: other",
                            )
                        };
                        let late = now() - *at;
                        if late >= BOUND {
                            self.broken.push(format!(
                                "held-past-bound: {name}, {route}, answered {}'s read {} of item {item} from its held copy at {}, {late:?} after the raise",
                                ask.asker, ask.id, mark.0
                            ));
                        }
                        self.count(path);
                    }
                    if let Some((since, signal)) = self.dropped.get(&(name, item)) {
                        self.broken.push(format!(
                            "held-after-drop: {name} answered {}'s read {} of item {item} from its held copy at {}, cut off at {since:?}, {signal}",
                            ask.asker, ask.id, mark.0
                        ));
                    }
                }
                if let Some(how) = wrong {
                    self.broken.push(format!(
                        "non-owner-answered: {name} served {}'s {} {} of item {item} routed {} {how}, the record naming {:?} at {}",
                        ask.asker,
                        if ask.write { "write" } else { "read" },
                        ask.id,
                        ask.routed,
                        self.record.owner(item),
                        self.record.token(item),
                    ));
                }
                if let Some(after) = ask.read_after.filter(|after| *after > mark) {
                    self.broken.push(format!(
                        "behind-read-after: {name} answered {}'s read {} of item {item} at {mark:?}, its read_after {after:?}",
                        ask.asker, ask.id
                    ));
                }
                let older = self.admitted[item]
                    .range(..mark.0)
                    .map(|(_, seq)| *seq)
                    .max()
                    .unwrap_or(0);
                if older > mark.1 {
                    self.broken.push(format!(
                        "fold-missing-commit: {name} answered item {item} at {mark:?}, missing sequence {older} admitted under an older token"
                    ));
                }
            }
            Said::NotTheOwner(facts) | Said::Fenced(facts) => {
                let record = self.record.token(item);
                let named = facts.owner.map(|o| o.1).into_iter().chain(facts.held);
                if let Some(token) = named.filter(|t| *t > record).max() {
                    self.broken.push(format!(
                        "facts-above-record: {name} named {token} for item {item}, the record's {record}"
                    ));
                }
            }
            Said::NoResponders | Said::Denied => {}
        }
    }

    /// The settled-owner check, as the request is first published.
    pub(super) fn settle(&mut self, asker: &'static str, id: u64, item: usize) {
        let (group, token) = (self.record.assignments[item].group, self.record.token(item));
        let Some(owner) = self.record.owner(item) else {
            return;
        };
        if self.changed[item] + SETTLED <= now()
            && self.maps[asker].entries[item] == (group, token)
            && self.store.heads[&item] == token
            && self.subscribers(group) == [owner]
        {
            self.settled.insert((asker, id), (owner, group, now()));
        }
    }

    pub(super) fn ended(
        &mut self,
        asker: &'static str,
        id: u64,
        item: usize,
        deadline: Duration,
        end: &'static str,
    ) {
        self.event(Ev::Ended(asker, id, end));
        self.count(end);
        if now() > deadline + Duration::from_millis(1) {
            self.broken.push(format!(
                "ended-late: {asker}'s request {id} ended {end} at {:?}, past its deadline",
                now()
            ));
        }
        if let Some((owner, group, at)) = self.settled.remove(&(asker, id)) {
            let frozen = self.members[owner].frozen;
            let still = self.changed[item] + SETTLED <= at
                && self.subscribers(group) == [owner]
                && !(frozen.0 < now() && frozen.1 > at)
                && !self.lost.contains(&(asker, id));
            if still {
                self.count("settled requests");
                if end != "answered" {
                    self.broken.push(format!(
                        "settled-unanswered: {asker}'s request {id} for item {item}, owned by {owner} since before {at:?}, ended {end}"
                    ));
                }
            }
        }
    }

    /// The checks on the whole run, from the store's rows and the broker's
    /// record.
    pub(super) fn after_run(&self, outcome: &mut Outcome) {
        // R2: every row's sender is the credential that published it.
        for row in self.rows.iter().filter(|r| !MEMBERS.contains(&r.by)) {
            if row.sender != row.by {
                outcome.broken.push(format!(
                    "forged-sender: a row of item {} recorded as {}'s, published by {}",
                    row.item, row.sender, row.by
                ));
            }
        }
        // R6, from the broker's record: one publish after an ownership
        // refusal, none after the deadline.
        for ((asker, id), log) in &self.log {
            let mut refused = BTreeSet::new();
            let mut rerouted = 0;
            for logged in log {
                match logged {
                    Logged::Relayed {
                        attempt,
                        ownership: true,
                    } => {
                        refused.insert(*attempt);
                    }
                    Logged::Published {
                        by_asker: true,
                        attempt,
                        late,
                    } => {
                        if refused.contains(&(attempt - 1)) {
                            rerouted += 1;
                        }
                        if *late {
                            outcome.broken.push(format!(
                                "rerouted-twice: {asker}'s request {id} published past its deadline"
                            ));
                        }
                    }
                    _ => {}
                }
            }
            if rerouted > 1 {
                outcome.broken.push(format!(
                    "rerouted-twice: {asker}'s request {id} published {rerouted} times after an ownership refusal"
                ));
            }
        }
    }
}
