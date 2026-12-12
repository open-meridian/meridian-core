//! A person's answer to an authorisation, the part every client's shares:
//! the signed-in authorisation spent, and the delegation the consent makes.
//! What follows differs: a code for a client that redeems one
//! ([`Delegations::decide`]), none for a plugin's agent
//! ([`Delegations::consent_to_agent`]).

use super::*;

impl Delegations {
    /// The signed-in authorisation `id`, spent by the answer `confirm` came
    /// with: of two answers at once, one takes it.
    pub(super) fn spend_authorisation(
        &self,
        id: &str,
        confirm: &str,
        now_ns: i64,
    ) -> Result<Result<(Asked, Person), &'static str>, Unavailable> {
        let unread = || Unavailable("the authorisations in flight could not be read".into());
        let held = self
            .flight(|store| store.get(kind::AUTHORISATION, id, now_ns))
            .ok_or_else(unread)?;
        let Some(waiting) = held.and_then(read::<Waiting>) else {
            return Ok(Err("this authorisation has expired or was already used"));
        };
        let Some((_, expected)) = &waiting.signed_in else {
            return Ok(Err("nobody has signed in to this authorisation"));
        };
        if !same(expected.as_bytes(), confirm.as_bytes()) {
            return Ok(Err("this answer did not come from this sign-in"));
        }
        let taken = self
            .flight(|store| store.take(kind::AUTHORISATION, id, now_ns))
            .ok_or_else(unread)?;
        let Some(waiting) = taken.and_then(read::<Waiting>) else {
            return Ok(Err("this authorisation has expired or was already used"));
        };
        if now_ns - waiting.opened_at_ns > REQUEST_NS {
            return Ok(Err("this authorisation has expired or was already used"));
        }
        let Some((person, _)) = waiting.signed_in else {
            return Ok(Err("nobody has signed in to this authorisation"));
        };
        Ok(Ok((waiting.asked, person)))
    }
}

/// The delegation a person's consent to `asked` makes, for the days they
/// chose (at most the most a delegation lasts).
pub(super) fn granted(person: &Person, asked: &Asked, consent: Consent, now_ns: i64) -> Grant {
    let days = consent.days.clamp(1, MOST_NS / DAY_NS);
    Grant {
        subject: person.subject.clone(),
        display_name: person.display_name.clone(),
        client_id: asked.client.client_id.clone(),
        covers: consent.covers,
        directory_groups: person.directory_groups.clone(),
        expires_at_ns: now_ns + days * DAY_NS,
    }
}
