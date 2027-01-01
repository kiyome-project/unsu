//! The looks at the servers in use (ruling M12-Q25): one for each, whoever uses it, so that the cache
//! knows from when on it may be wrong.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{Notify, watch};
use tokio::time::{Instant, sleep_until};
use tokio_util::sync::{CancellationToken, DropGuard};

use crate::Client;
use crate::client::AtServer;

/// How often a server is looked at, and how long it has for its answer: what it no longer says is known
/// after 40 s.
// rulings: M12-Q13, Q25
pub(crate) const LOOK: Duration = Duration::from_secs(30);
pub(crate) const ANSWER: Duration = Duration::from_secs(10);
/// The look after a first bad one, as most elections are over by then, and after a first good one again
/// (unsu value).
const SOON: Duration = Duration::from_secs(5);
/// How long a server that had no leader must be in contact before that counts: it knows its leader some
/// seconds before it has what it missed (unsu value). Below [`SOON`], as the last contact is a bit older.
const CAUGHT_UP: Duration = Duration::from_secs(4);
/// How far apart two looks are at least.
const APART: Duration = Duration::from_secs(1);

/// What a server says of its leader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Contact {
    /// It knows one, and heard from it that long ago.
    Leader(Duration),
    /// It knows none, and last heard from one that long ago.
    Without(Duration),
    /// It knows none, or there was no room for its answer.
    Nothing,
    /// It does not answer.
    Silent,
}

/// Whether another server has a leader, asked once this one has none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Other {
    Unasked,
    Nobody,
    Leads(String),
}

/// What the last look saw.
#[derive(Clone, Debug)]
pub(crate) struct Sight {
    /// When the server last had contact to a leader.
    pub good: Instant,
    /// `good` is from the server. Else it is when the first look began, or since when no other was good.
    pub is_told: bool,
    is_bad: bool,
    /// It did not answer, and not at the look before either.
    pub is_silent: bool,
    pub other: Other,
}

impl Sight {
    /// From when on what the server says may be wrong; `None` while it follows a leader.
    pub fn out(&self) -> Option<Instant> {
        self.is_bad.then_some(self.good)
    }
}

/// `by` before `at`.
pub(crate) fn before(at: Instant, by: Duration) -> Instant {
    at.checked_sub(by).unwrap_or(at)
}

/// The looks at one server, until nobody has them any more.
pub(crate) struct Look {
    pub sight: watch::Receiver<Option<Sight>>,
    /// Since when no server was good, if that is long ago: before the first look this one is not sure either.
    doubt: Option<Instant>,
    again: Arc<Notify>,
    _end: DropGuard,
}

impl Look {
    pub fn start(client: Client, addr: &str, at: Arc<AtServer>) -> Arc<Self> {
        let (tell, sight) = watch::channel(None);
        let end = CancellationToken::new();
        let again = Arc::<Notify>::default();
        // What kept the agent from all servers may have kept this one from the others.
        let doubt = client.lost().filter(|lost| lost.elapsed() > ANSWER);
        let look = Self {
            sight,
            doubt,
            again: Arc::clone(&again),
            _end: end.clone().drop_guard(),
        };
        let addr = addr.to_owned();
        tokio::spawn(async move {
            end.run_until_cancelled(go_on(&client, &addr, (&at, &again), doubt, &tell))
                .await;
        });
        Arc::new(look)
    }

    /// The first look, or the last one: with `other` if the server has no leader.
    pub async fn seen(&self) -> Option<Sight> {
        let mut sight = self.sight.clone();
        let is_whole = |sight: &Option<Sight>| {
            let whole = |sight: &Sight| !sight.is_bad || sight.other != Other::Unasked;
            sight.as_ref().is_some_and(whole)
        };
        sight.wait_for(is_whole).await.ok()?.clone()
    }

    /// Something new came from the server although the last look was bad: the next one comes at once.
    pub fn again(&self) {
        let sight = self.sight.borrow();
        if sight.as_ref().is_some_and(|sight| sight.is_bad) {
            self.again.notify_one();
        }
    }

    /// From when on what the server says may be wrong.
    pub fn out(&self) -> Option<Instant> {
        let sight = self.sight.borrow();
        sight.as_ref().map_or(self.doubt, Sight::out)
    }

    /// When the server was last known to follow a leader.
    pub fn good(&self) -> Option<Instant> {
        self.sight.borrow().as_ref().map(|sight| sight.good)
    }
}

/// Looks at once and then every [`LOOK`].
async fn go_on(
    client: &Client,
    addr: &str,
    (server, again): (&AtServer, &Notify),
    doubt: Option<Instant>,
    tell: &watch::Sender<Option<Sight>>,
) {
    let (mut good, mut bad) = (None, 0_u32);
    // Whether another server has a leader, and when they were asked.
    let (mut other, mut others_asked) = (Other::Unasked, None::<Instant>);
    let mut was_woken = false;
    // Since when it is in contact again, after a bad look.
    let mut back = None;
    let first = Instant::now();
    loop {
        let at = Instant::now();
        let said = client.contact(addr, server).await;
        let leads = matches!(said, Contact::Leader(_));
        if let Contact::Leader(contact) | Contact::Without(contact) = said {
            let heard = before(at, contact);
            let has_caught_up = back.is_some_and(|back| leads || heard >= back + CAUGHT_UP);
            if bad == 0 || good.is_none() || has_caught_up {
                // It never goes back: a server that was started anew may not know it any more.
                good = good.max(Some(heard));
            }
            if let Some(lost) = doubt.filter(|_| leads && bad == 0 && tell.borrow().is_none()) {
                (good, bad) = (Some(lost), 1);
                tell.send_replace(Some(Sight {
                    good: lost,
                    is_told: true,
                    is_bad: true,
                    is_silent: false,
                    other: Other::Nobody,
                }));
            }
            if leads && bad > 0 && back.is_none() {
                back = Some(at);
                sleep_until(at + SOON).await;
                continue;
            }
        }
        let was_back = back.take().is_some();
        let is_first = tell.borrow().is_none();
        bad = match said {
            Contact::Leader(_) => 0,
            _ => bad.saturating_add(1),
        };
        let mut sight = Sight {
            good: good.or(doubt).unwrap_or(first),
            is_told: good.is_some(),
            is_bad: bad > 0,
            is_silent: said == Contact::Silent && bad > 1,
            other: Other::Unasked,
        };
        let is_early = was_woken && others_asked.is_some_and(|asked| asked.elapsed() < LOOK);
        if bad == 0 {
            others_asked = None;
        } else if is_early {
            sight.other = other.clone();
        }
        tell.send_replace(Some(sight.clone()));
        client.looked(sight.out().map(|out| out.max(first)));
        if sight.is_silent {
            // The next look has a new connection. The calls on this one end with what it says.
            server.follow.forget(addr);
        }
        // Not in each election: who uses the server stays for a second look.
        if !is_early && (bad > 1 || is_first && bad > 0) {
            others_asked = Some(Instant::now());
            other = client
                .other_leader(addr)
                .await
                .map_or(Other::Nobody, Other::Leads);
            sight.other = other.clone();
            tell.send_replace(Some(sight));
        }
        let next = at
            + if bad == 1 || was_back && bad > 0 {
                SOON
            } else {
                LOOK
            };
        was_woken = tokio::select! {
            () = sleep_until(next) => false,
            () = again.notified() => {
                sleep_until(at + APART).await;
                true
            }
        };
    }
}
