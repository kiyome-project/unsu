//! `Internal.EventFire` (`events.md` §2.5).

use kiyome_gossip::{PoolError, SerfError};
use kiyome_rpc::{ErrorReply, Reply};
use unsu_rpc::{Method, encode_reply};
use unsu_structs::EventFireRequest;

use crate::Server;

/// Before the name of an event of a user on the wire (`gossip.md` §13.4).
pub const USER_EVENT: &str = "consul:event:";

impl Server {
    /// Sends the event to the pool without a look into it: any agent can send one past the servers.
    // ruling: M14-Q15
    pub(super) fn event_fire(&self, r: &EventFireRequest) -> Reply {
        // unsu text
        let lan = self.lan().ok_or_else(|| {
            ErrorReply::from("error broadcasting event: no gossip pool".to_owned())
        })?;
        let name = format!("{USER_EVENT}{}", r.name);
        let payload = r.payload.as_ref().map_or(&[][..], |p| &p.0);
        lan.user_event(&name, payload).map_err(|e| {
            let why = match e {
                // §2.4
                PoolError::Serf(SerfError::EventTooLarge { max, .. }) => {
                    if name.len() + payload.len() > max {
                        format!("user event exceeds configured limit of {max} bytes before encoding")
                    } else {
                        format!(
                            "encoded user event exceeds configured limit of {max} bytes after encoding"
                        )
                    }
                }
                e => e.to_string(),
            };
            ErrorReply::from(format!("error broadcasting event: {why}"))
        })?;
        // Always `Index` 1.
        encode_reply(Method::InternalEventFire, &self.meta(1))
    }
}
