//! Request body decoding (ruling M4c-Q21, `rpc.md` §9.2).

use kiyome_codec::Options;
use kiyome_rpc::ErrorReply;
use serde::de::DeserializeOwned;

/// The absolute decode budget of one request body, in `kiyome_codec` units (ruling: M4c-Q21).
pub const BODY_MAX_ELEMENTS: u64 = 65_536;

/// The most structs inside each other in one request body: the 40 that the HTTP API takes and what
/// the RPC form has around them (ruling: M5-Q86). Only a sidecar in a sidecar nests without end,
/// and its frames can overflow a worker's stack.
pub const BODY_MAX_STRUCTS: usize = 48;

/// The most lists, maps and structs inside each other in one request body (ruling: M5-Q92). An
/// answer has more of them around an object than its request had, and a reader ends at 256.
pub const BODY_MAX_DEPTH: usize = 240;

/// msgpack nil.
const NIL: u8 = 0xc0;

/// Decodes a request body. A nil body is `T::default()`, answered normally; a failure is
/// `codec.decoder: <message>` and ends the stream (`rpc.md` §9.2: only the prefix is Consul's).
///
/// # Errors
/// The decode failure as an [`ErrorReply::end`].
pub fn decode_body<T: DeserializeOwned + Default>(body: &[u8]) -> Result<T, ErrorReply> {
    if body == [NIL] {
        return Ok(T::default());
    }
    let mut opts = Options::consul();
    opts.max_elements = Some(BODY_MAX_ELEMENTS);
    opts.max_struct_depth = Some(BODY_MAX_STRUCTS);
    opts.max_depth = Some(BODY_MAX_DEPTH);
    kiyome_codec::from_slice_with(body, opts)
        .map_err(|e| ErrorReply::end(format!("codec.decoder: {e}")))
}
