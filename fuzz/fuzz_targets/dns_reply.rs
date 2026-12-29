//! No packet from a recursor may end the process, only an answer to the question passes, and the client
//! can take what it gets (ARC-6). The first three bytes are how it asked, and its size.
#![no_main]

libfuzzer_sys::fuzz_target!(|data: &[u8]| unsu_dns::fuzzing::reply(data));
