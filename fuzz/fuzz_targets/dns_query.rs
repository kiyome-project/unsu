//! No packet may end the process, and every reply is one that the client can take (ARC-6). The first
//! byte picks the transport, the config and what is found.
#![no_main]

libfuzzer_sys::fuzz_target!(|data: &[u8]| unsu_dns::fuzzing::query(data));
