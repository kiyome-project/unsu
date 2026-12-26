//! No body of a request may end the process (ARC-6). The first byte picks the struct.
#![no_main]

libfuzzer_sys::fuzz_target!(|data: &[u8]| unsu_http::fuzzing::body(data));
