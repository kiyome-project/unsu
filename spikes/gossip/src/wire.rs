//! memberlist framing: message types, encryption, CRC, LZW compression and
//! compound packets (docs/protocol/gossip.md §3–§5).

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes128Gcm, Aes256Gcm, Nonce};

use crate::msgpack::{Error, Value};

pub const PING: u8 = 0;
pub const INDIRECT_PING: u8 = 1;
pub const ACK_RESP: u8 = 2;
pub const SUSPECT: u8 = 3;
pub const ALIVE: u8 = 4;
pub const DEAD: u8 = 5;
pub const PUSH_PULL: u8 = 6;
pub const COMPOUND: u8 = 7;
pub const USER: u8 = 8;
pub const COMPRESS: u8 = 9;
pub const ENCRYPT: u8 = 10;
pub const NACK_RESP: u8 = 11;
pub const HAS_CRC: u8 = 12;
pub const ERR: u8 = 13;
pub const HAS_LABEL: u8 = 244;

const NONCE: usize = 12;
const TAG: usize = 16;

/// A memberlist message: its type byte followed by msgpack.
pub fn message(kind: u8, body: &Value) -> Vec<u8> {
    let mut out = vec![kind];
    body.encode(&mut out);
    out
}

/// AES-GCM with encryption version 1 (no padding): `[1][nonce][sealed]`.
pub fn encrypt(key: &[u8], msg: &[u8], aad: &[u8]) -> Result<Vec<u8>, Error> {
    let mut nonce = [0u8; NONCE];
    getrandom::fill(&mut nonce).map_err(|e| Error(e.to_string()))?;
    let payload = Payload { msg, aad };
    let sealed = match key.len() {
        16 => Aes128Gcm::new_from_slice(key)
            .map_err(err)?
            .encrypt(&Nonce::from(nonce), payload),
        32 => Aes256Gcm::new_from_slice(key)
            .map_err(err)?
            .encrypt(&Nonce::from(nonce), payload),
        n => return Err(Error(format!("unsupported key length {n}"))),
    }
    .map_err(err)?;
    let mut out = Vec::with_capacity(1 + NONCE + sealed.len());
    out.push(1);
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&sealed);
    Ok(out)
}

/// Tries every key; accepts encryption versions 0 (PKCS7-padded) and 1.
pub fn decrypt(keys: &[Vec<u8>], buf: &[u8], aad: &[u8]) -> Result<Vec<u8>, Error> {
    if buf.len() < 1 + NONCE + TAG {
        return Err(Error("encrypted payload too short".into()));
    }
    let vsn = buf[0];
    if vsn > 1 {
        return Err(Error(format!("unsupported encryption version {vsn}")));
    }
    let nonce = Nonce::from(<[u8; NONCE]>::try_from(&buf[1..1 + NONCE]).map_err(err)?);
    for key in keys {
        let payload = Payload {
            msg: &buf[1 + NONCE..],
            aad,
        };
        let plain = match key.len() {
            16 => Aes128Gcm::new_from_slice(key)
                .map_err(err)?
                .decrypt(&nonce, payload),
            32 => Aes256Gcm::new_from_slice(key)
                .map_err(err)?
                .decrypt(&nonce, payload),
            _ => continue,
        };
        if let Ok(mut plain) = plain {
            if vsn == 0 {
                let pad = usize::from(*plain.last().unwrap_or(&0));
                if pad == 0 || pad > plain.len() {
                    return Err(Error("bad PKCS7 padding".into()));
                }
                plain.truncate(plain.len() - pad);
            }
            return Ok(plain);
        }
    }
    Err(Error("no installed keys could decrypt the message".into()))
}

fn err(e: impl std::fmt::Display) -> Error {
    Error(e.to_string())
}

/// Removes the optional label header, decrypts, and checks the CRC of a UDP
/// packet. Returns the inner message (type byte first).
pub fn open_packet(buf: &[u8], keys: &[Vec<u8>]) -> Result<Vec<u8>, Error> {
    if buf.first() == Some(&HAS_LABEL) {
        return Err(Error("labelled packets are not configured".into()));
    }
    let plain = if keys.is_empty() {
        buf.to_vec()
    } else {
        decrypt(keys, buf, b"")?
    };
    if plain.len() >= 5 && plain[0] == HAS_CRC {
        let expected = u32::from_be_bytes([plain[1], plain[2], plain[3], plain[4]]);
        if crc32fast::hash(&plain[5..]) != expected {
            return Err(Error("bad packet checksum".into()));
        }
        return Ok(plain[5..].to_vec());
    }
    Ok(plain)
}

/// Adds a CRC (peers speak protocol ≥ 5) and encrypts a UDP packet.
pub fn seal_packet(msg: &[u8], key: Option<&[u8]>) -> Result<Vec<u8>, Error> {
    let mut out = vec![HAS_CRC];
    out.extend_from_slice(&crc32fast::hash(msg).to_be_bytes());
    out.extend_from_slice(msg);
    match key {
        Some(k) => encrypt(k, &out, b""),
        None => Ok(out),
    }
}

/// Wraps a stream message: `[ENCRYPT][len u32][encrypted]`, the first five
/// bytes being the additional authenticated data.
pub fn seal_stream(msg: &[u8], key: Option<&[u8]>) -> Result<Vec<u8>, Error> {
    let Some(key) = key else {
        return Ok(msg.to_vec());
    };
    let len = (1 + NONCE + msg.len() + TAG) as u32;
    let mut out = vec![ENCRYPT];
    out.extend_from_slice(&len.to_be_bytes());
    let sealed = encrypt(key, msg, &out[..5])?;
    out.extend_from_slice(&sealed);
    Ok(out)
}

/// Splits a compound message body (after its type byte) into its parts.
pub fn split_compound(buf: &[u8]) -> Result<Vec<&[u8]>, Error> {
    let n = usize::from(*buf.first().ok_or_else(|| Error("empty compound".into()))?);
    let lens_end = 1 + 2 * n;
    if buf.len() < lens_end {
        return Err(Error("truncated compound lengths".into()));
    }
    let mut parts = Vec::with_capacity(n);
    let mut pos = lens_end;
    for i in 0..n {
        let len = usize::from(u16::from_be_bytes([buf[1 + 2 * i], buf[2 + 2 * i]]));
        let part = buf
            .get(pos..pos + len)
            .ok_or_else(|| Error("truncated compound part".into()))?;
        parts.push(part);
        pos += len;
    }
    Ok(parts)
}

/// Decodes a `compress` message body: `{Algo: 0, Buf: <LZW, LSB, 8-bit>}`.
pub fn decompress(body: &Value) -> Result<Vec<u8>, Error> {
    if body.get("Algo").and_then(Value::as_u64) != Some(0) {
        return Err(Error("unknown compression algorithm".into()));
    }
    let data = body
        .get("Buf")
        .and_then(Value::as_bytes)
        .ok_or_else(|| Error("compress without Buf".into()))?;
    weezl::decode::Decoder::new(weezl::BitOrder::Lsb, 8)
        .decode(data)
        .map_err(|e| Error(format!("lzw: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encryption_round_trips_and_binds_aad() {
        let key = [7u8; 32];
        let sealed = encrypt(&key, b"hello", b"aad").unwrap();
        assert_eq!(sealed[0], 1);
        assert_eq!(decrypt(&[key.to_vec()], &sealed, b"aad").unwrap(), b"hello");
        assert!(decrypt(&[key.to_vec()], &sealed, b"other").is_err());
        assert!(decrypt(&[vec![1u8; 16]], &sealed, b"aad").is_err());
    }

    #[test]
    fn packets_carry_a_crc() {
        let sealed = seal_packet(&[PING, 0x80], None).unwrap();
        assert_eq!(open_packet(&sealed, &[]).unwrap(), [PING, 0x80]);
        let mut bad = sealed.clone();
        bad[5] ^= 1;
        assert!(open_packet(&bad, &[]).is_err());
    }

    #[test]
    fn compound_parts_split() {
        let buf = [2, 0, 1, 0, 2, 0xaa, 0xbb, 0xcc];
        assert_eq!(
            split_compound(&buf).unwrap(),
            vec![&[0xaa][..], &[0xbb, 0xcc][..]]
        );
        assert!(split_compound(&[1, 0, 9]).is_err());
    }
}
