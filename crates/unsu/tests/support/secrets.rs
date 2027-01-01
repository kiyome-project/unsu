//! Looks for a secret in what an agent wrote, in the forms that it can take there (SEC-004).
#![allow(dead_code)] // each test crate uses a different part

/// `bytes` as base64 without padding.
pub fn base64(bytes: &[u8]) -> String {
    const ABC: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for three in bytes.chunks(3) {
        let bits = (0..3).fold(0, |n, i| {
            n << 8 | usize::from(three.get(i).copied().unwrap_or(0))
        });
        for i in 0..=three.len() {
            out.push(char::from(ABC[bits >> (18 - 6 * i) & 63]));
        }
    }
    out
}

/// `mark` as it is, as hex, as the numbers of its bytes, and as base64 wherever it begins in what was
/// encoded.
fn forms(mark: &str) -> Vec<String> {
    let bytes = mark.as_bytes();
    let hex: Vec<_> = bytes.iter().map(|b| format!("{b:02x}")).collect();
    let hex = hex.concat();
    let numbers = format!("{bytes:?}");
    let mut all = vec![
        mark.to_owned(),
        hex.to_uppercase(),
        hex,
        numbers.trim_matches(['[', ']']).to_owned(),
    ];
    for before in 0..3 {
        let text = base64(&[&vec![0; before], bytes].concat());
        // What its neighbours have no part in.
        let (first, last) = ((before * 8).div_ceil(6), (before + bytes.len()) * 8 / 6);
        all.push(text[first..last].to_owned());
    }
    let for_url: Vec<String> = all[4..]
        .iter()
        .map(|t| t.replace('+', "-").replace('/', "_"))
        .collect();
    all.extend(for_url);
    all
}

/// The first line of `text` that has one of `marks`, in any form.
pub fn leak<'a>(text: &'a str, marks: &[&str]) -> Option<&'a str> {
    let forms: Vec<String> = marks.iter().flat_map(|m| forms(m)).collect();
    text.lines().find(|l| forms.iter().any(|f| l.contains(f)))
}

#[test]
fn a_secret_is_found_in_each_form() {
    const MARK: &str = "unsu-test-mark-0";
    assert_eq!(base64(b"unsu-test"), "dW5zdS10ZXN0");
    assert_eq!(base64(b"unsu"), "dW5zdQ");
    for before in ["", "a", "ab", "abc"] {
        let text = format!(
            "one\n{}\n",
            base64(format!("{before}{MARK} and more").as_bytes())
        );
        assert!(leak(&text, &["other", MARK]).is_some(), "{before}");
    }
    let debug = format!("{:?}", format!("x{MARK}y").as_bytes());
    for text in [
        debug,
        format!("a {MARK}"),
        "756e73752D746573742d6d61726b2d30".to_lowercase(),
    ] {
        assert!(leak(&text, &[MARK]).is_some(), "{text}");
    }
    assert_eq!(leak("one\nunsu-test-mark-\n", &[MARK]), None);
}
