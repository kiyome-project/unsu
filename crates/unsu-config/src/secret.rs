//! Key material (SEC-004): zeroized on drop, never printed.

use std::fmt;

use zeroize::Zeroizing;

/// A secret config value such as `encrypt`. Its `Debug` prints `<redacted>`;
/// it has no `Display`, so no error or log line can carry it.
#[derive(Clone)]
pub struct Secret(Zeroizing<String>);

impl Secret {
    /// Wraps `value`; its buffer is zeroized when the secret is dropped.
    #[must_use]
    pub fn new(value: impl Into<String>) -> Self {
        Self(Zeroizing::new(value.into()))
    }

    pub(crate) fn from_zeroizing(value: Zeroizing<String>) -> Self {
        Self(value)
    }

    /// The secret text, for the one place that needs it (the keyring).
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

#[cfg(test)]
mod tests {
    use super::Secret;

    // req: SEC-004
    #[test]
    fn debug_is_redacted() {
        let s = Secret::new("unsu-test-key-not-a-secret-00009");
        assert_eq!(format!("{s:?}"), "<redacted>");
        assert_eq!(s.expose(), "unsu-test-key-not-a-secret-00009");
    }
}
