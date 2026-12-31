//! What a check does, and how often.

use std::time::Duration;

/// The least time between two runs (`checks.md` §2).
const INTERVAL_MIN: Duration = Duration::from_secs(1);

/// The most bytes of an output that are kept (`checks.md` §3.2, §6.2).
pub const OUTPUT_MAX: usize = 4096;

/// What a text in a list takes besides its bytes, and a header besides its name and its values: each has
/// an allocation of its own (ruling M9-Q20).
const TEXT: usize = 48;
const HEADER: usize = 2 * TEXT;

/// What a check does and how often. Equal plans are the same runner (ruling M11-Q9). `Debug` is not
/// derived, here and below: tokens and passwords are in it.
#[derive(Clone, PartialEq)]
pub struct Plan {
    /// What it asks.
    pub probe: Probe,
    /// From the end of a run to the start of the next.
    pub interval: Duration,
    /// The most that a run takes.
    pub timeout: Duration,
    /// The most bytes of an output that are kept.
    pub output_max: usize,
}

/// What a check asks, as its definition has it: nothing here is known to be a URL or an address.
#[derive(Clone, PartialEq)]
pub enum Probe {
    /// `checks.md` §3
    Http {
        /// The URL.
        url: String,
        /// The method; empty is GET.
        method: String,
        /// Names, each with its values.
        header: Vec<(String, Vec<String>)>,
        /// The body.
        body: String,
        /// Whether redirects are followed.
        redirects: bool,
        /// For `https`.
        tls: Tls,
    },
    /// `checks.md` §5.1
    Tcp {
        /// `host:port`
        addr: String,
        /// `None`: without TLS.
        tls: Option<Tls>,
    },
    /// `checks.md` §5.2
    Udp {
        /// `host:port`
        addr: String,
    },
    /// `checks.md` §5.3
    Grpc {
        /// `host:port[/service]`
        addr: String,
        /// `None`: without TLS.
        tls: Option<Tls>,
    },
    /// `checks.md` §5.4
    H2Ping {
        /// `host:port`
        addr: String,
        /// `None`: without TLS.
        tls: Option<Tls>,
    },
    /// `checks.md` §6
    Script {
        /// The program and its arguments.
        args: Vec<String>,
    },
    /// `checks.md` §7
    Docker {
        /// The container.
        container: String,
        /// The program in it and its arguments.
        args: Vec<String>,
    },
}

/// How a check uses TLS.
#[derive(Clone, PartialEq)]
pub struct Tls {
    /// The name that is asked for and that the certificate must have; empty is that of the address.
    pub name: String,
    /// Whether any certificate is good enough.
    pub skip_verify: bool,
}

impl Plan {
    /// A plan with the least interval and the timeout that counts (`checks.md` §2); zero is none, and a
    /// negative time of a definition counts as that. An `output_max` of 0 or above [`OUTPUT_MAX`] is
    /// that.
    #[must_use]
    pub fn new(probe: Probe, interval: Duration, timeout: Duration, output_max: usize) -> Self {
        let mut plan = Self {
            probe,
            interval: interval.max(INTERVAL_MIN),
            timeout,
            output_max,
        };
        if timeout.is_zero() {
            plan.timeout = Duration::from_secs(if plan.is_script() { 30 } else { 10 });
        }
        if !(1..=OUTPUT_MAX).contains(&output_max) {
            plan.output_max = OUTPUT_MAX;
        }
        plan
    }

    /// Whether it starts a program, so whether it needs the key for that (ruling M11-Q10): Docker too.
    #[must_use]
    pub fn is_script(&self) -> bool {
        matches!(self.probe, Probe::Script { .. } | Probe::Docker { .. })
    }

    /// The bytes that its texts take in memory, for the size of an agent's definitions. A text in a list
    /// takes some even if it is empty.
    #[must_use]
    pub fn size(&self) -> usize {
        fn list(texts: &[String]) -> usize {
            texts.iter().map(|t| TEXT + t.len()).sum()
        }
        let name = |tls: &Option<Tls>| tls.as_ref().map_or(0, |t| t.name.len());
        match &self.probe {
            Probe::Http {
                url,
                method,
                header,
                body,
                redirects: _,
                tls,
            } => {
                let header = header
                    .iter()
                    .map(|(name, values)| HEADER + name.len() + list(values))
                    .sum::<usize>();
                url.len() + method.len() + header + body.len() + tls.name.len()
            }
            Probe::Udp { addr } => addr.len(),
            Probe::Tcp { addr, tls } | Probe::Grpc { addr, tls } | Probe::H2Ping { addr, tls } => {
                addr.len() + name(tls)
            }
            Probe::Script { args } => list(args),
            Probe::Docker { container, args } => container.len() + list(args),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: Duration = Duration::from_secs(1);
    const MS: Duration = Duration::from_millis(1);

    fn udp() -> Probe {
        Probe::Udp {
            addr: "h:1".to_owned(),
        }
    }

    fn script() -> Probe {
        Probe::Script {
            args: vec!["true".to_owned()],
        }
    }

    fn docker() -> Probe {
        Probe::Docker {
            container: "c".to_owned(),
            args: vec!["true".to_owned()],
        }
    }

    // req: CHK-001 (checks.md §2)
    #[test]
    fn the_least_interval_and_the_timeouts() {
        let interval = |i| Plan::new(udp(), i, S, 0).interval;
        for (given, kept) in [
            (Duration::from_nanos(1), S),
            (999 * MS, S),
            (S, S),
            (1001 * MS, 1001 * MS),
            (1500 * MS, 1500 * MS),
        ] {
            assert_eq!(interval(given), kept);
        }
        let timeout = |probe, t| Plan::new(probe, 5 * S, t, 0).timeout;
        // No timeout, `0s` and a negative one are all zero here.
        assert_eq!(timeout(udp(), Duration::ZERO), 10 * S);
        for probe in [script(), docker()] {
            assert_eq!(timeout(probe, Duration::ZERO), 30 * S);
        }
        for probe in [udp(), script(), docker()] {
            assert_eq!(timeout(probe.clone(), MS), MS);
            assert_eq!(timeout(probe, 60 * S), 60 * S);
        }
    }

    // req: CHK-001 (checks.md §3.2)
    #[test]
    fn the_most_of_an_output() {
        for (given, kept) in [
            (0, 4096),
            (1, 1),
            (10, 10),
            (4096, 4096),
            (4097, 4096),
            (9000, 4096),
        ] {
            assert_eq!(Plan::new(udp(), S, S, given).output_max, kept);
        }
    }

    // req: CHK-001 (ruling M11-Q10)
    #[test]
    fn docker_is_a_script() {
        let (text, tls) = (String::new, || Tls {
            name: String::new(),
            skip_verify: false,
        });
        for (probe, is_script) in [
            (udp(), false),
            (
                Probe::Tcp {
                    addr: text(),
                    tls: None,
                },
                false,
            ),
            (
                Probe::Grpc {
                    addr: text(),
                    tls: None,
                },
                false,
            ),
            (
                Probe::H2Ping {
                    addr: text(),
                    tls: None,
                },
                false,
            ),
            (http(text(), Vec::new(), tls()), false),
            (script(), true),
            (docker(), true),
        ] {
            assert_eq!(Plan::new(probe, S, S, 0).is_script(), is_script);
        }
    }

    fn http(url: String, header: Vec<(String, Vec<String>)>, tls: Tls) -> Probe {
        Probe::Http {
            url,
            method: "GET".to_owned(),
            header,
            body: "12345".to_owned(),
            redirects: true,
            tls,
        }
    }

    // req: CHK-001 (ruling M11-Q13)
    #[test]
    fn every_text_counts_in_the_size() {
        let size = |probe| Plan::new(probe, S, S, 0).size();
        let text = |n| "x".repeat(n);
        let tls = |n| Tls {
            name: text(n),
            skip_verify: false,
        };
        // Many empty ones are not for nothing.
        let (each, pair) = (48, 96);
        let header = vec![(text(100), vec![text(1000), text(2000), text(0)])];
        assert_eq!(
            size(http(text(10), header, tls(7))),
            10 + 3 + 5 + 7 + pair + 100 + 3 * each + 3000
        );
        assert_eq!(size(Probe::Udp { addr: text(9) }), 9);
        for (tls, more) in [(None, 0), (Some(tls(4)), 4)] {
            let addr = text(9);
            assert_eq!(
                size(Probe::Tcp {
                    addr: addr.clone(),
                    tls: tls.clone()
                }),
                9 + more
            );
            assert_eq!(
                size(Probe::Grpc {
                    addr: addr.clone(),
                    tls: tls.clone()
                }),
                9 + more
            );
            assert_eq!(size(Probe::H2Ping { addr, tls }), 9 + more);
        }
        let args = vec![text(20), text(0)];
        assert_eq!(size(Probe::Script { args: args.clone() }), 20 + 2 * each);
        assert_eq!(
            size(Probe::Docker {
                container: text(5),
                args
            }),
            25 + 2 * each
        );
    }
}
