//! The figures of this process, in the form of `/v1/agent/metrics` (agent-operations.md §5; ruling M13-Q14).
//!
//! The process has one set of them. A name and its labels are texts of the program, never of a request, so their
//! number is bounded by the code.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::{LazyLock, Mutex, MutexGuard, PoisonError};

use serde::{Serialize, Serializer};
use tokio::sync::watch;

/// The seconds of an interval.
pub const INTERVAL: i64 = 10;
/// Stands before each name.
const PREFIX: &str = "consul";

/// Names and values, sorted by name; an empty name is none. A value that is a path is shown as
/// `v1_health_node_`.
pub type Labels = [(&'static str, &'static str); 2];

/// No labels.
pub const NONE: Labels = [("", ""); 2];

type Key = (&'static str, Labels);

/// What came together under one name.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Seen {
    count: u64,
    sum: f64,
    squares: f64,
    min: f64,
    max: f64,
}

impl Seen {
    const EMPTY: Self = Self {
        count: 0,
        sum: 0.0,
        squares: 0.0,
        min: f64::INFINITY,
        max: f64::NEG_INFINITY,
    };

    fn add(&mut self, value: f64) {
        self.count += 1;
        self.sum += value;
        self.squares += value * value;
        self.min = self.min.min(value);
        self.max = self.max.max(value);
    }

    #[expect(clippy::cast_precision_loss, reason = "it is a figure to look at")]
    fn n(self) -> f64 {
        self.count as f64
    }

    /// That of a sample, as recorded; 0 for one value.
    fn stddev(self) -> f64 {
        let n = self.n();
        let squares = n * self.squares - self.sum * self.sum;
        if self.count < 2 || squares <= 0.0 {
            return 0.0;
        }
        (squares / (n * (n - 1.0))).sqrt()
    }
}

/// The figures of one interval, or of all.
#[derive(Debug)]
struct Figures {
    gauges: BTreeMap<Key, f64>,
    counters: BTreeMap<Key, Seen>,
    samples: BTreeMap<Key, Seen>,
}

impl Figures {
    const fn new() -> Self {
        Self {
            gauges: BTreeMap::new(),
            counters: BTreeMap::new(),
            samples: BTreeMap::new(),
        }
    }
}

#[derive(Debug)]
struct Registry {
    /// When the interval began that still grows, in seconds since 1970.
    began: i64,
    now: Figures,
    last: Option<(i64, Figures)>,
    /// Since the start of the process, for Prometheus.
    all: Figures,
}

impl Registry {
    const fn new() -> Self {
        Self {
            began: 0,
            now: Figures::new(),
            last: None,
            all: Figures::new(),
        }
    }

    fn gauge(&mut self, key: Key, value: f64) {
        for of in [&mut self.now, &mut self.all] {
            of.gauges.insert(key, value);
        }
    }

    fn count(&mut self, key: Key) {
        for of in [&mut self.now, &mut self.all] {
            of.counters.entry(key).or_insert(Seen::EMPTY).add(1.0);
        }
    }

    fn sample(&mut self, key: Key, value: f64) {
        for of in [&mut self.now, &mut self.all] {
            of.samples.entry(key).or_insert(Seen::EMPTY).add(value);
        }
    }

    /// Ends the interval if `at`, in seconds since 1970, is in a later one.
    fn turn(&mut self, at: i64) -> bool {
        let began = at - at.rem_euclid(INTERVAL);
        // The first: what came before it counts in it.
        if self.began == 0 {
            self.began = began;
            return false;
        }
        // A clock that was set back must not hold the figures for hours.
        if began == self.began {
            return false;
        }
        let done = std::mem::replace(&mut self.now, Figures::new());
        self.last = Some((self.began, done));
        self.began = began;
        true
    }

    /// The last interval that is over; in the first one that one.
    fn shown(&self, host: &str) -> Shown {
        let now = (self.began, &self.now);
        let (began, figures) = self.last.as_ref().map_or(now, |(at, f)| (*at, f));
        let gauges = figures.gauges.iter().map(|(key, value)| Gauge {
            name: name(host, key.0),
            value: *value,
            labels: ShownLabels(key.1),
        });
        let sums = |of: &BTreeMap<Key, Seen>| {
            let all = of.iter().map(|(key, sum)| Sampled::new(key, *sum));
            all.collect::<Vec<_>>()
        };
        // agent-operations.md §5
        let at = jiff::Timestamp::from_second(began).unwrap_or_default();
        Shown {
            timestamp: at.strftime("%Y-%m-%d %H:%M:%S +0000 UTC").to_string(),
            gauges: gauges.collect(),
            precision_gauges: [],
            points: [],
            counters: sums(&figures.counters),
            samples: sums(&figures.samples),
        }
    }

    /// All since the start in the text format 0.0.4 of Prometheus.
    fn exposition(&self, host: &str) -> String {
        let mut out = String::new();
        let mut last = "";
        let mut head = |out: &mut String, of: &'static str, name: &str, kind: &str| {
            if std::mem::replace(&mut last, of) != of {
                let _ = writeln!(out, "# HELP {name} {}\n# TYPE {name} {kind}", help(of));
            }
        };
        for ((of, labels), value) in &self.all.gauges {
            let name = plain(&name(host, of));
            head(&mut out, of, &name, "gauge");
            let _ = writeln!(out, "{name}{} {value}", braces(labels));
        }
        for ((of, labels), sum) in &self.all.counters {
            let name = plain(&name("", of));
            head(&mut out, of, &name, "counter");
            let _ = writeln!(out, "{name}{} {}", braces(labels), sum.sum);
        }
        for ((of, labels), sum) in &self.all.samples {
            let (name, labels) = (plain(&name("", of)), braces(labels));
            head(&mut out, of, &name, "summary");
            let _ = writeln!(
                out,
                "{name}_sum{labels} {}\n{name}_count{labels} {}",
                sum.sum, sum.count
            );
        }
        out
    }
}

/// The name of a figure; one of a gauge has the name of the host in it, if there is one.
fn name(host: &str, of: &str) -> String {
    if host.is_empty() {
        format!("{PREFIX}.{of}")
    } else {
        format!("{PREFIX}.{host}.{of}")
    }
}

/// `name` as Prometheus takes it.
fn plain(name: &str) -> String {
    let fits = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == ':';
    name.replace(|c| !fits(c), "_")
}

/// What `name` is. unsu texts
fn help(name: &str) -> &'static str {
    match name {
        "api.http" => "The milliseconds until the HTTP API had an answer, by method and path.",
        "client.rpc" => "The requests of this agent to a server.",
        "memberlist.node.instances" => {
            "The members of a gossip pool that this agent sees in each state."
        }
        "runtime.alloc_bytes" => "The resident memory of this process.",
        _ => "A figure of unsu.",
    }
}

/// `labels` as Prometheus writes them.
fn braces(labels: &Labels) -> String {
    let all = ShownLabels(*labels).pairs().map(|(name, value)| {
        let value = value.replace('\\', "\\\\").replace('"', "\\\"");
        format!("{name}=\"{}\"", value.replace('\n', "\\n"))
    });
    let all: Vec<_> = all.collect();
    if all.is_empty() {
        String::new()
    } else {
        format!("{{{}}}", all.join(","))
    }
}

/// The figures of an interval, for JSON.
#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct Shown {
    timestamp: String,
    gauges: Vec<Gauge>,
    precision_gauges: [(); 0],
    points: [(); 0],
    counters: Vec<Sampled>,
    samples: Vec<Sampled>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
struct Gauge {
    name: String,
    value: f64,
    labels: ShownLabels,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
struct Sampled {
    name: String,
    count: u64,
    rate: f64,
    sum: f64,
    min: f64,
    max: f64,
    mean: f64,
    stddev: f64,
    labels: ShownLabels,
}

impl Sampled {
    fn new(key: &Key, of: Seen) -> Self {
        Self {
            name: name("", key.0),
            count: of.count,
            rate: of.sum / 10.0,
            sum: of.sum,
            min: of.min,
            max: of.max,
            mean: of.sum / of.n(),
            stddev: of.stddev(),
            labels: ShownLabels(key.1),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct ShownLabels(Labels);

impl ShownLabels {
    fn pairs(self) -> impl Iterator<Item = (&'static str, String)> {
        let given = self.0.into_iter().filter(|(name, _)| !name.is_empty());
        given.map(|(name, value)| match value.strip_prefix('/') {
            Some(path) => (name, path.replace('/', "_")),
            None => (name, value.to_owned()),
        })
    }
}

impl Serialize for ShownLabels {
    fn serialize<S: Serializer>(&self, to: S) -> Result<S::Ok, S::Error> {
        to.collect_map(self.pairs())
    }
}

static ALL: Mutex<Registry> = Mutex::new(Registry::new());
static TURNS: LazyLock<watch::Sender<()>> = LazyLock::new(|| watch::Sender::new(()));

fn all() -> MutexGuard<'static, Registry> {
    ALL.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Sets the gauge `name`.
pub fn gauge(name: &'static str, labels: Labels, value: f64) {
    all().gauge((name, labels), value);
}

/// Adds 1 to the counter `name`.
pub fn count(name: &'static str) {
    all().count((name, NONE));
}

/// Adds `value` to the sample `name`.
pub fn sample(name: &'static str, labels: Labels, value: f64) {
    all().sample((name, labels), value);
}

/// Ends the interval if `at`, in seconds since 1970, is in a later one; the first call begins the first.
pub fn turn(at: i64) {
    if all().turn(at) {
        TURNS.send_replace(());
    }
}

/// Changes at the end of each interval.
#[must_use]
pub fn turns() -> watch::Receiver<()> {
    TURNS.subscribe()
}

/// The last interval that is over, and only in the first one that one. `host` stands in the names of gauges,
/// unless it is empty.
#[must_use]
pub fn shown(host: &str) -> Shown {
    all().shown(host)
}

/// All since the start of the process, as text for Prometheus; `host` as in [`shown`].
#[must_use]
pub fn exposition(host: &str) -> String {
    all().exposition(host)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const LAN: Labels = [("network", "lan"), ("node_state", "alive")];

    fn http(path: &'static str) -> Labels {
        [("method", "GET"), ("path", path)]
    }

    // req: API-009
    #[test]
    fn the_form_is_the_recorded_one() {
        // agent-operations.md §5, `fixtures/server/m13/logs/e2metrics-1.txt`
        let mut r = Registry::new();
        r.turn(1_798_712_027);
        r.gauge(("memberlist.node.instances", LAN), 4.0);
        r.gauge(("runtime.alloc_bytes", NONE), 17_753_200.0);
        for _ in 0..7 {
            r.count(("client.rpc", NONE));
        }
        for ms in [0.5, 1.5] {
            r.sample(("api.http", http("/v1/health/node/")), ms);
        }
        let want = json!({
            "Timestamp": "2026-12-31 10:13:40 +0000 UTC",
            "Gauges": [
                {"Name": "consul.c1.memberlist.node.instances", "Value": 4.0,
                 "Labels": {"network": "lan", "node_state": "alive"}},
                {"Name": "consul.c1.runtime.alloc_bytes", "Value": 17_753_200.0, "Labels": {}},
            ],
            "PrecisionGauges": [],
            "Points": [],
            "Counters": [{"Name": "consul.client.rpc", "Count": 7, "Rate": 0.7, "Sum": 7.0,
                "Min": 1.0, "Max": 1.0, "Mean": 1.0, "Stddev": 0.0, "Labels": {}}],
            "Samples": [{"Name": "consul.api.http", "Count": 2, "Rate": 0.2, "Sum": 2.0,
                "Min": 0.5, "Max": 1.5, "Mean": 1.0, "Stddev": 0.5_f64.sqrt(),
                "Labels": {"method": "GET", "path": "v1_health_node_"}}],
        });
        let got = serde_json::to_string(&r.shown("c1")).unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&got).unwrap(),
            want
        );
        // The keys in their order.
        let keys = [
            "Timestamp",
            "Gauges",
            "PrecisionGauges",
            "Points",
            "Counters",
            "Samples",
        ];
        let places = keys.map(|key| got.find(&format!("\"{key}\":")).unwrap());
        assert!(places.is_sorted(), "{got}");
        let keys = [
            "Name", "Count", "Rate", "Sum", "Min", "Max", "Mean", "Stddev", "Labels",
        ];
        let sample = got.split_once("\"Samples\"").unwrap().1;
        let places = keys.map(|key| sample.find(&format!("\"{key}\":")).unwrap());
        assert!(places.is_sorted(), "{got}");
    }

    // req: API-009
    #[test]
    fn the_host_name_is_in_gauges_only() {
        let mut r = Registry::new();
        r.gauge(("g", NONE), 1.0);
        r.count(("c", NONE));
        r.sample(("s", NONE), 1.0);
        for (host, gauge) in [("h.example", "consul.h.example.g"), ("", "consul.g")] {
            let shown = r.shown(host);
            let others = [&shown.counters[0].name, &shown.samples[0].name];
            assert_eq!(
                (&*shown.gauges[0].name, others),
                (gauge, [&"consul.c".to_owned(), &"consul.s".to_owned()])
            );
        }
    }

    // req: API-009 (agent-operations.md §5)
    #[test]
    fn the_last_interval_that_is_over_is_shown() {
        let mut r = Registry::new();
        r.count(("c", NONE));
        // The first one grows.
        assert!(!r.turn(1_003));
        r.count(("c", NONE));
        assert!(!r.turn(1_009));
        let of = |r: &Registry| {
            let shown = r.shown("");
            let counts = shown.counters.iter().map(|c| c.count);
            (
                shown.timestamp[14..19].to_owned(),
                counts.collect::<Vec<_>>(),
            )
        };
        assert_eq!(of(&r), ("16:40".to_owned(), vec![2]));
        assert!(r.turn(1_010));
        r.count(("c", NONE));
        assert_eq!(of(&r), ("16:40".to_owned(), vec![2]));
        assert!(r.turn(1_020));
        assert_eq!(of(&r), ("16:50".to_owned(), vec![1]));
        // Nothing in it, and the clock set back.
        assert!(r.turn(500));
        assert_eq!(of(&r), ("17:00".to_owned(), vec![]));
    }

    // req: API-009
    #[test]
    fn one_value_has_no_deviation() {
        let mut sum = Seen::EMPTY;
        for _ in 0..3 {
            // Without a guard the last digits can make a root of less than 0.
            sum.add(0.1);
            assert!(sum.stddev().abs() < 1e-6, "{}", sum.stddev());
        }
        // `e2metrics-1.txt`
        let mut sum = Seen::EMPTY;
        sum.add(0.367_283_999_919_891_36);
        sum.add(0.432_711_988_687_515_26);
        assert!((sum.stddev() - 0.046_264_574_536_984_13).abs() < 1e-9);
    }

    // req: API-009
    #[test]
    fn the_text_is_valid_exposition() {
        let mut r = Registry::new();
        r.gauge(("memberlist.node.instances", LAN), 4.0);
        r.gauge(
            ("memberlist.node.instances", [("network", "wan"), NONE[0]]),
            1.0,
        );
        r.count(("client.rpc", NONE));
        r.turn(1_000);
        r.turn(1_010);
        r.turn(1_020);
        r.count(("client.rpc", NONE));
        r.sample(("api.http", http("a\"b\\c\nd")), 1.5);
        r.sample(("odd", NONE), 2.0);
        // Counted since the start, not in an interval.
        let want = "\
# HELP consul_my_host_1_memberlist_node_instances The members of a gossip pool that this agent sees in each state.
# TYPE consul_my_host_1_memberlist_node_instances gauge
consul_my_host_1_memberlist_node_instances{network=\"lan\",node_state=\"alive\"} 4
consul_my_host_1_memberlist_node_instances{network=\"wan\"} 1
# HELP consul_client_rpc The requests of this agent to a server.
# TYPE consul_client_rpc counter
consul_client_rpc 2
# HELP consul_api_http The milliseconds until the HTTP API had an answer, by method and path.
# TYPE consul_api_http summary
consul_api_http_sum{method=\"GET\",path=\"a\\\"b\\\\c\\nd\"} 1.5
consul_api_http_count{method=\"GET\",path=\"a\\\"b\\\\c\\nd\"} 1
# HELP consul_odd A figure of unsu.
# TYPE consul_odd summary
consul_odd_sum 2
consul_odd_count 1
";
        assert_eq!(r.exposition("my-host.1"), want);
    }
}
