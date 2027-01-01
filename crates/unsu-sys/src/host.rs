//! Facts of this machine for `/v1/agent/host` (http-api.md §7.6, §9.26), as far as Linux tells them
//! without root (ruling M5-Q84).

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::{SystemTime, UNIX_EPOCH};

use nix::sys::statvfs::statvfs;
use nix::sys::utsname::uname;
use serde::Serialize;

/// This machine. What it does not tell is 0 or empty.
#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct HostInfo {
    /// Its memory.
    pub memory: Memory,
    /// Its logical CPUs.
    #[serde(rename = "CPU")]
    pub cpu: Vec<Cpu>,
    /// Its name and system.
    pub host: Host,
    /// The file system asked for.
    pub disk: Disk,
    /// Now, in nanoseconds since 1970.
    pub collection_time: u64,
    /// Always none.
    pub errors: Option<()>,
}

/// `/proc/meminfo`.
#[derive(Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Memory {
    /// Of `total`, what is not `available`.
    pub used_percent: f64,
    /// Bytes, and numbers of huge pages.
    #[serde(flatten)]
    pub sizes: BTreeMap<&'static str, u64>,
}

/// A logical CPU, of `/proc/cpuinfo`.
#[derive(Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
#[expect(missing_docs, reason = "the names of http-api.md §7.6")]
pub struct Cpu {
    pub cpu: u64,
    pub vendor_id: String,
    pub family: String,
    pub model: String,
    pub stepping: u64,
    pub physical_id: String,
    pub core_id: String,
    pub cores: u64,
    pub model_name: String,
    pub mhz: f64,
    /// In KiB.
    pub cache_size: u64,
    pub flags: Vec<String>,
    pub microcode: String,
}

/// The name and the system.
#[derive(Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
#[expect(missing_docs, reason = "the names of http-api.md §7.6")]
pub struct Host {
    pub hostname: String,
    /// In seconds.
    pub uptime: u64,
    /// In seconds since 1970.
    pub boot_time: u64,
    /// The number of processes that this one can see.
    pub procs: u64,
    pub os: String,
    pub platform: String,
    pub platform_family: String,
    pub platform_version: String,
    pub kernel_version: String,
    pub kernel_arch: String,
    pub virtualization_system: String,
    pub virtualization_role: String,
    /// Always empty: `machine-id` is confidential.
    // ruling: M5-Q84
    pub host_id: String,
}

/// A file system.
#[derive(Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
#[expect(missing_docs, reason = "the names of http-api.md §7.6")]
pub struct Disk {
    pub path: String,
    pub fstype: String,
    pub total: u64,
    /// What a user without rights can still write.
    pub free: u64,
    pub used: u64,
    pub used_percent: f64,
    pub inodes_total: u64,
    pub inodes_used: u64,
    pub inodes_free: u64,
    pub inodes_used_percent: f64,
}

/// The facts of this machine, with the file system that holds `disk`. Reads files.
#[must_use]
pub fn host(disk: &Path) -> HostInfo {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    HostInfo {
        memory: memory(&read("/proc/meminfo")),
        cpu: cpus(&read("/proc/cpuinfo")),
        host: system(),
        disk: usage(disk),
        collection_time: now
            .ok()
            .and_then(|now| now.as_nanos().try_into().ok())
            .unwrap_or_default(),
        errors: None,
    }
}

fn read(path: &str) -> String {
    let bytes = fs::read(path).unwrap_or_default();
    String::from_utf8_lossy(&bytes).into_owned()
}

/// The lines `name<separator>value` of `text`.
fn fields(text: &str, separator: char) -> BTreeMap<&str, &str> {
    let lines = text.lines().filter_map(|line| line.split_once(separator));
    lines.map(|(k, v)| (k.trim(), v.trim())).collect()
}

/// The first word of `value` as a number.
fn number<T: FromStr + Default>(value: &str) -> T {
    let word = value.split_whitespace().next();
    word.and_then(|w| w.parse().ok()).unwrap_or_default()
}

#[expect(clippy::cast_precision_loss, reason = "a percentage")]
fn percent(part: u64, whole: u64) -> f64 {
    if whole == 0 {
        return 0.0;
    }
    part as f64 / whole as f64 * 100.0
}

fn memory(meminfo: &str) -> Memory {
    // The names of http-api.md §9.26, and the kernel's.
    const SIZES: [(&str, &str); 34] = [
        ("total", "MemTotal"),
        ("available", "MemAvailable"),
        ("free", "MemFree"),
        ("active", "Active"),
        ("inactive", "Inactive"),
        ("buffers", "Buffers"),
        ("cached", "Cached"),
        ("writeBack", "Writeback"),
        ("dirty", "Dirty"),
        ("writeBackTmp", "WritebackTmp"),
        ("shared", "Shmem"),
        ("slab", "Slab"),
        ("sreclaimable", "SReclaimable"),
        ("sunreclaim", "SUnreclaim"),
        ("pageTables", "PageTables"),
        ("swapCached", "SwapCached"),
        ("commitLimit", "CommitLimit"),
        ("committedAS", "Committed_AS"),
        ("highTotal", "HighTotal"),
        ("highFree", "HighFree"),
        ("lowTotal", "LowTotal"),
        ("lowFree", "LowFree"),
        ("swapTotal", "SwapTotal"),
        ("swapFree", "SwapFree"),
        ("mapped", "Mapped"),
        ("vmallocTotal", "VmallocTotal"),
        ("vmallocUsed", "VmallocUsed"),
        ("vmallocChunk", "VmallocChunk"),
        ("hugePagesTotal", "HugePages_Total"),
        ("hugePagesFree", "HugePages_Free"),
        ("hugePagesRsvd", "HugePages_Rsvd"),
        ("hugePagesSurp", "HugePages_Surp"),
        ("hugePageSize", "Hugepagesize"),
        ("anonHugePages", "AnonHugePages"),
    ];
    let fields = fields(meminfo, ':');
    let size = |name| {
        let value = fields.get(name).copied().unwrap_or_default();
        let unit = if value.ends_with("kB") { 1_024 } else { 1 };
        number::<u64>(value).saturating_mul(unit)
    };
    let total = size("MemTotal");
    let used = total.saturating_sub(size("MemAvailable"));
    let mut sizes = BTreeMap::from(SIZES.map(|(name, own)| (name, size(own))));
    // Linux has no such memory.
    sizes.extend([("used", used), ("wired", 0), ("laundry", 0)]);
    Memory {
        used_percent: percent(used, total),
        sizes,
    }
}

fn cpus(cpuinfo: &str) -> Vec<Cpu> {
    let blocks = cpuinfo.split("\n\n").map(|block| fields(block, ':'));
    let cpus = blocks.filter(|block| block.contains_key("processor"));
    cpus.map(|cpu| {
        let field = |name| cpu.get(name).copied().unwrap_or_default();
        let text = |name| field(name).to_owned();
        // ARM's name for them is the second.
        let flags = cpu.get("flags").or_else(|| cpu.get("Features"));
        let flags = flags.copied().unwrap_or_default().split_whitespace();
        Cpu {
            cpu: number(field("processor")),
            vendor_id: text("vendor_id"),
            family: text("cpu family"),
            model: text("model"),
            stepping: number(field("stepping")),
            physical_id: text("physical id"),
            core_id: text("core id"),
            cores: number(field("cpu cores")),
            model_name: text("model name"),
            // `NaN` is a number to Rust, but none in JSON.
            mhz: Some(number(field("cpu MHz")))
                .filter(|mhz: &f64| mhz.is_finite())
                .unwrap_or_default(),
            cache_size: number(field("cache size")),
            flags: flags.map(str::to_owned).collect(),
            microcode: text("microcode"),
        }
    })
    .collect()
}

fn system() -> Host {
    let processes = fs::read_dir("/proc").into_iter().flatten().flatten();
    let processes = processes.filter(|entry| {
        let name = entry.file_name();
        name.as_encoded_bytes().iter().all(u8::is_ascii_digit)
    });
    let release = read("/etc/os-release");
    let (platform, platform_family, platform_version) = platform(&release);
    let mut host = Host {
        // Without its fraction.
        uptime: number(read("/proc/uptime").split('.').next().unwrap_or_default()),
        boot_time: boot_time(&read("/proc/stat")),
        procs: processes.count().try_into().unwrap_or_default(),
        os: "linux".to_owned(),
        platform,
        platform_family,
        platform_version,
        ..Host::default()
    };
    if let Ok(name) = uname() {
        let text = |s: &OsStr| s.to_string_lossy().into_owned();
        host.hostname = text(name.nodename());
        host.kernel_version = text(name.release());
        host.kernel_arch = text(name.machine());
    }
    host
}

/// The name of this host; empty if the system gives none.
#[must_use]
pub fn host_name() -> String {
    uname().map_or_else(
        |_| String::new(),
        |name| name.nodename().to_string_lossy().into_owned(),
    )
}

/// The resident memory of this process in bytes; 0 if the system does not say it.
#[must_use]
pub fn resident_memory() -> u64 {
    let status = read("/proc/self/status");
    // In KiB (proc_pid_status(5)).
    let kib: u64 = number(
        fields(&status, ':')
            .get("VmRSS")
            .copied()
            .unwrap_or_default(),
    );
    kib.saturating_mul(1024)
}

fn boot_time(stat: &str) -> u64 {
    number(fields(stat, ' ').get("btime").copied().unwrap_or_default())
}

/// The ID, the family and the version of the system: the family is what the ID is most like, or the
/// ID itself.
fn platform(os_release: &str) -> (String, String, String) {
    let fields = fields(os_release, '=');
    let field = |name| {
        let value = fields.get(name).copied().unwrap_or_default();
        value.trim_matches(['"', '\''])
    };
    let id = field("ID");
    let family = field("ID_LIKE").split_whitespace().next().unwrap_or(id);
    (id.into(), family.into(), field("VERSION_ID").into())
}

fn usage(path: &Path) -> Disk {
    let mut disk = Disk {
        path: path.display().to_string(),
        ..Disk::default()
    };
    // Mount points have no links in them.
    let found = fs::canonicalize(path).and_then(|real| Ok((statvfs(&real)?, real)));
    let Ok((fs, real)) = found else {
        return disk;
    };
    disk.fstype = fstype(&read("/proc/self/mountinfo"), &real);
    let bytes = |blocks: u64| blocks.saturating_mul(fs.fragment_size());
    disk.total = bytes(fs.blocks());
    disk.free = bytes(fs.blocks_available());
    disk.used = bytes(fs.blocks().saturating_sub(fs.blocks_free()));
    // Without the blocks kept for root, as `df` counts.
    disk.used_percent = percent(disk.used, disk.used.saturating_add(disk.free));
    disk.inodes_total = fs.files();
    disk.inodes_free = fs.files_free();
    disk.inodes_used = disk.inodes_total.saturating_sub(disk.inodes_free);
    disk.inodes_used_percent = percent(disk.inodes_used, disk.inodes_total);
    disk
}

/// The type of the file system that holds `path`: of the mounts above it the nearest, and of those
/// at one place the last.
fn fstype(mountinfo: &str, path: &Path) -> String {
    let mounts = mountinfo.lines().filter_map(|line| {
        let (mount, fs) = line.split_once(" - ")?;
        let at = mount.split(' ').nth(4)?;
        // The kernel writes these four so.
        let at = at.replace("\\040", " ").replace("\\011", "\t");
        let at = PathBuf::from(at.replace("\\012", "\n").replace("\\134", "\\"));
        path.starts_with(&at).then_some((at, fs))
    });
    let nearest = mounts.max_by_key(|(at, _)| at.components().count());
    let fstype = nearest.and_then(|(_, fs)| fs.split(' ').next().map(str::to_owned));
    fstype.unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: API-009
    #[test]
    fn cpus_of_x86() {
        let text = "processor\t: 0\nvendor_id\t: MadeUp\ncpu family\t: 6\nmodel\t\t: 85\n\
                    model name\t: Made Up CPU: 1\nstepping\t: 7\nmicrocode\t: 0x1\n\
                    cpu MHz\t\t: 2400.5\ncache size\t: 1024 KB\nphysical id\t: 1\n\
                    core id\t\t: 3\ncpu cores\t: 4\nflags\t\t: fpu vme\npower management:\n\n\
                    processor\t: 1\ncpu MHz\t\t: NaN\nstepping\t: unknown\ncache size\t: -5 KB\n\n";
        let first = Cpu {
            cpu: 0,
            vendor_id: "MadeUp".into(),
            family: "6".into(),
            model: "85".into(),
            stepping: 7,
            physical_id: "1".into(),
            core_id: "3".into(),
            cores: 4,
            model_name: "Made Up CPU: 1".into(),
            mhz: 2400.5,
            cache_size: 1024,
            flags: vec!["fpu".into(), "vme".into()],
            microcode: "0x1".into(),
        };
        let second = Cpu {
            cpu: 1,
            ..Cpu::default()
        };
        assert_eq!(cpus(text), [first, second]);
    }

    // req: API-009
    #[test]
    fn cpus_of_arm() {
        let text = "processor\t: 0\nBogoMIPS\t: 50.00\nFeatures\t: fp asimd\n\
                    CPU implementer\t: 0x41\n\nprocessor\t: x1\n\nHardware\t: Made Up\n";
        let first = Cpu {
            flags: vec!["fp".into(), "asimd".into()],
            ..Cpu::default()
        };
        assert_eq!(cpus(text), [first, Cpu::default()]);
        assert_eq!(cpus(""), []);
    }

    // req: API-009
    #[test]
    fn memory_in_bytes() {
        let text = "MemTotal:        1000 kB\nMemFree:          100 kB\nMemAvailable:     250 kB\n\
                    Cached:          many kB\nSlab:            99999999999999999999 kB\n\
                    SwapTotal:       18446744073709551615 kB\nHugePages_Total:       3\n\
                    Hugepagesize:       2048 kB\nno colon\n";
        let got = memory(text);
        for (name, want) in [
            ("total", 1_024_000),
            ("free", 102_400),
            ("available", 256_000),
            ("used", 768_000),
            ("cached", 0),
            ("slab", 0),
            ("swapTotal", u64::MAX),
            ("hugePagesTotal", 3),
            ("hugePageSize", 2 << 20),
            ("wired", 0),
        ] {
            assert_eq!(got.sizes[name], want, "{name}");
        }
        assert!((got.used_percent - 75.0).abs() < 1e-9);
        let none = memory("");
        assert!(none.sizes.values().all(|size| *size == 0));
        assert!(none.used_percent.abs() < 1e-9);
    }

    // req: API-009
    #[test]
    fn this_process_and_its_host() {
        assert!(resident_memory() > 100 << 10);
        let name = read("/proc/sys/kernel/hostname");
        assert_eq!(host_name(), name.trim_end());
    }

    #[test]
    fn the_time_of_the_boot() {
        assert_eq!(
            boot_time("cpu  1 2 3\nbtime 1700000000\nprocesses 5"),
            1_700_000_000
        );
        for none in ["", "btime", "btime x", "btime -1", "cpu 1"] {
            assert_eq!(boot_time(none), 0, "{none}");
        }
    }

    // req: API-009
    #[test]
    fn the_platform() {
        for (text, want) in [
            (
                "NAME=\"Made Up\"\nID=madeup\nID_LIKE=\"rhel fedora\"\nVERSION_ID=\"9.1\"\n",
                ("madeup", "rhel", "9.1"),
            ),
            ("# text\nID='debian'\n", ("debian", "debian", "")),
            ("", ("", "", "")),
        ] {
            let (id, family, version) = platform(text);
            assert_eq!((&*id, &*family, &*version), want);
        }
    }

    // req: API-009
    #[test]
    fn the_nearest_mount_counts() {
        let text = "1 0 0:1 / / rw - overlay overlay rw\n\
                    2 1 0:2 / /data rw shared:1 master:2 - ext4 /dev/a rw\n\
                    3 1 0:3 / /data rw - xfs /dev/b rw\n\
                    4 1 0:4 / /data/a\\040b rw - tmpfs tmpfs rw\n\
                    5 1 0:5 / /data/x\n\nbroken - nothing\n";
        for (path, want) in [
            ("/", "overlay"),
            ("/database", "overlay"),
            ("/data", "xfs"),
            ("/data/x/y", "xfs"),
            ("/data/a b/c", "tmpfs"),
        ] {
            assert_eq!(fstype(text, Path::new(path)), want, "{path}");
        }
        assert_eq!(fstype("", Path::new("/")), "");
    }

    // req: API-009
    #[test]
    fn a_path_that_is_not_there() {
        let disk = usage(Path::new("/nonexistent/unsu"));
        assert_eq!((&*disk.path, &*disk.fstype), ("/nonexistent/unsu", ""));
        assert_eq!((disk.total, disk.inodes_total), (0, 0));
    }
}
