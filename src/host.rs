//! The machine a run used, recorded with its results. Hardware and OS only: no host
//! name, user name, IP address or path, because results are published.
//!
//! `BENCH_HOST_KIND` overrides the detected kind (for example "laptop, M3 Pro").

use std::process::Command;

use serde::Serialize;

use crate::s3::S3Config;

#[derive(Serialize, Debug, Clone)]
pub struct Host {
    pub kind: String,
    pub os: String,
    pub kernel: String,
    pub arch: String,
    pub cpu: String,
    pub cpus: usize,
    pub memory_gb: f64,
    pub disk: String,
    pub storage: String,
}

fn run(cmd: &str, args: &[&str]) -> Option<String> {
    let o = Command::new(cmd).args(args).output().ok()?;
    o.status.success().then(|| String::from_utf8_lossy(&o.stdout).trim().to_string())
}

fn read(path: &str) -> String {
    std::fs::read_to_string(path).unwrap_or_default()
}

fn field<'a>(text: &'a str, key: &str) -> Option<&'a str> {
    text.lines().find(|l| l.starts_with(key)).and_then(|l| l.split_once([':', '='])).map(|(_, v)| v.trim().trim_matches('"'))
}

fn kind() -> String {
    if let Ok(k) = std::env::var("BENCH_HOST_KIND") {
        return k;
    }
    let container = std::path::Path::new("/.dockerenv").exists()
        || std::path::Path::new("/run/.containerenv").exists()
        || run("systemd-detect-virt", &["--container"]).is_some_and(|v| v != "none")
        || ["docker", "kubepods", "containerd", "lxc"].iter().any(|c| read("/proc/1/cgroup").contains(c));
    let vm = run("systemd-detect-virt", &["--vm"]).filter(|v| v != "none");
    match (container, vm) {
        (true, _) => "container (shared host; other tenants may add noise)".into(),
        (false, Some(v)) => format!("virtual machine ({v})"),
        (false, None) => "local machine".into(),
    }
}

pub async fn describe(s3: &S3Config) -> Host {
    let arch = std::env::consts::ARCH.to_string();
    let cpus = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(0);
    let (os, kernel, cpu, memory_gb) = if cfg!(target_os = "macos") {
        let os = format!(
            "macOS {}",
            run("sw_vers", &["-productVersion"]).unwrap_or_default()
        );
        let mem = run("sysctl", &["-n", "hw.memsize"]).and_then(|m| m.parse::<f64>().ok()).unwrap_or(0.0);
        (
            os,
            run("uname", &["-r"]).unwrap_or_default(),
            run("sysctl", &["-n", "machdep.cpu.brand_string"]).unwrap_or_default(),
            mem / 1e9,
        )
    } else {
        let release = read("/etc/os-release");
        let cpuinfo = read("/proc/cpuinfo");
        let mem_kb = field(&read("/proc/meminfo"), "MemTotal")
            .and_then(|v| v.split_whitespace().next()?.parse::<f64>().ok())
            .unwrap_or(0.0);
        (
            field(&release, "PRETTY_NAME").unwrap_or("unknown").to_string(),
            run("uname", &["-r"]).unwrap_or_default(),
            field(&cpuinfo, "model name").unwrap_or("unknown").to_string(),
            mem_kb * 1024.0 / 1e9,
        )
    };
    // Size and type of the filesystem the run writes to; no device or mount path.
    let disk = run("df", &["-kP", "."])
        .and_then(|d| {
            let kb: f64 = d.lines().nth(1)?.split_whitespace().nth(1)?.parse().ok()?;
            Some(format!("{:.0} GB", kb * 1024.0 / 1e9))
        })
        .unwrap_or_else(|| "unknown".into());
    Host { kind: kind(), os, kernel, arch, cpu, cpus, memory_gb, disk, storage: s3.describe().await }
}

impl Host {
    pub fn markdown(&self) -> String {
        format!(
            "Machine: {} · {} · kernel {} · {} · {} ({} CPUs) · {:.1} GB RAM · disk {}\n\nStorage: {}\n",
            self.kind, self.os, self.kernel, self.arch, self.cpu, self.cpus, self.memory_gb, self.disk, self.storage
        )
    }
}
