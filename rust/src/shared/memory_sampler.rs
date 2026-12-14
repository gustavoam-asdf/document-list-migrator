use std::time::Duration;

use serde_json::{Map, Value};

use crate::shared::log_event::log_event;

const MB: u64 = 1024 * 1024;

struct CgroupFiles {
	stat: &'static str,
	current: &'static str,
	max: &'static str,
}

// cgroup v2 (/sys/fs/cgroup/memory.stat) o v1 (/sys/fs/cgroup/memory/memory.stat).
const CGROUP_FILES: [CgroupFiles; 2] = [
	CgroupFiles { stat: "/sys/fs/cgroup/memory.stat", current: "/sys/fs/cgroup/memory.current", max: "/sys/fs/cgroup/memory.max" },
	CgroupFiles {
		stat: "/sys/fs/cgroup/memory/memory.stat",
		current: "/sys/fs/cgroup/memory/memory.usage_in_bytes",
		max: "/sys/fs/cgroup/memory/memory.limit_in_bytes",
	},
];

// v2: anon/file/file_dirty/file_writeback/shmem. v1: rss/cache/dirty/writeback/shmem.
fn stat_field(key: &str) -> Option<&'static str> {
	match key {
		"anon" | "rss" => Some("anonMB"),
		"file" | "cache" => Some("fileMB"),
		"file_dirty" | "dirty" => Some("dirtyMB"),
		"file_writeback" | "writeback" => Some("writebackMB"),
		"shmem" => Some("shmemMB"),
		_ => None,
	}
}

fn read_mb(path: &str) -> Option<u64> {
	std::fs::read_to_string(path).ok()?.trim().parse::<u64>().ok().map(|bytes| bytes / MB)
}

fn sample_cgroup(sample: &mut Map<String, Value>) {
	for files in &CGROUP_FILES {
		let Ok(stat) = std::fs::read_to_string(files.stat) else {
			continue;
		};
		for line in stat.lines() {
			let mut parts = line.split(' ');
			let (Some(key), Some(value)) = (parts.next(), parts.next()) else {
				continue;
			};
			if let (Some(field), Ok(bytes)) = (stat_field(key), value.parse::<u64>()) {
				sample.entry(field).or_insert(Value::from(bytes / MB));
			}
		}
		if let Some(current) = read_mb(files.current) {
			sample.insert("currentMB".into(), current.into());
		}
		if let Some(max) = read_mb(files.max) {
			sample.insert("maxMB".into(), max.into());
		}
		return;
	}
}

// VmRSS / VmHWM de /proc/self/status, en MB.
fn sample_process(sample: &mut Map<String, Value>) {
	let Ok(status) = std::fs::read_to_string("/proc/self/status") else {
		return;
	};
	for (prefix, field) in [("VmRSS:", "rssMB"), ("VmHWM:", "peakRssMB")] {
		let kb = status
			.lines()
			.find_map(|line| line.strip_prefix(prefix))
			.and_then(|rest| rest.trim().trim_end_matches("kB").trim().parse::<u64>().ok());
		if let Some(kb) = kb {
			sample.insert(field.into(), (kb / 1024).into());
		}
	}
}

// Una línea JSON {"event":"mem",...} cada `interval`: memoria del cgroup (anon vs. caché
// de archivos) y del proceso, para diagnosticar OOM que las métricas de ECS (cada 60 s)
// no alcanzan a ver.
pub fn start_memory_sampler(interval: Duration) {
	tokio::spawn(async move {
		let mut ticker = tokio::time::interval(interval);
		loop {
			ticker.tick().await;
			let mut sample = Map::new();
			sample.insert("event".into(), "mem".into());
			sample_cgroup(&mut sample);
			sample_process(&mut sample);
			log_event(&Value::Object(sample));
		}
	});
}
