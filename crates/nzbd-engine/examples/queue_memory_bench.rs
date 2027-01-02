//! Process memory of a real engine holding a very large queue, through startup,
//! repeated saves, bursts of requests and NZB additions.
//!
//! `queue_memory_bench DIR [JOBS FILES SEGMENTS CYCLES BURST]` writes a synthetic
//! paused queue into DIR (which must not exist) and runs the engine on it. The
//! defaults are the shape of the queue that was OOM-killed on 2027-01-01:
//! 216 jobs, 7,992 files, 4.46 million segments. `live` and `peak` count
//! requested bytes; `rss` also shows what the allocator keeps.
use nzbd_engine::{AddOpts, Engine, EngineConfig, EngineHandle, Tuning};
use nzbd_types::*;
use std::alloc::{GlobalAlloc, Layout, System};
use std::fmt::Write;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};

struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
fn grew(bytes: usize) {
    PEAK.fetch_max(LIVE.fetch_add(bytes, Relaxed) + bytes, Relaxed);
}
// SAFETY: every call is forwarded unchanged to the system allocator.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        grew(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        LIVE.fetch_sub(layout.size(), Relaxed);
        grew(size);
        unsafe { System.realloc(ptr, layout, size) }
    }
}
#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn rss_mb() -> u64 {
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        return status
            .lines()
            .find_map(|line| line.strip_prefix("VmRSS:"))
            .and_then(|value| value.split_whitespace().next()?.parse::<u64>().ok())
            .unwrap_or(0)
            / 1024;
    }
    std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .ok()
        .and_then(|out| {
            String::from_utf8(out.stdout)
                .ok()?
                .trim()
                .parse::<u64>()
                .ok()
        })
        .unwrap_or(0)
        / 1024
}
fn report(phase: &str, started: Instant) {
    println!(
        "{phase:<28} {:>7} ms  live {:>6} MB  peak {:>6} MB  rss {:>6} MB",
        started.elapsed().as_millis(),
        LIVE.load(Relaxed) / 1_000_000,
        PEAK.load(Relaxed) / 1_000_000,
        rss_mb()
    );
    PEAK.store(LIVE.load(Relaxed), Relaxed);
}

/// Poster-style random message ids: incompressible, like the real ones.
struct Ids(u64);
impl Ids {
    fn next(&mut self) -> String {
        const SET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789$_";
        let mut id = String::with_capacity(48);
        for _ in 0..32 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            id.push(char::from(SET[(self.0 >> 40) as usize % 64]));
        }
        id.push_str("@news.poster.pl");
        id
    }
}

fn queue(jobs: u32, files: u32, segments: u32) -> nzbd_state::QueueSnapshotDoc {
    let mut ids = Ids(0x9E37_79B9_7F4A_7C15);
    let size = 739_000;
    let rows = (1..=jobs).map(|id| Job {
        id: JobId(id),
        kind: JobKind::Nzb,
        name: format!("Synthetic.Release.{id}.2160p"),
        dir_name: format!("Synthetic.Release.{id}.2160p"),
        name_provisional: false,
        delivery_lifecycle: false,
        queued_at_unix: 1_798_790_000,
        original_name: format!("Synthetic.Release.{id}.2160p.nzb"),
        category: Some("tv".into()),
        priority: 0,
        dupe: DupeInfo::default(),
        params: Vec::new(),
        files: (0..files)
            .map(|n| FileEntry {
                id: FileId((id - 1) * files + n + 1),
                subject: format!(
                    "[{n}/{files}] \"release.{id}.part{n:03}.rar\" yEnc (1/{segments})"
                ),
                filename: format!("release.{id}.part{n:03}.rar"),
                filename_confirmed: true,
                is_par2: false,
                paused: false,
                groups: vec!["alt.binaries.synthetic".into()],
                date: Some(1_798_790_000),
                segments: (1..=segments)
                    .map(|number| Segment {
                        message_id: ids.next().into(),
                        number,
                        size,
                        state: SegmentState::Pending,
                    })
                    .collect(),
                crc32: None,
                finalized: false,
            })
            .collect(),
        totals: JobTotals {
            size: u64::from(files * segments) * u64::from(size),
            total_articles: files * segments,
            ..JobTotals::default()
        },
        status: JobStatus::Paused,
        torrent: None,
        stages: Vec::new(),
    });
    nzbd_state::QueueSnapshotDoc {
        jobs: rows.collect(),
        next_job_id: jobs + 1,
        next_file_id: jobs * files + 1,
        download_paused: true,
        ..Default::default()
    }
}

fn nzb(ids: &mut Ids, files: u32, segments: u32) -> Vec<u8> {
    let mut xml =
        String::from(r#"<?xml version="1.0"?><nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">"#);
    for file in 0..files {
        write!(xml, r#"<file poster="p" date="1798790000" subject="&quot;added.{file}.rar&quot; yEnc (1/{segments})"><groups><group>alt.binaries.synthetic</group></groups><segments>"#).unwrap();
        for number in 1..=segments {
            write!(
                xml,
                r#"<segment bytes="739000" number="{number}">{}</segment>"#,
                ids.next()
            )
            .unwrap();
        }
        xml.push_str("</segments></file>");
    }
    xml.push_str("</nzb>");
    xml.into_bytes()
}

/// Many clients adding a small release at once, as an indexer sweep does.
/// Every accepted add needs its own durable save.
async fn burst(engine: &EngineHandle, count: u32, round: u32) {
    let mut calls = tokio::task::JoinSet::new();
    for n in 0..count {
        let engine = engine.clone();
        calls.spawn(async move {
            let data = nzb(&mut Ids(u64::from(round * 10_000 + n) + 1), 1, 1);
            let options = AddOpts {
                paused: true,
                ..Default::default()
            };
            // Timeouts are the overload itself, not a benchmark failure.
            let _ = engine
                .add_nzb_opts(&format!("burst-{round}-{n}"), &data, options)
                .await;
        });
    }
    while calls.join_next().await.is_some() {}
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let dir = std::path::PathBuf::from(
        args.next()
            .ok_or("usage: queue_memory_bench DIR [JOBS FILES SEGMENTS CYCLES BURST]")?,
    );
    let mut number = |default: u32| args.next().map_or(Ok(default), |value| value.parse());
    let (jobs, files, segments) = (number(216)?, number(37)?, number(558)?);
    let (cycles, size) = (number(12)?, number(64)?);
    std::fs::create_dir(&dir)?;
    let started = Instant::now();
    {
        let doc = queue(jobs, files, segments);
        report("one queue in memory", started);
        let bytes = nzbd_state::SnapshotStore::open(&dir.join("state"))?.save(&doc)?;
        println!(
            "{} segments; queue.json {} MB",
            jobs * files * segments,
            bytes / 1_000_000
        );
    }
    report("queue dropped", started);

    let config = EngineConfig::single_node(
        Vec::new(),
        dir.join("state"),
        dir.join("dest"),
        Tuning::default(),
        None,
    );
    let engine = Engine::spawn(config).await?;
    report("engine spawned", started);
    tokio::time::sleep(Duration::from_secs(8)).await;
    report("settled", started);
    for cycle in 1..=cycles {
        engine
            .set_priority(JobId(cycle % jobs + 1), cycle as i32)
            .await?;
        report(&format!("save {cycle}"), started);
    }
    for round in 1..=3 {
        burst(&engine, size, round).await;
        report(&format!("{size} adds at once, {round}"), started);
    }
    let mut ids = Ids(0xD1B5_4A32_D192_ED03);
    for cycle in 1..=cycles {
        let data = nzb(&mut ids, files, segments);
        let options = AddOpts {
            paused: true,
            ..Default::default()
        };
        engine
            .add_nzb_opts(&format!("added-{cycle}"), &data, options)
            .await?;
        drop(data);
        report(&format!("NZB added {cycle}"), started);
    }
    tokio::time::sleep(Duration::from_secs(8)).await;
    report("idle", started);
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        // SAFETY: malloc_trim has no preconditions.
        unsafe { libc::malloc_trim(0) };
        report("after malloc_trim", started);
    }
    engine.shutdown().await;
    report("shut down", started);
    Ok(())
}
