//! Optional self-observation of the loopback benchmark. No thread enumeration.
//! Neither wakeup timestamps nor writer samples participate in admission.
use serde::Serialize;
use std::{
    io::{self, Write},
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const PERIOD: Duration = Duration::from_millis(5);
const LIMIT: u64 = 8192;
static WRITER: OnceLock<Mutex<Option<Active>>> = OnceLock::new();

struct Active {
    token: u64,
    since: Instant,
    #[cfg(target_os = "macos")]
    port: libc::mach_port_t,
}

pub(super) struct Registration;

impl Drop for Registration {
    fn drop(&mut self) {
        if let Some(slot) = WRITER.get() {
            *slot.lock().unwrap() = None;
        }
    }
}

// One serial writer in the benchmark. Skip overlapping registrations in
// other workloads rather than attaching a sample to the wrong request.
pub(super) fn enter(token: u64) -> Option<Registration> {
    if token == 0 {
        return None;
    }
    let mut slot = WRITER.get()?.lock().unwrap();
    if slot.is_some() {
        return None;
    }
    *slot = Some(Active {
        token,
        since: Instant::now(),
        #[cfg(target_os = "macos")]
        // SAFETY: borrow this live thread's own port, never another process's.
        port: unsafe { libc::pthread_mach_thread_np(libc::pthread_self()) },
    });
    Some(Registration)
}

impl Active {
    #[cfg(target_os = "macos")]
    fn state(&self) -> &'static str {
        let mut info = std::mem::MaybeUninit::<libc::thread_basic_info>::uninit();
        let mut count = libc::THREAD_BASIC_INFO_COUNT;
        // SAFETY: the guard holds the synchronous writer registered until
        // this call finishes. The flavor and word count match the output.
        let rc = unsafe {
            libc::thread_info(
                self.port,
                libc::THREAD_BASIC_INFO as u32,
                info.as_mut_ptr().cast(),
                &mut count,
            )
        };
        if rc != 0 || count != libc::THREAD_BASIC_INFO_COUNT {
            return "unknown";
        }
        // SAFETY: successful call filled the entire basic-info struct.
        match unsafe { info.assume_init() }.run_state {
            libc::TH_STATE_RUNNING => "running_or_runnable",
            libc::TH_STATE_WAITING => "waiting",
            libc::TH_STATE_UNINTERRUPTIBLE => "uninterruptible",
            _ => "other",
        }
    }

    #[cfg(not(target_os = "macos"))]
    fn state(&self) -> &'static str {
        "unknown"
    }
}

fn unix_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

#[derive(Default, Serialize, Clone, Copy)]
struct Gap {
    gap_ns: u64,
    end_unix_ns: u64,
}
impl Gap {
    fn record(&mut self, gap: Duration) {
        let ns = gap.as_nanos() as u64;
        if ns > self.gap_ns {
            *self = Self {
                gap_ns: ns,
                end_unix_ns: unix_ns(),
            };
        }
    }
}

#[derive(Serialize)]
struct Sample {
    token: u64,
    unix_ns: u64,
    age_ns: u64,
    state: &'static str,
}

#[derive(Serialize, Default)]
struct Window {
    second: u64,
    dedicated: Gap,
    runtime: Gap,
    samples: Vec<Sample>,
}

impl Window {
    fn sample(&mut self) {
        let Some(slot) = WRITER.get() else { return };
        let Ok(guard) = slot.try_lock() else { return };
        let Some(active) = guard.as_ref() else { return };
        let age = active.since.elapsed();
        if age >= PERIOD && self.samples.len() < 201 {
            self.samples.push(Sample {
                token: active.token,
                unix_ns: unix_ns(),
                age_ns: age.as_nanos() as u64,
                state: active.state(),
            });
        }
    }
}

pub(super) fn start() -> io::Result<()> {
    let _ = WRITER.set(Mutex::new(None));
    let runtime = Arc::new(Mutex::new(Gap::default()));
    let task = runtime.clone();
    let start = Instant::now();
    tokio::spawn(async move {
        let mut prev = start;
        while start.elapsed().as_secs() < LIMIT {
            tokio::time::sleep(PERIOD).await;
            let now = Instant::now();
            task.lock().unwrap().record(now - prev);
            prev = now;
        }
    });
    std::thread::Builder::new()
        .name("temporal-watch".into())
        .spawn(move || {
            let mut prev = start;
            let mut window = Window::default();
            loop {
                std::thread::sleep(PERIOD);
                let now = Instant::now();
                let second = (now - start).as_secs();
                if second != window.second {
                    window.runtime = std::mem::take(&mut *runtime.lock().unwrap());
                    let Ok(line) = serde_json::to_string(&window) else {
                        break;
                    };
                    if writeln!(io::stdout(), "{line}").is_err() || second >= LIMIT {
                        break;
                    }
                    window = Window {
                        second,
                        ..Window::default()
                    };
                }
                window.dedicated.record(now - prev);
                prev = now;
                window.sample();
            }
        })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retains_peak_and_time_together() {
        let mut gap = Gap::default();
        gap.record(PERIOD);
        let end = gap.end_unix_ns;
        gap.record(Duration::from_millis(2));
        assert_eq!(gap.gap_ns, 5_000_000);
        assert_eq!(gap.end_unix_ns, end);
    }

    #[test]
    fn sample_only_an_active_slow_writer() {
        WRITER.set(Mutex::new(None)).ok().unwrap();
        let mut w = Window::default();
        assert!(enter(0).is_none());
        let held = enter(17).unwrap();
        assert!(enter(19).is_none());
        WRITER
            .get()
            .unwrap()
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .since -= PERIOD;
        w.sample();
        drop(held);
        w.sample();
        assert_eq!(w.samples.len(), 1);
        assert_eq!(w.samples[0].token, 17);
        #[cfg(target_os = "macos")]
        assert_ne!(w.samples[0].state, "unknown");
    }
}
