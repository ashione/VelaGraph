//! Explicit opt-in timing of actual synchronous RocksDB write calls, not fsync alone.
use serde::{Deserialize, Serialize};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    mpsc::{self, Receiver, SyncSender},
    Arc,
};
use std::time::Instant;

/// The storage call site. An apply batch may contain multiple Raft entries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    LogAppend,
    StateApply,
}

/// Inclusive range and actual number of entries in one write batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogBatch {
    pub first: openraft::LogId<u64>,
    pub last: openraft::LogId<u64>,
    pub count: u64,
}
impl LogBatch {
    pub(crate) fn note(span: &mut Option<Self>, id: openraft::LogId<u64>) {
        match span {
            Some(s) => {
                s.last = id;
                s.count = s.count.saturating_add(1);
            }
            None => {
                *span = Some(Self {
                    first: id,
                    last: id,
                    count: 1,
                })
            }
        }
    }
    pub fn is_single(&self, id: openraft::LogId<u64>) -> bool {
        self.count == 1 && self.first == id && self.last == id
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Instance {
    pub group: u64,
    pub node: u64,
    pub incarnation: [u8; 16],
}

/// One completed RocksDB call. Byte count is encoded batch size, not disk I/O.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Report {
    pub kind: Kind,
    pub instance: Option<Instance>,
    pub batch: LogBatch,
    pub write_start_ns: u64,
    pub apply_begin_ns: Option<u64>,
    pub batch_bytes: usize,
    pub elapsed_ns: u64,
    pub ok: bool,
}

const CAPACITY: usize = 64;

/// Observer owned by one diagnostic node; never blocks on a full or absent reader.
#[derive(Debug, Clone)]
pub struct Sink {
    origin: Instant,
    instance: Option<Instance>,
    sender: SyncSender<Report>,
    dropped: Arc<AtomicU64>,
}

/// The owner drains a bounded batch at an explicit observation point.
pub struct Reports {
    receiver: Receiver<Report>,
    dropped: Arc<AtomicU64>,
}

pub fn channel() -> (Sink, Reports) {
    let (sender, receiver) = mpsc::sync_channel(CAPACITY);
    let dropped = Arc::new(AtomicU64::new(0));
    (
        Sink {
            origin: Instant::now(),
            instance: None,
            sender,
            dropped: dropped.clone(),
        },
        Reports { receiver, dropped },
    )
}

impl Reports {
    pub fn drain(&self) -> Vec<Report> {
        self.receiver.try_iter().take(CAPACITY).collect()
    }

    /// Cumulative channel loss. For a cut, drain only after work is quiescent.
    pub fn dropped_total(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

fn nanos(d: std::time::Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}
impl Sink {
    pub(crate) fn bind(mut self, group: u64, node: u64, incarnation: [u8; 16]) -> Self {
        self.instance = Some(Instance {
            group,
            node,
            incarnation,
        });
        self
    }

    pub(crate) fn measure<T, E>(
        &self,
        kind: Kind,
        batch: LogBatch,
        apply_begin: Option<Instant>,
        batch_bytes: usize,
        call: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E> {
        let start = Instant::now();
        let result = call();
        let elapsed = start.elapsed();
        let report = Report {
            kind,
            batch,
            instance: self.instance,
            write_start_ns: nanos(start - self.origin),
            apply_begin_ns: apply_begin.map(|t| nanos(t - self.origin)),
            batch_bytes,
            elapsed_ns: nanos(elapsed),
            ok: result.is_ok(),
        };
        if self.sender.try_send(report).is_err() {
            let mut dropped = self.dropped.load(Ordering::Relaxed);
            while let Some(next) = dropped.checked_add(1) {
                match self.dropped.compare_exchange_weak(
                    dropped,
                    next,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(current) => dropped = current,
                }
            }
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pressure_and_failure_do_not_change_call_results() {
        let (sink, reports) = channel();
        let first = openraft::LogId::new(openraft::CommittedLeaderId::new(1, 1), 7);
        let last = openraft::LogId::new(openraft::CommittedLeaderId::new(2, 1), 8);
        let mut span = None;
        LogBatch::note(&mut span, first);
        assert!(span.unwrap().is_single(first));
        LogBatch::note(&mut span, last);
        let batch = span.unwrap();
        assert!(!batch.is_single(first) && !batch.is_single(last));
        assert_eq!((batch.first, batch.last, batch.count), (first, last, 2));
        assert_eq!(
            sink.measure(Kind::StateApply, batch, None, 5, || Err::<(), _>(19)),
            Err(19)
        );
        for n in 1..=CAPACITY {
            assert_eq!(
                sink.measure(Kind::LogAppend, batch, None, n, || Ok::<_, ()>(n)),
                Ok(n)
            );
        }
        assert_eq!(reports.dropped_total(), 1);
        let read = reports.drain();
        assert_eq!(read.len(), CAPACITY);
        assert!(!read[0].ok);
        assert_eq!(read[0].kind, Kind::StateApply);
        assert_eq!(read[0].batch_bytes, 5);
        assert!(read[1..].iter().all(|r| r.kind == Kind::LogAppend && r.ok));
        assert!(reports.drain().is_empty());
        drop(reports);
        assert_eq!(
            sink.measure(Kind::StateApply, batch, None, 9, || Ok::<_, ()>(42)),
            Ok(42)
        );
        assert_eq!(sink.dropped.load(Ordering::Relaxed), 2);
    }
}
