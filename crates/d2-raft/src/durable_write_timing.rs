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

/// The complete member ledger walk inside archive verification, including
/// projection and decision checks performed by its callback. Counts describe
/// the verified ledger prefix, not physical I/O or the incoming write batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerWalk {
    pub begin_ns: u64,
    pub end_ns: u64,
    pub events: u64,
    pub segments: u64,
    pub encoded_bytes: u64,
}

/// Monotonic marks on the same local clock as the enclosing report.
/// Each mark covers the batch as a whole, even with multiple commands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplyMarks {
    /// Absent in older reports. Both endpoints use the enclosing sink clock.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ledger_walk: Option<LedgerWalk>,
    pub archive_verified_ns: u64,
    pub entries_begin_ns: u64,
    pub entries_end_ns: u64,
}

pub(crate) struct ArchiveTrace {
    origin: Instant,
    pub begin: Instant,
    pub walk: Option<LedgerWalk>,
}

impl ArchiveTrace {
    pub(crate) fn now_ns(&self) -> u64 {
        nanos(self.origin.elapsed())
    }
}

pub(crate) struct ApplyTrace {
    pub archive: ArchiveTrace,
    pub archive_verified: Instant,
    pub entries_begin: Instant,
    pub entries_end: Instant,
}

/// One completed RocksDB call. Byte count is encoded batch size, not disk I/O.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Report {
    pub kind: Kind,
    pub instance: Option<Instance>,
    pub batch: LogBatch,
    pub write_start_ns: u64,
    pub apply_begin_ns: Option<u64>,
    /// Absent for log writes and pre-instrumentation reports.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub apply_marks: Option<ApplyMarks>,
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

    pub(crate) fn begin_archive(&self) -> ArchiveTrace {
        ArchiveTrace {
            origin: self.origin,
            begin: Instant::now(),
            walk: None,
        }
    }

    pub(crate) fn measure<T, E>(
        &self,
        kind: Kind,
        batch: LogBatch,
        apply: Option<ApplyTrace>,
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
            apply_begin_ns: apply.as_ref().map(|t| nanos(t.archive.begin - self.origin)),
            apply_marks: apply.map(|t| ApplyMarks {
                ledger_walk: t.archive.walk,
                archive_verified_ns: nanos(t.archive_verified - self.origin),
                entries_begin_ns: nanos(t.entries_begin - self.origin),
                entries_end_ns: nanos(t.entries_end - self.origin),
            }),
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
    fn failed_batch_preserves_marks_and_older_reports_have_no_breakdown() {
        let (sink, reports) = channel();
        let id = openraft::LogId::new(openraft::CommittedLeaderId::new(1, 1), 7);
        let batch = LogBatch {
            first: id,
            last: id,
            count: 1,
        };
        let mut archive = sink.begin_archive();
        let begin_ns = nanos(archive.begin - sink.origin);
        archive.walk = Some(LedgerWalk {
            begin_ns: archive.now_ns(),
            end_ns: archive.now_ns(),
            events: 4,
            segments: 1,
            encoded_bytes: 100,
        });
        let trace = ApplyTrace {
            archive,
            archive_verified: Instant::now(),
            entries_begin: Instant::now(),
            entries_end: Instant::now(),
        };
        let expected = ApplyMarks {
            ledger_walk: trace.archive.walk,
            archive_verified_ns: nanos(trace.archive_verified - sink.origin),
            entries_begin_ns: nanos(trace.entries_begin - sink.origin),
            entries_end_ns: nanos(trace.entries_end - sink.origin),
        };
        assert_eq!(
            sink.measure(Kind::StateApply, batch, Some(trace), 5, || Err::<(), _>(19)),
            Err(19)
        );
        let report = reports.drain().pop().unwrap();
        assert!(!report.ok);
        assert_eq!(report.apply_begin_ns, Some(begin_ns));
        assert_eq!(report.apply_marks, Some(expected));
        assert!(expected.entries_end_ns <= report.write_start_ns);
        let mut legacy = serde_json::to_value(report).unwrap();
        legacy["apply_marks"]
            .as_object_mut()
            .unwrap()
            .remove("ledger_walk")
            .unwrap();
        let prior: Report = serde_json::from_value(legacy.clone()).unwrap();
        assert_eq!(
            prior.apply_marks,
            Some(ApplyMarks {
                ledger_walk: None,
                ..expected
            })
        );
        legacy
            .as_object_mut()
            .unwrap()
            .remove("apply_marks")
            .unwrap();
        let old: Report = serde_json::from_value(legacy).unwrap();
        assert_eq!(old.apply_begin_ns, Some(begin_ns));
        assert_eq!(old.apply_marks, None);
    }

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
