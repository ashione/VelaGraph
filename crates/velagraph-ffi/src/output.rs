use crate::{
    bounds::Permit,
    registry::{Buffer, Resource, Slot},
    status::{self, Result},
};
use std::io::{self, Write};
use velagraph::ExecutionControl;
#[cfg(test)]
thread_local! { pub(super) static FAIL_ALLOCATION: std::cell::Cell<bool> = const { std::cell::Cell::new(false) }; }
pub struct Output {
    permit: Permit,
    slot: Slot,
    limit: usize,
}
struct Writer<'a> {
    bytes: Vec<u8>,
    limit: usize,
    control: &'a ExecutionControl,
    full: bool,
    allocation_failed: bool,
}
impl Write for Writer<'_> {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        // write_all retries Interrupted. Cancellation and expiry are permanent,
        // and encode rechecks the control to recover the exact status.
        self.control
            .check()
            .map_err(|_| io::Error::other("execution stopped"))?;
        let Some(needed) = self
            .bytes
            .len()
            .checked_add(b.len())
            .filter(|n| *n <= self.limit)
        else {
            self.full = true;
            return Err(io::Error::other("native result limit"));
        };
        if needed > self.bytes.capacity() {
            #[cfg(test)]
            if FAIL_ALLOCATION.with(|flag| flag.replace(false)) {
                self.allocation_failed = true;
                return Err(io::Error::other("injected allocation failure"));
            }
            let capacity = needed
                .max(self.bytes.capacity().saturating_mul(2))
                .max(256)
                .min(self.limit);
            if self
                .bytes
                .try_reserve_exact(capacity - self.bytes.len())
                .is_err()
            {
                self.allocation_failed = true;
                return Err(io::Error::other("native result allocation failed"));
            }
        }
        self.bytes.extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
impl Output {
    pub fn reserve(limit: usize) -> Result<Self> {
        Ok(Self {
            permit: Permit::wire(limit)?,
            slot: Slot::reserve()?,
            limit,
        })
    }
    pub fn encode(
        mut self,
        value: &impl serde::Serialize,
        control: &ExecutionControl,
    ) -> Result<u64> {
        let mut w = Writer {
            bytes: Vec::new(),
            limit: self.limit,
            control,
            full: false,
            allocation_failed: false,
        };
        if let Err(e) = serde_json::to_writer(&mut w, value) {
            control.check()?;
            if w.full {
                return Err(status::limit("native encoded result exceeds output limit"));
            }
            if w.allocation_failed {
                return Err(status::limit("native result allocation failed"));
            }
            return Err(e.into());
        }
        control.check()?;
        self.permit.shrink(w.bytes.capacity());
        self.slot.publish(Resource::Buffer(Buffer {
            bytes: w.bytes,
            _permit: self.permit,
        }))
    }
}

pub(super) fn allocate(size: usize) -> Result<Vec<u8>> {
    #[cfg(test)]
    if FAIL_ALLOCATION.with(|flag| flag.replace(false)) {
        return Err(status::limit("native result allocation failed"));
    }
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(size)
        .map_err(|_| status::limit("native result allocation failed"))?;
    Ok(bytes)
}
impl Output {
    pub fn encode_packed(
        mut self,
        version: u64,
        metadata: Option<&[u8]>,
        results: &[velagraph::GremlinResult],
        control: &ExecutionControl,
    ) -> Result<u64> {
        let bytes = crate::packed::encode(version, metadata, results, self.limit, control)?;
        self.permit.shrink(bytes.capacity());
        self.slot.publish(Resource::Buffer(Buffer {
            bytes,
            _permit: self.permit,
        }))
    }
}

#[test]
fn cancelled_json_write_is_not_retryable() {
    let token = velagraph::CancellationToken::default();
    let control = ExecutionControl::new(token.clone(), std::time::Duration::from_secs(5)).unwrap();
    let mut writer = Writer {
        bytes: Vec::new(),
        limit: 64,
        control: &control,
        full: false,
        allocation_failed: false,
    };
    writer.write_all(b"[").unwrap();
    token.cancel();
    // Check one write directly so a regression fails without hanging the test.
    assert_ne!(
        writer.write(b"]").unwrap_err().kind(),
        io::ErrorKind::Interrupted
    );
    assert_eq!(writer.bytes, b"[");
}
