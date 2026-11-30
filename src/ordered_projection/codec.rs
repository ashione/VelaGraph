use super::{corrupt, Entry, Result, MAX_ROW_ENTRIES};

pub(super) const ABSENT: u8 = 0;
const RAW: u8 = 1;
const SPLICE: u8 = 2;
const WIDTH: usize = 24;
const HEADER: usize = 13;
pub(super) const MAX_PAYLOAD: usize = 1 + WIDTH * MAX_ROW_ENTRIES;
pub(super) const MIN_SHARED_ENTRIES: usize = 4;

fn append(out: &mut Vec<u8>, entries: &[Entry]) {
    for e in entries {
        out.extend(e.id.to_be_bytes());
        out.extend(e.from.to_be_bytes());
        out.extend(e.to.to_be_bytes());
    }
}

fn parse(bytes: &[u8]) -> Result<Vec<Entry>> {
    let (entries, tail) = bytes.as_chunks::<WIDTH>();
    if !tail.is_empty() || entries.len() > MAX_ROW_ENTRIES {
        return Err(corrupt());
    }
    entries
        .iter()
        .map(|b| {
            let e = Entry {
                id: u64::from_be_bytes(b[..8].try_into().unwrap()),
                from: i64::from_be_bytes(b[8..16].try_into().unwrap()),
                to: i64::from_be_bytes(b[16..].try_into().unwrap()),
            };
            if e.from >= e.to {
                return Err(corrupt());
            }
            Ok(e)
        })
        .collect()
}

// Copy a common prefix and suffix from a single immutable raw peer revision.
// Reordered and repeated entries in the middle remain literal.
pub(super) fn encode(entries: &[Entry], peer: Option<(u64, Vec<u8>)>) -> Result<Vec<u8>> {
    if let Some((revision, data)) = peer {
        if let Some(bytes) = data.strip_prefix(&[RAW]) {
            let base = parse(bytes)?;
            let left = base.iter().zip(entries).take_while(|(a, b)| a == b).count();
            let right = base[left..]
                .iter()
                .rev()
                .zip(entries[left..].iter().rev())
                .take_while(|(a, b)| a == b)
                .count();
            let middle = &entries[left..entries.len() - right];
            if HEADER + WIDTH * middle.len() < 1 + WIDTH * entries.len() {
                let mut out = vec![SPLICE];
                out.extend(revision.to_be_bytes());
                out.extend((left as u16).to_be_bytes());
                out.extend((right as u16).to_be_bytes());
                append(&mut out, middle);
                return Ok(out);
            }
        }
    }
    let mut out = Vec::with_capacity(1 + WIDTH * entries.len());
    out.push(RAW);
    append(&mut out, entries);
    Ok(out)
}

pub(super) fn decode<B: AsRef<[u8]>>(
    data: &[u8],
    anchor: impl FnOnce(u64) -> Result<B>,
) -> Result<Vec<Entry>> {
    if let Some(raw) = data.strip_prefix(&[RAW]) {
        return parse(raw);
    }
    if data.first() != Some(&SPLICE) || data.len() < HEADER {
        return Err(corrupt());
    }
    let revision = u64::from_be_bytes(data[1..9].try_into().unwrap());
    if revision == 0 {
        return Err(corrupt());
    }
    let left = u16::from_be_bytes(data[9..11].try_into().unwrap()) as usize;
    let right = u16::from_be_bytes(data[11..13].try_into().unwrap()) as usize;
    let middle = parse(&data[HEADER..])?;
    let raw = anchor(revision)?;
    let base = parse(raw.as_ref().strip_prefix(&[RAW]).ok_or_else(corrupt)?)?;
    let shared = left + right;
    if shared > base.len() || shared + middle.len() > MAX_ROW_ENTRIES {
        return Err(corrupt());
    }
    let mut result = Vec::with_capacity(shared + middle.len());
    result.extend_from_slice(&base[..left]);
    result.extend(middle);
    result.extend_from_slice(&base[base.len() - right..]);
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn e(id: u64) -> Entry {
        Entry {
            id,
            from: -1,
            to: 1,
        }
    }

    #[test]
    fn golden_and_splices_preserve_duplicate_occurrences_and_time() {
        let raw = encode(&[e(1)], None).unwrap();
        let bytes = [
            &[1][..],
            &1u64.to_be_bytes(),
            &(-1i64).to_be_bytes(),
            &1i64.to_be_bytes(),
        ]
        .concat();
        assert_eq!(raw, bytes);
        let entries = [e(1), e(7), e(7), e(9), e(3)];
        let base = encode(&entries, None).unwrap();
        let same = encode(&entries, Some((4, base.clone()))).unwrap();
        assert_eq!(same, [2, 0, 0, 0, 0, 0, 0, 0, 4, 0, 5, 0, 0]);
        let target = [e(1), e(7), Entry { from: 0, ..e(7) }, e(3)];
        let delta = encode(&target, Some((4, base.clone()))).unwrap();
        assert_eq!(&delta[..HEADER], &[2, 0, 0, 0, 0, 0, 0, 0, 4, 0, 2, 0, 1]);
        assert_eq!(
            decode(&delta, |rev| {
                assert_eq!(rev, 4);
                Ok(&base)
            })
            .unwrap(),
            target
        );
        let mut invalid = delta.clone();
        invalid[10] = 5;
        assert!(decode(&invalid, |_| Ok(&base)).is_err());
        assert!(decode(&delta, |_| Ok(&same)).is_err());
        assert!(decode::<&[u8]>(&delta, |_| Err(corrupt())).is_err());
        assert_eq!(encode(&target, Some((5, same))).unwrap()[0], RAW);
        assert!(decode(&[RAW, 1], |_| Ok(&base)).is_err());
    }
}
