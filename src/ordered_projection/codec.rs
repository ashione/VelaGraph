use super::{corrupt, Entry, Result, MAX_ROW_ENTRIES};

pub(super) const ABSENT: u8 = 0;
const RAW: u8 = 1;
const SPLICE: u8 = 2;
const WIDTH: usize = 24;
const HEADER: usize = 13;
pub(super) const MAX_PAYLOAD: usize = 1 + WIDTH * MAX_ROW_ENTRIES;
pub(super) const MIN_SHARED_ENTRIES: usize = 4;

// Membership examines the record envelope. Entry contents and peer anchors are
// validated when reading adjacency, without fetching them just to test existence.
pub(super) fn membership(bytes: &[u8]) -> Result<bool> {
    if bytes.len() > MAX_PAYLOAD {
        return Err(corrupt());
    }
    match bytes {
        [ABSENT] => Ok(false),
        [RAW, rest @ ..]
            if rest.len().is_multiple_of(WIDTH) && rest.len() / WIDTH <= MAX_ROW_ENTRIES =>
        {
            Ok(true)
        }
        [SPLICE, ..] if bytes.len() >= HEADER => {
            let literals = bytes.len() - HEADER;
            let prefix = u16::from_be_bytes(bytes[9..11].try_into().unwrap()) as usize;
            let suffix = u16::from_be_bytes(bytes[11..13].try_into().unwrap()) as usize;
            if bytes[1..9] == [0; 8]
                || !literals.is_multiple_of(WIDTH)
                || prefix + suffix + literals / WIDTH > MAX_ROW_ENTRIES
            {
                return Err(corrupt());
            }
            Ok(true)
        }
        _ => Err(corrupt()),
    }
}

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
    #[test]
    fn membership_checks_record_envelope() {
        assert!(!membership(&[ABSENT]).unwrap());
        assert!(membership(&[RAW]).unwrap());
        let shared = encode(&[e(8); 8], Some((1, encode(&[e(8); 8], None).unwrap()))).unwrap();
        assert_eq!(shared[0], SPLICE);
        assert!(membership(&shared).unwrap());
        for invalid in [&[][..], &[ABSENT, 0], &[RAW, 0], &[SPLICE], &[99]] {
            assert!(membership(invalid).is_err());
        }
    }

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
