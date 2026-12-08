//! Compare parent membership across builds with different sibling order. The public
//! point API still preserves the order supplied to each individual build.
use super::{call, output, status, vg_release, SERIAL};
use serde_json::{json, Value};
use std::{path::Path, time::Duration};
use velagraph::{
    ordered_projection::{
        replay::{
            Event, Partition, Position, QueryablePosition, ReplayBuilder, ReplayReplica,
            ReplaySource,
        },
        PointRead, View,
    },
    ExecutionControl,
};

fn entry(id: u64, from: i64, to: i64) -> Value {
    json!({"id": id, "from": from, "to": to})
}

fn changes(updated: bool, reverse: bool) -> Value {
    // At business time 5, child 2 moves from parent 10 to 20 and child 9 expires.
    // Child 7 occurs twice under parent 10 throughout.
    let until = if updated { 5 } else { 10 };
    let mut left = vec![
        entry(7, 0, 10),
        entry(2, 0, until),
        entry(7, 0, 10),
        entry(9, 0, until),
    ];
    let mut right = vec![entry(8, 0, 10)];
    if updated {
        right.push(entry(2, 5, 10));
    }
    if reverse {
        left.reverse();
        right.reverse();
    }
    let last = if updated {
        json!({"op":"remove", "id":30})
    } else {
        json!({"op":"set", "id":30, "entries":[entry(6,0,10)]})
    };
    let mut rows = vec![
        json!({"op":"set", "id":10, "entries":left}),
        json!({"op":"set", "id":20, "entries":right}),
        last,
    ];
    if !updated {
        rows.push(json!({"op":"set", "id":50, "entries":[entry(15,0,20)]}));
    }
    Value::Array(rows)
}

fn check_contents(version: u64, mut point: impl FnMut(u64, i64) -> PointRead) {
    for (time, left, right) in [
        (4, vec![2, 7, 7, 9], vec![8]),
        (
            5,
            if version == 1 {
                vec![2, 7, 7, 9]
            } else {
                vec![7, 7]
            },
            match version {
                1 => vec![8],
                2 => vec![2, 8],
                3 => vec![8, 12],
                _ => panic!("unexpected test version {version}"),
            },
        ),
        (10, vec![], vec![]),
    ] {
        let last = (version == 1).then(|| if time < 10 { vec![6] } else { vec![] });
        for (parent, expected) in [
            (10, Some(left)),
            (20, Some(right)),
            (30, last),
            (40, None),
            (50, Some(vec![15])),
        ] {
            let mut result = point(parent, time);
            assert_eq!(result.version, version);
            if let Some(ids) = &mut result.ids {
                ids.sort_unstable();
            }
            assert_eq!(
                result.ids, expected,
                "parent {parent}, time {time}, version {version}"
            );
        }
    }
}

fn ffi_open(path: &Path) -> u64 {
    let (s, r) = call(8, 0, json!({"path": path}));
    assert_eq!(s, status::OK);
    r.value
}

fn ffi_publish(handle: u64, expected: u64, rows: Value) {
    let (s, r) = call(
        9,
        handle,
        json!({"pair":1,"view":"first","expected_version":expected,"changes":rows}),
    );
    assert_eq!(s, status::OK);
    assert_eq!(r.value, expected + 1);
}

fn ffi_point(handle: u64, version: u64, parent: u64, time: i64) -> PointRead {
    let (s, r) = call(
        10,
        handle,
        json!({"pair":1,"view":"first","version":version,"id":parent,"valid_time":time}),
    );
    assert_eq!(s, status::OK);
    let body = output(r.buffer);
    PointRead {
        version: body["version"].as_u64().unwrap(),
        ids: serde_json::from_value(body.get("ids").unwrap().clone()).unwrap(),
    }
}

fn parents(version: u64) -> Vec<u64> {
    if version == 1 {
        vec![10, 20, 30, 50]
    } else {
        vec![10, 20, 50]
    }
}

fn check_ffi(handle: u64, version: u64) {
    let (s, r) = call(
        11,
        handle,
        json!({"pair":1,"view":"first","version":version,"limit":16}),
    );
    assert_eq!(s, status::OK);
    let page = output(r.buffer);
    assert_eq!(page["version"], version);
    assert_eq!(page["ids"], json!(parents(version)));
    assert!(page["next"].is_null());
    check_contents(version, |p, t| ffi_point(handle, version, p, t));
}

#[test]
fn ffi_parent_contents_survive_a_physical_checkpoint() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("writer");
    let copy = dir.path().join("checkpoint");
    let writer = ffi_open(&path);
    ffi_publish(writer, 0, changes(false, false));
    check_ffi(writer, 1);
    assert_eq!(vg_release(writer), status::OK);

    // The host owns physical checkpoint creation for a format-1 ABI store.
    {
        let db = rocksdb::DB::open(&rocksdb::Options::default(), &path).unwrap();
        rocksdb::checkpoint::Checkpoint::new(&db)
            .unwrap()
            .create_checkpoint(&copy)
            .unwrap();
    }
    let restored = ffi_open(&copy);
    assert_eq!(ffi_point(restored, 1, 10, 4).ids.unwrap(), [7, 2, 7, 9]);
    check_ffi(restored, 1);
    ffi_publish(restored, 1, changes(true, false));
    check_ffi(restored, 2);
    check_ffi(restored, 1);
    assert_eq!(vg_release(restored), status::OK);
}

// Delivery is driven explicitly below to repeat the same immutable event.
struct Watermark(Position);
impl ReplaySource for Watermark {
    fn watermarks(&mut self) -> velagraph::Result<Vec<Position>> {
        Ok(vec![self.0])
    }
    fn next_after(&mut self, _: Position) -> velagraph::Result<Option<Event>> {
        Ok(None)
    }
}

#[test]
fn replay_parent_contents_survive_redelivery_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("replica");
    let part = Partition {
        source: [1; 16],
        pair: 1,
        view: View::First,
    };
    let cut = Position {
        partition: part,
        offset: 10,
    };
    let next = Position { offset: 11, ..cut };
    let control = ExecutionControl::new(Default::default(), Duration::from_secs(30)).unwrap();
    let mut builder = ReplayBuilder::create(&dir.path().join("writer"), &[cut], true).unwrap();
    let baseline = serde_json::from_value::<Vec<_>>(changes(false, true)).unwrap();
    builder.append(part, &baseline, &control).unwrap();
    builder.finish_partition(part).unwrap();
    builder.checkpoint(&db).unwrap();
    drop(builder);
    let event = Event {
        position: next,
        previous: cut.offset,
        changes: serde_json::from_value(changes(true, true)).unwrap(),
    };
    let check = |replica: &ReplayReplica, applied: Position, version: u64| {
        let ready = replica
            .admit(&mut Watermark(applied), &control)
            .unwrap()
            .unwrap();
        assert_eq!(
            ready.queryable_position(part, &control).unwrap(),
            QueryablePosition { applied, version }
        );
        let page = ready.scan_row_ids(part, None, 16, &control).unwrap();
        assert_eq!(page.version, version);
        assert_eq!(page.ids, parents(version));
        assert!(page.next.is_none());
        check_contents(version, |p, t| ready.point(part, t, p, &control).unwrap());
        if version == 1 {
            assert_eq!(
                ready.point(part, 4, 10, &control).unwrap().ids.unwrap(),
                [9, 7, 2, 7]
            );
        }
    };
    let replica = ReplayReplica::open(&db, true).unwrap();
    check(&replica, cut, 1);
    replica.apply(&event, &control).unwrap();
    check(&replica, next, 2);
    drop(replica);
    let reopened = ReplayReplica::open(&db, true).unwrap();
    check(&reopened, next, 2);
    reopened.apply(&event, &control).unwrap();
    check(&reopened, next, 2);

    let latest = Position { offset: 12, ..cut };
    let replacement = Event {
        position: latest,
        previous: next.offset,
        changes: serde_json::from_value(json!([
            {"op":"set", "id":20, "entries":[entry(8,0,10), entry(12,5,10)]}
        ]))
        .unwrap(),
    };
    reopened.apply(&replacement, &control).unwrap();
    check(&reopened, latest, 3);
    drop(reopened);
    let replica = ReplayReplica::open(&db, true).unwrap();
    check(&replica, latest, 3);
    replica.apply(&event, &control).unwrap();
    check(&replica, latest, 3);
}
