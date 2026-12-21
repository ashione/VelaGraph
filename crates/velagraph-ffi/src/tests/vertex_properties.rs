use super::*;

#[test]
fn property_frame_matches_shape_and_output_limit() {
    let _guard = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let before = (registry::count(), bounds::wire_used());
    let dir = tempfile::tempdir().unwrap();
    let (code, store) = call(1, 0, json!({"backend":"temporal", "path":dir.path()}));
    assert_eq!(code, status::OK);
    let id = store.value;
    let write = json!({"expected_version":0,"mutations":[
        {"op":"put_vertex","vertex":{"id":42,"properties":{"n":{"Integer":-1},"z":"Null"}},"valid":{"from":0}}
    ]});
    assert_eq!(call(2, id, write).0, status::OK);
    let request =
        json!({"ids":[42,8],"keys":["n","absent","z"],"version":1,"valid_time_micros":10});
    let data = serde_json::to_vec(&request).unwrap();
    // 64-byte header, two descriptors, vertex and two scalars, two masks.
    let (code, reply) = call_bytes(13, id, &data, 0, 184);
    assert_eq!(code, status::OK);
    assert_eq!(reply.value, 1);
    let mut frame = [0; 184];
    assert_eq!(
        unsafe { vg_buffer_copy(reply.buffer, frame.as_mut_ptr(), 184) },
        status::OK
    );
    assert_eq!(vg_release(reply.buffer), status::OK);
    let word = |i: usize| u64::from_le_bytes(frame[i..i + 8].try_into().unwrap());
    assert_eq!(&frame[..8], b"VGQR0001");
    assert_eq!(
        [
            word(8),
            word(16),
            word(24),
            word(32),
            word(40),
            word(48),
            word(56)
        ],
        [1, 2, 3, 168, 16, 1, 184]
    );
    assert_eq!([word(64), word(72), word(80), word(88)], [0, 3, 3, 0]);
    assert_eq!(
        [word(96), word(104), word(120), word(128), word(144)],
        [1, 42, 3, u64::MAX, 6]
    );
    assert_eq!([word(168), word(176)], [5, 0]);

    for (code, reply) in [
        call_bytes(13, id, &data, 0, 183),
        call_bytes(13, id, &vec![0; 128 * 1024 + 1], 0, 184),
        call(
            13,
            id,
            json!({"ids":[42],"keys":vec!["n";65],"valid_time_micros":0}),
        ),
    ] {
        assert_eq!(code, status::LIMIT);
        assert_eq!(reply.buffer, 0);
    }
    assert_eq!(
        call(13, id, json!({"ids":[42],"keys":["n"]})).0,
        status::INVALID
    );
    let mut unknown = request.clone();
    unknown["extra"] = json!(true);
    assert_eq!(call(13, id, unknown).0, status::INVALID);
    assert_eq!(vg_release(id), status::OK);
    let (code, mem) = call(1, 0, json!({"backend":"memory","identity":"test"}));
    assert_eq!(code, status::OK);
    assert_eq!(call(13, mem.value, request).0, status::UNSUPPORTED);
    assert_eq!(vg_release(mem.value), status::OK);
    assert_eq!((registry::count(), bounds::wire_used()), before);
}
