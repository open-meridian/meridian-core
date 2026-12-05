//! The ownership token's bytes as core encodes them (contract 31; M2 3.1,
//! decision 43): two fields compared in order, `generation` (`uint32`) then
//! `epoch` (`uint64`), never packed, 0 absent and never minted, values kept
//! in signed range. Carried as `RoutedToken` (generation 1, epoch 2, item 3)
//! and on `MessageMeta` beside `shard` (`shard_epoch` 22, `shard_generation`
//! 24, `routed_tokens` 25).
//!
//! Core's candidate vectors: each byte string below was derived from the
//! protobuf wire rules by hand (a key is the field number shifted left three
//! with the wire type, varint 0 or length-delimited 2; a varint is seven bits
//! a byte, low first, the high bit set on every byte but the last; proto3
//! leaves a zero field out), not from prost, and prost's encoding must equal
//! it and read back from it. The bundle's vectors are G7e's.

use meridian_pb::v1::{MessageMeta, RoutedToken};
use prost::Message;

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn token(generation: u32, epoch: u64, item: &str) -> RoutedToken {
    RoutedToken {
        generation,
        epoch,
        item: item.into(),
    }
}

/// Each case, its bytes, and that they read back as the same token.
fn encodes(case: &str, message: &impl Message, bytes: &str) {
    assert_eq!(hex(&message.encode_to_vec()), bytes, "{case}");
}

#[test]
fn the_routed_token_encodes_to_cores_candidate_vectors() {
    let cases = [
        // The lowest token minted, on the control partition.
        (token(1, 1, "control"), "080110011a07636f6e74726f6c"),
        // The ceiling of the signed range in both halves: 2^31 - 1 and
        // 2^63 - 1.
        (
            token(i32::MAX as u32, i64::MAX as u64, ""),
            "08ffffffff0710ffffffffffffffff7f",
        ),
        // Absent: both halves 0, nothing on the wire.
        (token(0, 0, ""), ""),
        // A lake range's item.
        (
            token(3, 42, "truefx:live/0000-7fff"),
            "0803102a1a157472756566783a6c6976652f303030302d37666666",
        ),
    ];
    for (case, bytes) in &cases {
        encodes(&format!("{case:?}"), case, bytes);
        assert_eq!(
            &RoutedToken::decode(&case.encode_to_vec()[..]).unwrap(),
            case,
            "reads back"
        );
    }
}

#[test]
fn the_shards_token_on_the_envelope_encodes_to_cores_candidate_vectors() {
    let pair = |epoch: u64, generation: u32| MessageMeta {
        shard_epoch: epoch,
        shard_generation: generation,
        ..Default::default()
    };
    encodes("the lowest", &pair(1, 1), "b00101c00101");
    encodes(
        "the ceiling",
        &pair(i64::MAX as u64, i32::MAX as u32),
        "b001ffffffffffffffff7fc001ffffffff07",
    );
    encodes("absent", &pair(0, 0), "");
    let routed = MessageMeta {
        routed_tokens: vec![
            token(1, 1, "control"),
            token(i32::MAX as u32, i64::MAX as u64, "P0"),
        ],
        ..Default::default()
    };
    encodes(
        "two routed tokens, in order",
        &routed,
        "ca010d080110011a07636f6e74726f6cca011408ffffffff0710ffffffffffffffff7f1a025030",
    );
    let read = MessageMeta::decode(
        &MessageMeta {
            shard_generation: i32::MAX as u32,
            shard_epoch: i64::MAX as u64,
            ..routed.clone()
        }
        .encode_to_vec()[..],
    )
    .unwrap();
    assert_eq!(
        (read.shard_generation, read.shard_epoch, read.routed_tokens),
        (i32::MAX as u32, i64::MAX as u64, routed.routed_tokens),
        "reads back"
    );
}
