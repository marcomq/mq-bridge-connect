//! The batch wire format shared with `go-bridge/wire.go`.
//!
//! One length-prefixed blob per batch: one allocation and one free per boundary
//! crossing. All integers are little-endian `u32`.
//!
//! ```text
//! u32 count
//!   u32 payload_len, payload
//!   u32 meta_count
//!     u32 key_len, key, u32 value_len, value   (x meta_count)
//! ```

use std::ops::Range;

use anyhow::{bail, Result};
use bytes::Bytes;
use mq_bridge::CanonicalMessage;

/// The metadata key that carries `message_id` through a broker, as 32 hex
/// digits. The same header mq-bridge's own NATS endpoint writes and reads.
pub(crate) const MESSAGE_ID_KEY: &str = "mq_bridge.message_id";

/// Writes `message_id` into the metadata a connector sends on.
pub(crate) fn stamp_id(message: &mut CanonicalMessage) {
    message.set_metadata(MESSAGE_ID_KEY, format!("{:032x}", message.message_id));
}

/// Takes `message_id` back from the metadata, so a message keeps its id across
/// the broker and on every redelivery. Without the key the fresh id stays.
pub(crate) fn restore_id(message: &mut CanonicalMessage) {
    let id = message
        .get_metadata(MESSAGE_ID_KEY)
        .and_then(|id| u128::from_str_radix(id, 16).ok());
    if let Some(id) = id {
        message.set_id(id);
    }
}

pub(crate) fn encode(messages: &[CanonicalMessage]) -> Vec<u8> {
    // Every length is O(1) to read, so the exact size is cheaper to compute than
    // the reallocation and copying that guessing it costs.
    let size = 4 + messages
        .iter()
        .map(|message| {
            8 + message.payload.len()
                + message
                    .metadata_iter()
                    .map(|(key, value)| 8 + key.len() + value.len())
                    .sum::<usize>()
        })
        .sum::<usize>();
    let mut blob = Vec::with_capacity(size);
    blob.extend_from_slice(&(messages.len() as u32).to_le_bytes());
    for message in messages {
        push_bytes(&mut blob, &message.payload);
        blob.extend_from_slice(&(message.metadata_len() as u32).to_le_bytes());
        for (key, value) in message.metadata_iter() {
            push_bytes(&mut blob, key.as_bytes());
            push_bytes(&mut blob, value.as_bytes());
        }
    }
    blob
}

/// Takes the batch buffer by value so each payload can be a slice of it rather
/// than a copy: `Bytes` is reference-counted, so a batch of 500 costs one
/// allocation here instead of 501. The whole buffer stays alive while any of its
/// messages does, which is the right trade while a batch travels together.
pub(crate) fn decode(blob: Bytes) -> Result<Vec<CanonicalMessage>> {
    if blob.is_empty() {
        return Ok(Vec::new());
    }
    let mut reader = Reader {
        blob: &blob,
        offset: 0,
    };
    let count = reader.u32()?;
    let mut messages = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let payload = reader.range()?;
        let meta_count = reader.u32()?;
        let mut message = CanonicalMessage::new_bytes(blob.slice(payload), None);
        message.reserve_metadata(meta_count as usize);
        for _ in 0..meta_count {
            message.set_metadata(reader.string()?, reader.string()?);
        }
        messages.push(message);
    }
    if reader.offset != blob.len() {
        bail!(
            "message batch has {} trailing bytes",
            blob.len() - reader.offset
        );
    }
    Ok(messages)
}

/// Reads the sync responses of a publish, each with the index of the request it
/// answers: `u32 count`, `count` indexes as `u32`, then the responses as a batch.
pub(crate) fn decode_responses(blob: Bytes) -> Result<Vec<(usize, CanonicalMessage)>> {
    if blob.is_empty() {
        return Ok(Vec::new());
    }
    let mut reader = Reader {
        blob: &blob,
        offset: 0,
    };
    let count = reader.u32()? as usize;
    let indexes = (0..count)
        .map(|_| reader.u32().map(|index| index as usize))
        .collect::<Result<Vec<_>>>()?;
    let responses = decode(blob.slice(reader.offset..))?;
    if responses.len() != count {
        bail!("{count} response indexes for {} responses", responses.len());
    }
    Ok(indexes.into_iter().zip(responses).collect())
}

/// Encodes the replies of a commit in the layout [`decode_responses`] reads.
pub(crate) fn encode_replies(replies: Vec<(usize, CanonicalMessage)>) -> Vec<u8> {
    if replies.is_empty() {
        return Vec::new();
    }
    let (indexes, messages): (Vec<usize>, Vec<CanonicalMessage>) = replies.into_iter().unzip();
    let batch = encode(&messages);
    let mut blob = Vec::with_capacity(4 + 4 * indexes.len() + batch.len());
    blob.extend_from_slice(&(indexes.len() as u32).to_le_bytes());
    for index in indexes {
        blob.extend_from_slice(&(index as u32).to_le_bytes());
    }
    blob.extend(batch);
    blob
}

fn push_bytes(blob: &mut Vec<u8>, value: &[u8]) {
    blob.extend_from_slice(&(value.len() as u32).to_le_bytes());
    blob.extend_from_slice(value);
}

struct Reader<'a> {
    blob: &'a [u8],
    offset: usize,
}

impl Reader<'_> {
    fn u32(&mut self) -> Result<u32> {
        let end = self.offset + 4;
        let Some(field) = self.blob.get(self.offset..end) else {
            bail!("truncated message batch");
        };
        self.offset = end;
        Ok(u32::from_le_bytes(field.try_into().expect("4 bytes")))
    }

    /// Where the next field sits in the blob, rather than its bytes, so a caller
    /// holding the blob can slice it instead of copying out of it.
    fn range(&mut self) -> Result<Range<usize>> {
        let length = self.u32()? as usize;
        let end = self.offset + length;
        if end > self.blob.len() {
            bail!("truncated message batch");
        }
        Ok(std::mem::replace(&mut self.offset, end)..end)
    }

    fn bytes(&mut self) -> Result<&[u8]> {
        let field = self.range()?;
        Ok(&self.blob[field])
    }

    fn string(&mut self) -> Result<String> {
        Ok(String::from_utf8_lossy(self.bytes()?).into_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(payload: &str, metadata: &[(&str, &str)]) -> CanonicalMessage {
        let mut message = CanonicalMessage::from(payload.as_bytes().to_vec());
        message.extend_metadata(metadata.iter().copied());
        message
    }

    #[test]
    fn responses_decode_with_the_index_of_their_request() {
        let mut blob = Vec::new();
        for value in [2u32, 2, 0] {
            blob.extend_from_slice(&value.to_le_bytes());
        }
        blob.extend(encode(&[message("C", &[("k", "v")]), message("A", &[])]));
        let decoded = decode_responses(Bytes::from(blob)).unwrap();
        assert_eq!(decoded.len(), 2);
        assert_eq!((decoded[0].0, &decoded[0].1.payload[..]), (2, &b"C"[..]));
        assert_eq!(decoded[0].1.get_metadata("k"), Some("v"));
        assert_eq!((decoded[1].0, &decoded[1].1.payload[..]), (0, &b"A"[..]));
        assert!(decode_responses(Bytes::new()).unwrap().is_empty());
    }

    #[test]
    fn replies_round_trip_with_their_indexes() {
        let blob = encode_replies(vec![
            (3, message("R", &[("k", "v")])),
            (0, message("S", &[])),
        ]);
        let decoded = decode_responses(Bytes::from(blob)).unwrap();
        assert_eq!((decoded[0].0, &decoded[0].1.payload[..]), (3, &b"R"[..]));
        assert_eq!((decoded[1].0, &decoded[1].1.payload[..]), (0, &b"S"[..]));
        assert!(encode_replies(Vec::new()).is_empty());
    }

    #[test]
    fn responses_with_fewer_indexes_than_messages_are_rejected() {
        let mut blob = 1u32.to_le_bytes().to_vec();
        blob.extend_from_slice(&0u32.to_le_bytes());
        blob.extend(encode(&[message("A", &[]), message("B", &[])]));
        assert!(decode_responses(Bytes::from(blob)).is_err());
    }

    /// The capacity is computed, not guessed, so it must land exactly: too small
    /// reallocates on every publish, too large wastes the headroom.
    #[test]
    fn the_reserved_capacity_is_exactly_what_encoding_uses() {
        for sent in [
            vec![message("first", &[("source", "test")]), message("x", &[])],
            vec![message("", &[])],
            vec![message(&"p".repeat(4096), &[("k", &"v".repeat(500))])],
            Vec::new(),
        ] {
            let blob = encode(&sent);
            assert_eq!(blob.len(), blob.capacity(), "for {} messages", sent.len());
        }
    }

    #[test]
    fn the_message_id_survives_the_boundary_and_a_redelivery() {
        let mut sent = message("payload", &[]);
        sent.set_id(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef);
        stamp_id(&mut sent);
        let blob = Bytes::from(encode(std::slice::from_ref(&sent)));

        for _ in 0..2 {
            let mut received = decode(blob.clone()).unwrap().remove(0);
            assert_ne!(received.message_id, sent.message_id);
            restore_id(&mut received);
            assert_eq!(received.message_id, sent.message_id);
        }
    }

    #[test]
    fn a_missing_or_foreign_id_keeps_the_fresh_one() {
        for metadata in [&[][..], &[(MESSAGE_ID_KEY, "not-hex")][..]] {
            let mut received = message("payload", metadata);
            let fresh = received.message_id;
            restore_id(&mut received);
            assert_eq!(received.message_id, fresh);
        }
    }

    #[test]
    fn round_trips_payloads_and_metadata() {
        let sent = vec![
            message("first", &[("source", "test"), ("kafka_key", "k1")]),
            message("second", &[]),
        ];
        let received = decode(Bytes::from(encode(&sent))).unwrap();

        assert_eq!(received.len(), 2);
        assert_eq!(received[0].payload.as_ref(), b"first");
        assert_eq!(received[0].get_metadata("kafka_key"), Some("k1"));
        assert!(received[1].metadata_is_empty());
    }

    /// Payloads are slices of the batch buffer, not copies of it. A regression
    /// here is invisible in behaviour and costs an allocation and a copy of
    /// every payload in every batch.
    #[test]
    fn decoded_payloads_borrow_the_batch_buffer() {
        let blob = Bytes::from(encode(&[
            message("first", &[("source", "test")]),
            message("second", &[]),
        ]));
        let range = blob.as_ptr() as usize..blob.as_ptr() as usize + blob.len();

        for received in decode(blob.clone()).unwrap() {
            assert!(
                range.contains(&(received.payload.as_ptr() as usize)),
                "payload was copied out of the batch buffer"
            );
        }
    }

    #[test]
    fn round_trips_binary_payloads_untouched() {
        let sent = vec![message("", &[])];
        let mut sent = sent;
        sent[0].payload = vec![0u8, 159, 146, 150, 255].into();

        let received = decode(Bytes::from(encode(&sent))).unwrap();
        assert_eq!(received[0].payload.as_ref(), &[0u8, 159, 146, 150, 255]);
    }

    #[test]
    fn an_empty_blob_is_an_empty_batch() {
        assert!(decode(Bytes::new()).unwrap().is_empty());
        assert!(decode(Bytes::from(encode(&[]))).unwrap().is_empty());
    }

    #[test]
    fn truncated_and_overlong_blobs_are_rejected() {
        let blob = encode(&[message("payload", &[("k", "v")])]);
        assert!(decode(Bytes::from(blob[..blob.len() - 3].to_vec())).is_err());

        let mut trailing = blob.clone();
        trailing.push(0);
        assert!(decode(Bytes::from(trailing)).is_err());
    }
}
