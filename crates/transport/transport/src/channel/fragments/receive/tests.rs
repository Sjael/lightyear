use crate::channel::fragments::FragmentSender;
#[cfg(feature = "compression_lz4")]
use crate::packet::compression::CompressionScratch;
use crate::packet::message::FragmentIndex;
use alloc::vec;

use super::*;

const NOW: Duration = Duration::ZERO;

fn fragment_of(message_id: u16, index: u64, count: u64) -> FragmentData {
    FragmentData {
        message_id: MessageId(message_id),
        fragment_id: FragmentIndex(index),
        num_fragments: FragmentIndex(count),
        compression: Some(FragmentCompression::None),
        bytes: Bytes::from_static(&[1]),
    }
}

fn fragment(index: u64, count: u64) -> FragmentData {
    fragment_of(9, index, count)
}

#[test]
fn oversized_fragment_count_is_dropped_before_anything_is_stored() -> Result<()> {
    let mut receiver = FragmentReceiver::new();
    let claimed = 1_000_000_000;
    assert_eq!(
        receiver.receive_fragment(
            fragment(claimed - 1, claimed),
            Tick(0),
            NOW,
            CompressionConfig::DISABLED,
        )?,
        FragmentReceived::Dropped
    );
    assert!(receiver.fragment_messages.is_empty());
    Ok(())
}

#[test]
fn fragment_count_at_the_limit_is_kept() -> Result<()> {
    let mut receiver = FragmentReceiver::new();
    let max = receiver.max_fragments() as u64;
    assert_eq!(
        receiver.receive_fragment(
            fragment(max - 1, max),
            Tick(0),
            NOW,
            CompressionConfig::DISABLED,
        )?,
        FragmentReceived::Stored
    );
    assert_eq!(receiver.fragment_messages.len(), 1);
    Ok(())
}

#[test]
fn fragment_index_outside_count_and_changed_count_are_refused() {
    let mut receiver = FragmentReceiver::new();
    assert!(matches!(
        receiver.receive_fragment(fragment(3, 3), Tick(0), NOW, CompressionConfig::DISABLED),
        Err(ChannelReceiveError::InvalidFragmentIndex { .. })
    ));
    receiver
        .receive_fragment(fragment(2, 3), Tick(0), NOW, CompressionConfig::DISABLED)
        .unwrap();
    assert!(matches!(
        receiver.receive_fragment(fragment(3, 4), Tick(0), NOW, CompressionConfig::DISABLED),
        Err(ChannelReceiveError::FragmentCountMismatch { .. })
    ));
}

#[test]
fn a_fragment_that_would_start_one_message_too_many_is_refused() -> Result<()> {
    let mut receiver = FragmentReceiver::new();
    receiver.set_fragment_size(1);
    for message_id in 0..MAX_HALF_BUILT_MESSAGES as u16 {
        assert_eq!(
            receiver.receive_fragment(
                fragment_of(message_id, 1, 2),
                Tick(0),
                NOW,
                CompressionConfig::DISABLED,
            )?,
            FragmentReceived::Stored
        );
    }
    let one_more = MAX_HALF_BUILT_MESSAGES as u16;
    assert_eq!(
        receiver.receive_fragment(
            fragment_of(one_more, 1, 2),
            Tick(0),
            NOW,
            CompressionConfig::DISABLED,
        )?,
        FragmentReceived::NoRoom
    );
    assert_eq!(receiver.half_built(), MAX_HALF_BUILT_MESSAGES);

    // A message already started still takes its fragments while the receiver is full, and
    // completing it frees its room.
    assert_eq!(
        receiver.receive_fragment(
            fragment_of(0, 0, 2),
            Tick(0),
            NOW,
            CompressionConfig::DISABLED,
        )?,
        FragmentReceived::Complete(Tick(0), Bytes::from_static(&[1, 1]))
    );
    assert_eq!(receiver.half_built(), MAX_HALF_BUILT_MESSAGES - 1);

    // The refused fragment, sent again, now gets in.
    assert_eq!(
        receiver.receive_fragment(
            fragment_of(one_more, 1, 2),
            Tick(0),
            NOW,
            CompressionConfig::DISABLED,
        )?,
        FragmentReceived::Stored
    );
    assert_eq!(receiver.half_built(), MAX_HALF_BUILT_MESSAGES);
    Ok(())
}

#[test]
fn half_built_messages_expire_a_set_time_after_their_last_fragment() -> Result<()> {
    let discard_after = Duration::from_secs(3);
    let mut receiver = FragmentReceiver::new();
    receiver.set_fragment_size(1);
    receiver.receive_fragment(
        fragment_of(1, 0, 3),
        Tick(0),
        Duration::from_secs(1),
        CompressionConfig::DISABLED,
    )?;
    receiver.receive_fragment(
        fragment_of(2, 0, 3),
        Tick(0),
        Duration::from_secs(1),
        CompressionConfig::DISABLED,
    )?;
    // A later fragment of message 2 restarts its clock.
    receiver.receive_fragment(
        fragment_of(2, 2, 3),
        Tick(0),
        Duration::from_secs(3),
        CompressionConfig::DISABLED,
    )?;

    let mut expired = vec![];
    receiver.expire(Duration::from_secs(4), discard_after, |id| expired.push(id));
    assert!(expired.is_empty());
    assert_eq!(receiver.half_built(), 2);

    receiver.expire(Duration::from_secs(5), discard_after, |id| expired.push(id));
    assert_eq!(expired, vec![MessageId(1)]);
    assert_eq!(receiver.half_built(), 1);

    receiver.expire(Duration::from_secs(7), discard_after, |id| expired.push(id));
    assert_eq!(expired, vec![MessageId(1), MessageId(2)]);
    assert_eq!(receiver.half_built(), 0);
    Ok(())
}

#[test]
fn test_receiver() -> Result<()> {
    let mut receiver = FragmentReceiver::new();
    let num_bytes = (FRAGMENT_SIZE as f32 * 1.5) as usize;
    let message_bytes = Bytes::from(vec![1u8; num_bytes]);
    let fragments = FragmentSender::new().build_fragments(MessageId(0), message_bytes.clone());

    assert_eq!(
        receiver.receive_fragment(
            fragments[1].clone(),
            Tick(1),
            NOW,
            CompressionConfig::DISABLED
        )?,
        FragmentReceived::Stored
    );
    assert_eq!(
        receiver.receive_fragment(
            fragments[0].clone(),
            Tick(0),
            NOW,
            CompressionConfig::DISABLED
        )?,
        FragmentReceived::Complete(Tick(1), message_bytes.clone())
    );
    Ok(())
}

#[test]
fn reassembles_out_of_order_fragments_with_non_default_size() -> Result<()> {
    let mut sender = FragmentSender::new();
    sender.set_fragment_size(37);
    let message_bytes = Bytes::from(vec![3u8; 100]);
    let fragments = sender.build_fragments(MessageId(4), message_bytes.clone());
    let mut receiver = FragmentReceiver::new();
    receiver.set_fragment_size(37);

    assert_eq!(fragments.len(), 3);
    assert_eq!(
        receiver.receive_fragment(
            fragments[2].clone(),
            Tick(2),
            NOW,
            CompressionConfig::DISABLED,
        )?,
        FragmentReceived::Stored
    );
    assert_eq!(
        receiver.receive_fragment(
            fragments[0].clone(),
            Tick(0),
            NOW,
            CompressionConfig::DISABLED,
        )?,
        FragmentReceived::Stored
    );
    assert_eq!(
        receiver.receive_fragment(
            fragments[1].clone(),
            Tick(1),
            NOW,
            CompressionConfig::DISABLED,
        )?,
        FragmentReceived::Complete(Tick(2), message_bytes)
    );
    Ok(())
}

#[cfg(feature = "compression_lz4")]
#[test]
fn compressed_fragments_are_decompressed_after_reassembly() -> Result<()> {
    let compression = CompressionConfig {
        min_payload_size: 0,
        max_decompressed_payload_size: FRAGMENT_SIZE * 4,
        ..CompressionConfig::LZ4
    };
    let mut receiver = FragmentReceiver::new();
    let message_bytes = Bytes::from(vec![7u8; FRAGMENT_SIZE * 3]);
    let fragments = FragmentSender::new().build_fragments_for_message(
        MessageId(1),
        message_bytes.clone(),
        compression,
        &mut CompressionScratch::default(),
    );

    assert!(fragments.len() < 3);
    assert_eq!(fragments[0].compression, Some(FragmentCompression::Lz4));
    assert!(
        fragments
            .iter()
            .skip(1)
            .all(|fragment| fragment.compression.is_none())
    );

    let mut result = FragmentReceived::Stored;
    for (index, fragment) in fragments.into_iter().enumerate() {
        result = receiver.receive_fragment(fragment, Tick(index as u32), NOW, compression)?;
    }

    assert_eq!(result, FragmentReceived::Complete(Tick(0), message_bytes));
    Ok(())
}
