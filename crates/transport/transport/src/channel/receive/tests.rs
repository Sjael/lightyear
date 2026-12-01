use super::*;
use crate::channel::builder::ReliableSettings;
use crate::channel::fragments::MAX_HALF_BUILT_MESSAGES;
use crate::packet::compression::CompressionConfig;
use crate::packet::message::{FragmentCompression, FragmentData, FragmentIndex, SingleData};

struct TestChannel;

fn message(id: Option<u16>, tick: u32, bytes: &'static [u8]) -> ReceiveMessage {
    ReceiveMessage {
        data: SingleData::new(id.map(MessageId), Bytes::from_static(bytes)).into(),
        remote_sent_tick: Tick(tick),
        compression: CompressionConfig::DISABLED,
    }
}

fn channel(mode: ChannelMode) -> ChannelReceive {
    ChannelReceive::new(
        ChannelKind::of::<TestChannel>(),
        &ChannelSettings {
            mode,
            ..ChannelSettings::default()
        },
    )
}

#[test]
fn every_channel_mode_constructs_one_channel_receive() {
    for mode in [
        ChannelMode::UnorderedUnreliable,
        ChannelMode::UnorderedUnreliableWithAcks,
        ChannelMode::SequencedUnreliable,
        ChannelMode::UnorderedReliable(ReliableSettings::default()),
        ChannelMode::OrderedReliable(ReliableSettings::default()),
        ChannelMode::SequencedReliable(ReliableSettings::default()),
    ] {
        assert_eq!(
            channel(mode).channel_kind(),
            ChannelKind::of::<TestChannel>()
        );
    }
}

#[test]
fn ordered_reliable_waits_for_the_missing_sequence() {
    let mut channel = channel(ChannelMode::OrderedReliable(ReliableSettings::default()));
    channel.buffer_recv(message(Some(1), 1, b"one")).unwrap();
    assert_eq!(channel.read_message(), None);
    channel.buffer_recv(message(Some(0), 0, b"zero")).unwrap();
    assert_eq!(channel.read_message().unwrap().2, Some(MessageId(0)));
    assert_eq!(channel.read_message().unwrap().2, Some(MessageId(1)));
}

#[test]
fn ordered_reliable_buffers_across_message_id_rollover() {
    let mut channel = channel(ChannelMode::OrderedReliable(ReliableSettings::default()));
    let RecvState::ReliableOrdered { pending, .. } = &mut channel.state else {
        unreachable!()
    };
    *pending = MessageId(u16::MAX);

    channel.buffer_recv(message(Some(0), 0, b"zero")).unwrap();
    assert_eq!(channel.read_message(), None);
    channel
        .buffer_recv(message(Some(u16::MAX), 1, b"max"))
        .unwrap();

    assert_eq!(channel.read_message().unwrap().2, Some(MessageId(u16::MAX)));
    assert_eq!(channel.read_message().unwrap().2, Some(MessageId(0)));
}

#[test]
fn unordered_unreliable_modes_do_not_expose_message_ids() {
    for mode in [
        ChannelMode::UnorderedUnreliable,
        ChannelMode::UnorderedUnreliableWithAcks,
    ] {
        let mut channel = channel(mode);
        channel
            .buffer_recv(message(Some(42), 3, b"payload"))
            .unwrap();
        assert_eq!(channel.read_message().unwrap().2, None);
    }
}

#[test]
fn sequenced_unreliable_rejects_messages_older_than_the_latest_seen() {
    let mut channel = channel(ChannelMode::SequencedUnreliable);
    channel.buffer_recv(message(Some(2), 2, b"newest")).unwrap();
    channel.buffer_recv(message(Some(1), 1, b"stale")).unwrap();
    let received = channel.read_message().unwrap();
    assert_eq!(received.1, Bytes::from_static(b"newest"));
    assert_eq!(received.2, Some(MessageId(2)));
    assert_eq!(channel.read_message(), None);
}

#[test]
fn sequenced_unreliable_replaces_buffered_messages_and_rejects_duplicates() {
    let mut channel = channel(ChannelMode::SequencedUnreliable);
    channel.buffer_recv(message(Some(0), 0, b"zero")).unwrap();
    channel.buffer_recv(message(Some(1), 1, b"one")).unwrap();
    channel.buffer_recv(message(Some(2), 2, b"two")).unwrap();
    channel
        .buffer_recv(message(Some(2), 3, b"duplicate"))
        .unwrap();

    let received = channel.read_message().unwrap();
    assert_eq!(received.1, Bytes::from_static(b"two"));
    assert_eq!(received.2, Some(MessageId(2)));
    assert_eq!(channel.read_message(), None);

    channel
        .buffer_recv(message(Some(2), 4, b"late duplicate"))
        .unwrap();
    assert_eq!(channel.read_message(), None);
}

#[test]
fn unordered_reliable_advances_across_messages_received_out_of_order() {
    let mut channel = channel(ChannelMode::UnorderedReliable(ReliableSettings::default()));
    channel.buffer_recv(message(Some(1), 1, b"one")).unwrap();
    assert_eq!(channel.read_message().unwrap().2, Some(MessageId(1)));
    channel.buffer_recv(message(Some(0), 0, b"zero")).unwrap();
    assert_eq!(channel.read_message().unwrap().2, Some(MessageId(0)));
    channel
        .buffer_recv(message(Some(1), 2, b"duplicate"))
        .unwrap();
    assert_eq!(channel.read_message(), None);
}

#[test]
fn unordered_reliable_advances_and_deduplicates_across_message_id_rollover() {
    let mut channel = channel(ChannelMode::UnorderedReliable(ReliableSettings::default()));
    let RecvState::ReliableUnordered { pending, .. } = &mut channel.state else {
        unreachable!()
    };
    *pending = MessageId(u16::MAX);

    channel.buffer_recv(message(Some(0), 0, b"zero")).unwrap();
    channel
        .buffer_recv(message(Some(u16::MAX), 1, b"max"))
        .unwrap();

    assert_eq!(channel.read_message().unwrap().2, Some(MessageId(0)));
    assert_eq!(channel.read_message().unwrap().2, Some(MessageId(u16::MAX)));
    let RecvState::ReliableUnordered { pending, .. } = &channel.state else {
        unreachable!()
    };
    assert_eq!(*pending, MessageId(1));

    channel
        .buffer_recv(message(Some(u16::MAX), 2, b"duplicate max"))
        .unwrap();
    channel
        .buffer_recv(message(Some(0), 3, b"duplicate zero"))
        .unwrap();
    assert_eq!(channel.read_message(), None);
}

#[test]
fn sequenced_reliable_exposes_only_the_newest_buffered_message() {
    let mut channel = channel(ChannelMode::SequencedReliable(ReliableSettings::default()));
    channel.buffer_recv(message(Some(0), 0, b"zero")).unwrap();
    channel.buffer_recv(message(Some(1), 1, b"one")).unwrap();
    let received = channel.read_message().unwrap();
    assert_eq!(received.1, Bytes::from_static(b"one"));
    assert_eq!(received.2, Some(MessageId(1)));
    assert_eq!(channel.read_message(), None);
}

#[test]
fn sequenced_reliable_does_not_redeliver_after_drain() {
    let mut channel = channel(ChannelMode::SequencedReliable(ReliableSettings::default()));
    channel.buffer_recv(message(Some(1), 1, b"one")).unwrap();
    assert_eq!(channel.read_message().unwrap().2, Some(MessageId(1)));

    channel
        .buffer_recv(message(Some(1), 2, b"duplicate"))
        .unwrap();
    assert_eq!(channel.read_message(), None);
}

#[test]
fn sequenced_reliable_accepts_the_newest_message_across_message_id_rollover() {
    let mut channel = channel(ChannelMode::SequencedReliable(ReliableSettings::default()));
    let RecvState::ReliableSequenced {
        newest_seen,
        newest_completed,
        ..
    } = &mut channel.state
    else {
        unreachable!()
    };
    *newest_seen = Some(MessageId(u16::MAX));
    *newest_completed = Some(MessageId(u16::MAX));

    channel
        .buffer_recv(message(Some(0), 1, b"after wrap"))
        .unwrap();

    let received = channel.read_message().unwrap();
    assert_eq!(received.1, Bytes::from_static(b"after wrap"));
    assert_eq!(received.2, Some(MessageId(0)));
}

const FRAGMENT_BYTES: usize = 4;

/// One of the two fragments of message `id`, at a fragment size of [`FRAGMENT_BYTES`].
fn fragment(id: u16, index: u64) -> ReceiveMessage {
    let bytes: &'static [u8] = if index == 0 { &[0; FRAGMENT_BYTES] } else { &[1] };
    ReceiveMessage {
        data: FragmentData {
            message_id: MessageId(id),
            fragment_id: FragmentIndex(index),
            num_fragments: FragmentIndex(2),
            compression: Some(FragmentCompression::None),
            bytes: Bytes::from_static(bytes),
        }
        .into(),
        remote_sent_tick: Tick(0),
        compression: CompressionConfig::DISABLED,
    }
}

fn fragmenting_channel(mode: ChannelMode) -> ChannelReceive {
    let mut channel = channel(mode);
    channel.set_fragment_size(FRAGMENT_BYTES);
    channel
}

fn all_modes() -> [ChannelMode; 6] {
    [
        ChannelMode::UnorderedUnreliable,
        ChannelMode::UnorderedUnreliableWithAcks,
        ChannelMode::SequencedUnreliable,
        ChannelMode::UnorderedReliable(ReliableSettings::default()),
        ChannelMode::OrderedReliable(ReliableSettings::default()),
        ChannelMode::SequencedReliable(ReliableSettings::default()),
    ]
}

#[test]
fn half_built_messages_expire_on_every_channel_mode() {
    for mode in all_modes() {
        let reliable = matches!(
            mode,
            ChannelMode::UnorderedReliable(_)
                | ChannelMode::OrderedReliable(_)
                | ChannelMode::SequencedReliable(_)
        );
        let mut channel = fragmenting_channel(mode);
        let discard_after = channel.state.discard_after();
        assert_eq!(
            discard_after,
            if reliable {
                RELIABLE_DISCARD_AFTER
            } else {
                DISCARD_AFTER
            }
        );

        let start = Duration::from_secs(1);
        channel.update(start);
        assert_eq!(channel.buffer_recv(fragment(0, 0)).unwrap(), PacketAck::Ack);
        assert_eq!(channel.fragments.half_built(), 1);

        channel.update(start + discard_after);
        assert_eq!(channel.fragments.half_built(), 1, "{mode:?} expired early");
        channel.update(start + discard_after + Duration::from_millis(1));
        assert_eq!(channel.fragments.half_built(), 0, "{mode:?} kept it");
    }
}

#[test]
fn ordered_reliable_delivers_the_messages_after_an_expired_one() {
    let mut channel =
        fragmenting_channel(ChannelMode::OrderedReliable(ReliableSettings::default()));
    channel.buffer_recv(fragment(0, 0)).unwrap();
    channel.buffer_recv(message(Some(1), 1, b"one")).unwrap();
    assert_eq!(channel.read_message(), None);

    channel.update(RELIABLE_DISCARD_AFTER + Duration::from_millis(1));
    assert_eq!(channel.read_message().unwrap().2, Some(MessageId(1)));

    // A late fragment of the message given up starts nothing.
    channel.buffer_recv(fragment(0, 1)).unwrap();
    assert_eq!(channel.fragments.half_built(), 0);
    assert_eq!(channel.read_message(), None);
}

#[test]
fn unordered_reliable_moves_past_an_expired_message() {
    let mut channel =
        fragmenting_channel(ChannelMode::UnorderedReliable(ReliableSettings::default()));
    channel.buffer_recv(fragment(0, 0)).unwrap();
    channel.update(RELIABLE_DISCARD_AFTER + Duration::from_millis(1));
    let RecvState::ReliableUnordered { pending, .. } = &channel.state else {
        unreachable!()
    };
    assert_eq!(*pending, MessageId(1));

    channel.buffer_recv(fragment(0, 1)).unwrap();
    assert_eq!(channel.fragments.half_built(), 0);
    assert_eq!(channel.read_message(), None);
}

#[test]
fn a_full_reliable_channel_withholds_the_ack_and_takes_the_fragment_once_room_frees() {
    let mut channel =
        fragmenting_channel(ChannelMode::OrderedReliable(ReliableSettings::default()));
    let one_more = MAX_HALF_BUILT_MESSAGES as u16;
    for id in 0..one_more {
        assert_eq!(channel.buffer_recv(fragment(id, 0)).unwrap(), PacketAck::Ack);
    }
    assert_eq!(
        channel.buffer_recv(fragment(one_more, 0)).unwrap(),
        PacketAck::Withhold
    );
    assert_eq!(channel.fragments.half_built(), MAX_HALF_BUILT_MESSAGES);

    // Completing a message frees its room.
    assert_eq!(channel.buffer_recv(fragment(0, 1)).unwrap(), PacketAck::Ack);
    assert_eq!(channel.read_message().unwrap().2, Some(MessageId(0)));

    // The sender resends the unacked fragment, and the message completes.
    assert_eq!(
        channel.buffer_recv(fragment(one_more, 0)).unwrap(),
        PacketAck::Ack
    );
    assert_eq!(
        channel.buffer_recv(fragment(one_more, 1)).unwrap(),
        PacketAck::Ack
    );
    for id in 1..one_more {
        channel.buffer_recv(fragment(id, 1)).unwrap();
    }
    for id in 1..=one_more {
        assert_eq!(channel.read_message().unwrap().2, Some(MessageId(id)));
    }
    assert_eq!(channel.fragments.half_built(), 0);
}
