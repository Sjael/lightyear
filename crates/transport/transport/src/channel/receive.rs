//! Channel receive state and delivery policies.

use alloc::collections::VecDeque;
use bevy_platform::collections::{HashMap, HashSet};
use bytes::Bytes;
use core::time::Duration;
use lightyear_core::tick::Tick;
use tracing::{trace, warn};

use crate::channel::builder::{ChannelMode, ChannelSettings};
use crate::channel::registry::ChannelKind;
use crate::packet::message::{MessageData, MessageId, ReceiveMessage};

use crate::channel::fragments::{FragmentReceived, FragmentReceiver};

type Result<T> = core::result::Result<T, ChannelReceiveError>;
#[derive(thiserror::Error, Debug)]
pub enum ChannelReceiveError {
    #[error("A message was received without a message ID")]
    MissingMessageId,
    #[error("fragmented message declared an invalid fragment count: {num_fragments}")]
    InvalidFragmentCount { num_fragments: u64 },
    #[error("fragment index {fragment_index} is outside fragment count {num_fragments}")]
    InvalidFragmentIndex {
        fragment_index: u64,
        num_fragments: u64,
    },
    #[error("fragment count changed while reassembling message: expected {expected}, got {actual}")]
    FragmentCountMismatch { expected: usize, actual: usize },
    #[error("fragmented message size overflows the local address space")]
    FragmentedMessageSizeOverflow,
    #[error(
        "fragment compression changed while reassembling message: expected {expected}, got {actual}"
    )]
    FragmentCompressionMismatch {
        expected: &'static str,
        actual: &'static str,
    },
    #[error("fragmented message completed before receiving compression metadata")]
    MissingFragmentCompression,
    #[error("fragment uses unsupported compression: {compression}")]
    UnsupportedFragmentCompression { compression: &'static str },
    #[error("compressed fragment payload could not be decompressed")]
    FragmentDecompressionFailed,
    #[error("decompressed fragment payload size {actual} exceeds configured limit {limit}")]
    FragmentDecompressedPayloadTooLarge { actual: usize, limit: usize },
    #[error("non-final fragment has size {actual}, expected {expected}")]
    InvalidNonFinalFragmentSize { actual: usize, expected: usize },
    #[error("final fragment has size {actual}, maximum {max}")]
    InvalidFinalFragmentSize { actual: usize, max: usize },
}
/// How long an unreliable channel keeps a half-built message after its last fragment arrived.
const DISCARD_AFTER: Duration = Duration::from_millis(3000);

/// How long a reliable channel keeps a half-built message after its last fragment arrived.
///
/// A reliable sender resends every fragment it has no ack for, a round trip or two apart, so
/// a live peer's message goes this long without a fragment only when its sender has stopped
/// sending it. Expiry on a reliable channel is final: the stored fragments were acked and are
/// never sent again, so the channel gives the message up and delivers the ones after it.
const RELIABLE_DISCARD_AFTER: Duration = Duration::from_secs(30);

/// Whether the packet that carried a received message may be acked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PacketAck {
    /// The channel took the message (stored, completed, or dropped for good): ack the packet.
    Ack,
    /// The channel had no room for the fragment: leave the packet unacked, so a reliable
    /// sender resends it.
    Withhold,
}

type ReceivedMessage = (Tick, Bytes);

/// The receiving half of one registered transport channel.
///
/// Fragment reassembly and time bookkeeping are shared by every delivery mode. Only the policy
/// for accepting and exposing completed messages varies through the private state enum.
#[derive(Debug)]
pub struct ChannelReceive {
    channel_kind: ChannelKind,
    fragments: FragmentReceiver,
    current_time: Duration,
    state: RecvState,
}

#[derive(Debug)]
enum RecvState {
    UnreliableUnordered {
        ready: VecDeque<ReceivedMessage>,
    },
    UnreliableSequenced {
        ready: Option<(Tick, Bytes, MessageId)>,
        newest_seen: Option<MessageId>,
        newest_completed: Option<MessageId>,
    },
    ReliableUnordered {
        /// Oldest message ID not yet covered by the contiguous received prefix.
        pending: MessageId,
        /// Completed messages in completion order, as required by unordered delivery.
        ready: VecDeque<(MessageId, Tick, Bytes)>,
        /// Exact IDs completed or given up at or after `pending`, used for duplicate
        /// suppression.
        received: HashSet<MessageId>,
    },
    ReliableOrdered {
        /// Next message ID eligible for delivery.
        pending: MessageId,
        /// Exact completed-message lookup; order is anchored by `pending`, not the map.
        ready: HashMap<MessageId, ReceivedMessage>,
        /// Message IDs at or after `pending` that expired half-built; delivery skips them.
        given_up: HashSet<MessageId>,
    },
    ReliableSequenced {
        ready: Option<(Tick, Bytes, MessageId)>,
        newest_seen: Option<MessageId>,
        newest_completed: Option<MessageId>,
    },
}

impl ChannelReceive {
    pub(crate) fn new(channel_kind: ChannelKind, settings: &ChannelSettings) -> Self {
        let state = match settings.mode {
            ChannelMode::UnorderedUnreliableWithAcks | ChannelMode::UnorderedUnreliable => {
                RecvState::UnreliableUnordered {
                    ready: VecDeque::new(),
                }
            }
            ChannelMode::SequencedUnreliable => RecvState::UnreliableSequenced {
                ready: None,
                newest_seen: None,
                newest_completed: None,
            },
            ChannelMode::UnorderedReliable(_) => RecvState::ReliableUnordered {
                pending: MessageId::default(),
                ready: VecDeque::new(),
                received: HashSet::default(),
            },
            ChannelMode::OrderedReliable(_) => RecvState::ReliableOrdered {
                pending: MessageId::default(),
                ready: HashMap::default(),
                given_up: HashSet::default(),
            },
            ChannelMode::SequencedReliable(_) => RecvState::ReliableSequenced {
                ready: None,
                newest_seen: None,
                newest_completed: None,
            },
        };
        Self {
            channel_kind,
            fragments: FragmentReceiver::new(),
            current_time: Duration::default(),
            state,
        }
    }

    /// The type-level channel key associated with this channel.
    pub fn channel_kind(&self) -> ChannelKind {
        self.channel_kind
    }

    pub(crate) fn set_fragment_size(&mut self, fragment_size: usize) {
        self.fragments.set_fragment_size(fragment_size);
    }

    /// Advance the channel's clock, and expire the half-built messages whose last fragment
    /// arrived too long ago.
    pub(crate) fn update(&mut self, now: Duration) {
        self.current_time = now;
        let discard_after = self.state.discard_after();
        let state = &mut self.state;
        self.fragments
            .expire(now, discard_after, |message_id| state.give_up(message_id));
    }

    pub(crate) fn buffer_recv(&mut self, message: ReceiveMessage) -> Result<PacketAck> {
        let message_id = message.data.message_id();
        if !self.state.prepare_receive(message_id)? {
            return Ok(PacketAck::Ack);
        }

        let completed = match message.data {
            MessageData::Single(single) => Some((message.remote_sent_tick, single.bytes)),
            MessageData::Fragment(fragment) => match self.fragments.receive_fragment(
                fragment,
                message.remote_sent_tick,
                self.current_time,
                message.compression,
            )? {
                FragmentReceived::Complete(tick, bytes) => Some((tick, bytes)),
                FragmentReceived::Stored | FragmentReceived::Dropped => None,
                FragmentReceived::NoRoom => return Ok(PacketAck::Withhold),
            },
        };
        if let Some((tick, bytes)) = completed {
            self.state.push_completed(message_id, tick, bytes);
        }
        Ok(PacketAck::Ack)
    }

    /// Removes and returns the next message accepted by the channel's delivery policy.
    pub fn read_message(&mut self) -> Option<(Tick, Bytes, Option<MessageId>)> {
        self.state.read_message()
    }
}

impl RecvState {
    /// How long a half-built message is kept after its last fragment arrived.
    fn discard_after(&self) -> Duration {
        match self {
            Self::UnreliableUnordered { .. } | Self::UnreliableSequenced { .. } => DISCARD_AFTER,
            Self::ReliableUnordered { .. }
            | Self::ReliableOrdered { .. }
            | Self::ReliableSequenced { .. } => RELIABLE_DISCARD_AFTER,
        }
    }

    /// A half-built message expired and will never complete. A reliable channel that waits for
    /// every message ID in turn marks it done, so the messages after it are still delivered.
    fn give_up(&mut self, message_id: MessageId) {
        match self {
            Self::UnreliableUnordered { .. } | Self::UnreliableSequenced { .. } => {
                trace!(?message_id, "expired a half-built message");
            }
            // A newer message supersedes it; nothing waits for it.
            Self::ReliableSequenced { .. } => {
                warn!(?message_id, "expired a half-built reliable message");
            }
            Self::ReliableUnordered {
                pending, received, ..
            } => {
                warn!(?message_id, "gave up a half-built reliable message");
                if message_id - *pending < 0 || !received.insert(message_id) {
                    return;
                }
                if *pending == message_id {
                    while received.remove(pending) {
                        *pending += 1;
                    }
                }
            }
            Self::ReliableOrdered {
                pending,
                ready,
                given_up,
            } => {
                warn!(?message_id, "gave up a half-built reliable message");
                if message_id - *pending >= 0 && !ready.contains_key(&message_id) {
                    given_up.insert(message_id);
                }
            }
        }
    }

    fn prepare_receive(&mut self, message_id: Option<MessageId>) -> Result<bool> {
        match self {
            Self::UnreliableUnordered { .. } => Ok(true),
            Self::UnreliableSequenced {
                ready, newest_seen, ..
            } => {
                let message_id = message_id.ok_or(ChannelReceiveError::MissingMessageId)?;
                match *newest_seen {
                    Some(newest) if message_id < newest => return Ok(false),
                    Some(newest) if message_id > newest => {
                        *newest_seen = Some(message_id);
                        // A newer sequence invalidates an older completed message even if the
                        // application has not drained it yet.
                        *ready = None;
                    }
                    None => *newest_seen = Some(message_id),
                    Some(_) => {}
                }
                Ok(true)
            }
            Self::ReliableUnordered {
                pending, received, ..
            } => {
                let message_id = message_id.ok_or(ChannelReceiveError::MissingMessageId)?;
                Ok(message_id - *pending >= 0 && !received.contains(&message_id))
            }
            Self::ReliableOrdered {
                pending,
                ready,
                given_up,
            } => {
                let message_id = message_id.ok_or(ChannelReceiveError::MissingMessageId)?;
                Ok(message_id - *pending >= 0
                    && !ready.contains_key(&message_id)
                    && !given_up.contains(&message_id))
            }
            Self::ReliableSequenced {
                ready,
                newest_seen,
                newest_completed,
            } => {
                let message_id = message_id.ok_or(ChannelReceiveError::MissingMessageId)?;
                // `newest_completed` deliberately outlives `ready`: taking a message for
                // application delivery must not make a later reliable retransmission eligible
                // for delivery again.
                if *newest_completed == Some(message_id) {
                    return Ok(false);
                }
                match *newest_seen {
                    Some(newest) if message_id < newest => return Ok(false),
                    Some(newest) if message_id > newest => {
                        *newest_seen = Some(message_id);
                        // Sequenced delivery exposes only the newest completed message.
                        *ready = None;
                    }
                    None => *newest_seen = Some(message_id),
                    Some(_) => {}
                }
                Ok(true)
            }
        }
    }

    fn push_completed(&mut self, message_id: Option<MessageId>, tick: Tick, bytes: Bytes) {
        match self {
            Self::UnreliableUnordered { ready } => ready.push_back((tick, bytes)),
            Self::UnreliableSequenced {
                ready,
                newest_seen,
                newest_completed,
            }
            | Self::ReliableSequenced {
                ready,
                newest_seen,
                newest_completed,
            } => {
                let message_id = message_id.expect("sequenced messages have ids");
                if *newest_completed == Some(message_id)
                    || newest_seen.is_some_and(|newest| message_id < newest)
                {
                    return;
                }
                *newest_completed = Some(message_id);
                *ready = Some((tick, bytes, message_id));
            }
            Self::ReliableUnordered {
                ready, received, ..
            } => {
                let message_id = message_id.expect("reliable messages have ids");
                received.insert(message_id);
                ready.push_back((message_id, tick, bytes));
            }
            Self::ReliableOrdered { ready, .. } => {
                ready.insert(
                    message_id.expect("reliable messages have ids"),
                    (tick, bytes),
                );
            }
        }
    }

    fn read_message(&mut self) -> Option<(Tick, Bytes, Option<MessageId>)> {
        match self {
            Self::UnreliableUnordered { ready } => {
                ready.pop_front().map(|(tick, bytes)| (tick, bytes, None))
            }
            Self::UnreliableSequenced { ready, .. } | Self::ReliableSequenced { ready, .. } => {
                ready
                    .take()
                    .map(|(tick, bytes, id)| (tick, bytes, Some(id)))
            }
            Self::ReliableUnordered {
                pending,
                ready,
                received,
            } => {
                let (message_id, tick, bytes) = ready.pop_front()?;
                if *pending == message_id {
                    while received.remove(pending) {
                        *pending += 1;
                    }
                }
                Some((tick, bytes, Some(message_id)))
            }
            Self::ReliableOrdered {
                pending,
                ready,
                given_up,
            } => {
                while given_up.remove(pending) {
                    *pending += 1;
                }
                let (tick, bytes) = ready.remove(pending)?;
                let message_id = *pending;
                *pending += 1;
                Some((tick, bytes, Some(message_id)))
            }
        }
    }
}

#[cfg(test)]
mod tests;
