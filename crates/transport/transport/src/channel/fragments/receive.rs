//! Fragment validation, reassembly, and decompression for channel receives.

use alloc::vec::Vec;
use bevy_platform::collections::HashMap;

use crate::channel::receive::ChannelReceiveError;

type Result<T> = core::result::Result<T, ChannelReceiveError>;
#[cfg(feature = "compression_lz4")]
use crate::packet::compression::CompressionAlgorithm;
use crate::packet::compression::{CompressionConfig, decompress_payload};
use crate::packet::error::PacketError;
use crate::packet::message::{FragmentCompression, FragmentData, MessageId};
use crate::packet::packet::FRAGMENT_SIZE;
use bytes::Bytes;
use core::time::Duration;
use lightyear_core::tick::Tick;
use tracing::{trace, warn};

/// The largest message, in bytes, that the receiver reassembles from fragments.
///
/// The first fragment the peer sends claims how many fragments the message has, and nothing
/// stops a hostile peer from claiming billions. A message claiming more than this many bytes
/// worth of fragments (rounded up to whole fragments of the receiver's fragment size) is dropped
/// before anything is stored for it.
///
/// 1 MiB is 902 fragments at the default 1200-byte MTU. It sits well above the 64 KiB the
/// client-to-server traffic needs because bevy_replicon sends every spawn and insertion of one
/// tick to a client as a single message, so a client that joins mid-match receives the whole
/// visible world at once; a refused message on a reliable channel is never resent.
pub(crate) const MAX_FRAGMENTED_MESSAGE_BYTES: usize = 1 << 20;

/// The most half-built messages one channel holds at once: messages with some fragments in and
/// some still missing.
///
/// Without it a hostile peer could start up to 65,536 messages per channel (every message id),
/// each up to [`MAX_FRAGMENTED_MESSAGE_BYTES`]. A fragment that would start one more is
/// dropped, and the packet that carried it is not acked, so a reliable sender resends it.
///
/// Normal play stays far below it. Replication sends a channel at most one message per tick
/// (64 a second at 64 Hz), and the fragments of one message are sent together, so a message is
/// half-built only between their arrivals. It lingers when a fragment is lost: on a reliable
/// channel until the resend arrives a round trip or two later, on an unreliable one until it
/// expires. Reaching 64 takes every message for a second losing a fragment on a reliable
/// channel, or one message in three for three seconds on an unreliable one.
pub(crate) const MAX_HALF_BUILT_MESSAGES: usize = 64;

/// What the receiver did with one fragment.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FragmentReceived {
    /// The fragment completed its message: the tick of the first fragment that arrived, and
    /// the whole payload.
    Complete(Tick, Bytes),
    /// The fragment was stored, and its message still misses fragments.
    Stored,
    /// The fragment was dropped for good: its message claims more fragments than
    /// [`MAX_FRAGMENTED_MESSAGE_BYTES`] allows.
    Dropped,
    /// The channel already holds [`MAX_HALF_BUILT_MESSAGES`] half-built messages, and this
    /// fragment would start another. Nothing was stored; the same fragment arriving again once
    /// a message completes or expires is stored as usual.
    NoRoom,
}

/// `FragmentReceiver` is used to reconstruct fragmented messages
///
/// It holds at most [`MAX_HALF_BUILT_MESSAGES`] half-built messages, and [`Self::expire`]
/// drops each one a set time after its last fragment arrived.
#[derive(Debug)]
pub struct FragmentReceiver {
    fragment_messages: HashMap<MessageId, FragmentConstructor>,
    fragment_size: usize,
}

impl FragmentReceiver {
    pub fn new() -> Self {
        Self {
            fragment_messages: HashMap::default(),
            fragment_size: FRAGMENT_SIZE,
        }
    }

    pub(crate) fn set_fragment_size(&mut self, fragment_size: usize) {
        debug_assert!(fragment_size > 0);
        self.fragment_size = fragment_size;
    }

    /// How many half-built messages the receiver holds.
    #[cfg(test)]
    pub(crate) fn half_built(&self) -> usize {
        self.fragment_messages.len()
    }

    /// The most fragments a message may claim at the current fragment size.
    fn max_fragments(&self) -> usize {
        MAX_FRAGMENTED_MESSAGE_BYTES.div_ceil(self.fragment_size.max(1))
    }

    /// Drop every half-built message whose last fragment arrived more than `discard_after`
    /// before `now`: its missing fragments are probably lost. Calls `on_expired` with each
    /// dropped message's id.
    pub(crate) fn expire(
        &mut self,
        now: Duration,
        discard_after: Duration,
        mut on_expired: impl FnMut(MessageId),
    ) {
        if self.fragment_messages.is_empty() {
            return;
        }
        self.fragment_messages.retain(|message_id, constructor| {
            let keep = now.saturating_sub(constructor.last_received) <= discard_after;
            if !keep {
                on_expired(*message_id);
            }
            keep
        });
    }

    /// Receive a fragment of a FragmentData message, which arrived at `current_time`.
    ///
    /// When we complete the final message by aggregating all fragments, we will return the
    /// `remote_sent_tick` associated with the first fragment received.
    pub(crate) fn receive_fragment(
        &mut self,
        fragment: FragmentData,
        remote_sent_tick: Tick,
        current_time: Duration,
        compression: CompressionConfig,
    ) -> Result<FragmentReceived> {
        let num_fragments = fragment.num_fragments.0;
        let fragment_index = fragment.fragment_id.0;
        if num_fragments == 0 {
            return Err(ChannelReceiveError::InvalidFragmentCount { num_fragments });
        }
        if fragment_index >= num_fragments {
            return Err(ChannelReceiveError::InvalidFragmentIndex {
                fragment_index,
                num_fragments,
            });
        }
        // The count comes from the peer: refuse an oversized claim before anything is stored.
        let max_fragments = self.max_fragments();
        let num_fragments = match usize::try_from(num_fragments) {
            Ok(num_fragments) if num_fragments <= max_fragments => num_fragments,
            _ => {
                warn!(
                    "dropped a fragment of message {:?} claiming {num_fragments} fragments, over the limit of {max_fragments} ({MAX_FRAGMENTED_MESSAGE_BYTES} bytes)",
                    fragment.message_id
                );
                return Ok(FragmentReceived::Dropped);
            }
        };
        let fragment_index = usize::try_from(fragment_index)
            .map_err(|_| ChannelReceiveError::FragmentedMessageSizeOverflow)?;

        let message_id = fragment.message_id;
        if self.fragment_messages.len() >= MAX_HALF_BUILT_MESSAGES
            && !self.fragment_messages.contains_key(&message_id)
        {
            warn!(
                "dropped a fragment of message {message_id:?}: the channel already holds {MAX_HALF_BUILT_MESSAGES} half-built messages"
            );
            return Ok(FragmentReceived::NoRoom);
        }
        let fragment_compression = fragment.compression;
        let fragment_size = self.fragment_size;
        let fragment_message = self
            .fragment_messages
            .entry(message_id)
            .or_insert_with(|| {
                FragmentConstructor::new(
                    remote_sent_tick,
                    num_fragments,
                    fragment_size,
                    current_time,
                )
            });
        if fragment_message.num_fragments != num_fragments {
            return Err(ChannelReceiveError::FragmentCountMismatch {
                expected: fragment_message.num_fragments,
                actual: num_fragments,
            });
        }
        if let Some(fragment_compression) = fragment_compression {
            fragment_message.set_compression(fragment_compression)?;
        } else if fragment_index == 0 {
            return Err(ChannelReceiveError::MissingFragmentCompression);
        }

        // completed the fragmented message!
        if let Some(payload) = fragment_message.receive_fragment(
            fragment_index,
            fragment.bytes.as_ref(),
            current_time,
        )? {
            let fragment_compression = fragment_message
                .compression
                .ok_or(ChannelReceiveError::MissingFragmentCompression)?;
            self.fragment_messages.remove(&message_id);
            let (tick, payload) = payload;
            return decompress_fragment_payload(fragment_compression, payload, compression)
                .map(|payload| FragmentReceived::Complete(tick, payload));
        }

        Ok(FragmentReceived::Stored)
    }
}

#[derive(Debug, Clone)]
/// Data structure to reconstruct a single fragmented message from individual fragments
///
/// Memory follows the fragments that arrive, never the count the peer claims: each fragment is
/// copied in as it comes, and the message is joined into one buffer only once every fragment is
/// in.
pub struct FragmentConstructor {
    num_fragments: usize,
    fragment_size: usize,
    /// The fragments received so far, sorted by index, each index once.
    pieces: Vec<(usize, Bytes)>,

    tick: Tick,
    compression: Option<FragmentCompression>,
    /// When the latest fragment arrived; set when the message is started, so every half-built
    /// message can expire.
    last_received: Duration,
}

impl FragmentConstructor {
    pub fn new(
        tick: Tick,
        num_fragments: usize,
        fragment_size: usize,
        started_at: Duration,
    ) -> Self {
        Self {
            num_fragments,
            fragment_size,
            pieces: Vec::new(),
            tick,
            compression: None,
            last_received: started_at,
        }
    }

    pub fn set_compression(&mut self, compression: FragmentCompression) -> Result<()> {
        if let Some(expected) = self.compression {
            if expected != compression {
                return Err(ChannelReceiveError::FragmentCompressionMismatch {
                    expected: expected.as_str(),
                    actual: compression.as_str(),
                });
            }
        } else {
            self.compression = Some(compression);
        }
        Ok(())
    }

    pub fn receive_fragment(
        &mut self,
        fragment_index: usize,
        bytes: &[u8],
        received_time: Duration,
    ) -> Result<Option<(Tick, Bytes)>> {
        self.last_received = received_time;

        let is_last_fragment = fragment_index == self.num_fragments - 1;

        if !is_last_fragment && bytes.len() != self.fragment_size {
            return Err(ChannelReceiveError::InvalidNonFinalFragmentSize {
                actual: bytes.len(),
                expected: self.fragment_size,
            });
        }
        if is_last_fragment && bytes.len() > self.fragment_size {
            return Err(ChannelReceiveError::InvalidFinalFragmentSize {
                actual: bytes.len(),
                max: self.fragment_size,
            });
        }

        // A copy, so a stored fragment never holds the packet's receive buffer alive.
        if let Err(position) = self
            .pieces
            .binary_search_by_key(&fragment_index, |(index, _)| *index)
        {
            self.pieces
                .insert(position, (fragment_index, Bytes::copy_from_slice(bytes)));
        }

        if self.pieces.len() == self.num_fragments {
            trace!("Received all fragments!");
            let mut pieces = core::mem::take(&mut self.pieces);
            if pieces.len() == 1 {
                let (_, payload) = pieces.remove(0);
                return Ok(Some((self.tick, payload)));
            }
            let len = pieces.iter().map(|(_, piece)| piece.len()).sum();
            let mut payload = Vec::with_capacity(len);
            for (_, piece) in &pieces {
                payload.extend_from_slice(piece);
            }
            return Ok(Some((self.tick, payload.into())));
        }

        Ok(None)
    }
}

fn decompress_fragment_payload(
    compression: FragmentCompression,
    payload: Bytes,
    config: CompressionConfig,
) -> Result<Bytes> {
    match compression {
        FragmentCompression::None => Ok(payload),
        FragmentCompression::Lz4 => {
            let config = config_for_fragment_compression(compression, config)?;
            decompress_payload(payload.as_ref(), config)
                .map(Bytes::from)
                .map_err(map_fragment_decompression_error)
        }
    }
}

fn config_for_fragment_compression(
    compression: FragmentCompression,
    config: CompressionConfig,
) -> Result<CompressionConfig> {
    match compression {
        FragmentCompression::None => Ok(config),
        FragmentCompression::Lz4 => {
            #[cfg(feature = "compression_lz4")]
            {
                if config.algorithm == Some(CompressionAlgorithm::Lz4) {
                    Ok(config)
                } else {
                    Err(ChannelReceiveError::UnsupportedFragmentCompression {
                        compression: compression.as_str(),
                    })
                }
            }
            #[cfg(not(feature = "compression_lz4"))]
            {
                Err(ChannelReceiveError::UnsupportedFragmentCompression {
                    compression: compression.as_str(),
                })
            }
        }
    }
}

fn map_fragment_decompression_error(error: PacketError) -> ChannelReceiveError {
    match error {
        PacketError::UnsupportedCompression => {
            ChannelReceiveError::UnsupportedFragmentCompression {
                compression: FragmentCompression::Lz4.as_str(),
            }
        }
        PacketError::DecompressionFailed => ChannelReceiveError::FragmentDecompressionFailed,
        PacketError::DecompressedPayloadTooLarge { actual, limit } => {
            ChannelReceiveError::FragmentDecompressedPayloadTooLarge { actual, limit }
        }
        _ => ChannelReceiveError::FragmentDecompressionFailed,
    }
}

#[cfg(test)]
mod tests;
