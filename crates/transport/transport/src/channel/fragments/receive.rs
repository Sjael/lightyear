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

/// `FragmentReceiver` is used to reconstruct fragmented messages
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

    /// The most fragments a message may claim at the current fragment size.
    fn max_fragments(&self) -> usize {
        MAX_FRAGMENTED_MESSAGE_BYTES.div_ceil(self.fragment_size.max(1))
    }

    /// Discard all messages for which the latest fragment was received before the cleanup time
    /// (i.e. we probably lost some fragments and we will never complete the message)
    ///
    /// If we don't keep track of the last received time, we will never clean up the messages.
    pub fn cleanup(&mut self, cleanup_time: Duration) {
        self.fragment_messages.retain(|_, c| {
            c.last_received
                .map(|t| t > cleanup_time)
                .unwrap_or_else(|| true)
        })
    }

    /// Receive a fragment of a FragmentData message.
    ///
    /// When we complete the final message by aggregating all fragments, we will return the
    /// `remote_sent_tick` associated with the first fragment received.
    pub fn receive_fragment(
        &mut self,
        fragment: FragmentData,
        remote_sent_tick: Tick,
        current_time: Option<Duration>,
        compression: CompressionConfig,
    ) -> Result<Option<(Tick, Bytes)>> {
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
                return Ok(None);
            }
        };
        let fragment_index = usize::try_from(fragment_index)
            .map_err(|_| ChannelReceiveError::FragmentedMessageSizeOverflow)?;

        let message_id = fragment.message_id;
        let fragment_compression = fragment.compression;
        let fragment_size = self.fragment_size;
        let fragment_message = self
            .fragment_messages
            .entry(message_id)
            .or_insert_with(|| {
                FragmentConstructor::new(remote_sent_tick, num_fragments, fragment_size)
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
                .map(|payload| Some((tick, payload)));
        }

        Ok(None)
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
    last_received: Option<Duration>,
}

impl FragmentConstructor {
    pub fn new(tick: Tick, num_fragments: usize, fragment_size: usize) -> Self {
        Self {
            num_fragments,
            fragment_size,
            pieces: Vec::new(),
            tick,
            compression: None,
            last_received: None,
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
        received_time: Option<Duration>,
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
mod tests {
    use crate::channel::fragments::FragmentSender;
    #[cfg(feature = "compression_lz4")]
    use crate::packet::compression::CompressionScratch;
    use crate::packet::message::FragmentIndex;
    use alloc::vec;

    use super::*;

    fn fragment(index: u64, count: u64) -> FragmentData {
        FragmentData {
            message_id: MessageId(9),
            fragment_id: FragmentIndex(index),
            num_fragments: FragmentIndex(count),
            compression: Some(FragmentCompression::None),
            bytes: Bytes::from_static(&[1]),
        }
    }

    #[test]
    fn oversized_fragment_count_is_dropped_before_anything_is_stored() -> Result<()> {
        let mut receiver = FragmentReceiver::new();
        let claimed = 1_000_000_000;
        assert_eq!(
            receiver.receive_fragment(
                fragment(claimed - 1, claimed),
                Tick(0),
                None,
                CompressionConfig::DISABLED,
            )?,
            None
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
                None,
                CompressionConfig::DISABLED,
            )?,
            None
        );
        assert_eq!(receiver.fragment_messages.len(), 1);
        Ok(())
    }

    #[test]
    fn fragment_index_outside_count_and_changed_count_are_refused() {
        let mut receiver = FragmentReceiver::new();
        assert!(matches!(
            receiver.receive_fragment(fragment(3, 3), Tick(0), None, CompressionConfig::DISABLED),
            Err(ChannelReceiveError::InvalidFragmentIndex { .. })
        ));
        receiver
            .receive_fragment(fragment(2, 3), Tick(0), None, CompressionConfig::DISABLED)
            .unwrap();
        assert!(matches!(
            receiver.receive_fragment(fragment(3, 4), Tick(0), None, CompressionConfig::DISABLED),
            Err(ChannelReceiveError::FragmentCountMismatch { .. })
        ));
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
                None,
                CompressionConfig::DISABLED
            )?,
            None
        );
        assert_eq!(
            receiver.receive_fragment(
                fragments[0].clone(),
                Tick(0),
                None,
                CompressionConfig::DISABLED
            )?,
            Some((Tick(1), message_bytes.clone()))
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
                None,
                CompressionConfig::DISABLED,
            )?,
            None
        );
        assert_eq!(
            receiver.receive_fragment(
                fragments[0].clone(),
                Tick(0),
                None,
                CompressionConfig::DISABLED,
            )?,
            None
        );
        assert_eq!(
            receiver.receive_fragment(
                fragments[1].clone(),
                Tick(1),
                None,
                CompressionConfig::DISABLED,
            )?,
            Some((Tick(2), message_bytes))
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

        let mut result = None;
        for (index, fragment) in fragments.into_iter().enumerate() {
            result = receiver.receive_fragment(fragment, Tick(index as u32), None, compression)?;
        }

        assert_eq!(result, Some((Tick(0), message_bytes)));
        Ok(())
    }
}
