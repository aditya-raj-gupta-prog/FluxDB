//! On-disk layout of a single WAL frame. All byte-level encoding and
//! decoding is confined to this file; the rest of the crate only sees
//! [`LogRecord`] values.
//!
//! Frame layout (little-endian):
//!
//! ```text
//! [body_len: u32][ body ][crc32(body): u32]
//! body = [lsn: u64][txn_id: u64][op: u8][page_id: u32]
//!        [before_len: u32][after_len: u32][before bytes][after bytes]
//! ```
//!
//! The length prefix plus trailing CRC lets recovery distinguish a frame
//! that was only partially flushed when the process died (a torn tail)
//! from a fully durable one.

use super::error::WalError;
use crate::storage::PAGE_SIZE;

/// Size of the `body_len` prefix.
pub(crate) const LEN_PREFIX: usize = 4;
/// Size of the trailing CRC32.
pub(crate) const CRC_LEN: usize = 4;
/// Body bytes before the variable-length payloads.
const FIXED_BODY_LEN: usize = 8 + 8 + 1 + 4 + 4 + 4;

/// The kind of state modification a log record describes.
///
/// `Commit` and `Abort` are transaction-lifecycle markers rather than
/// page changes: they carry no payload, and recovery uses them to decide
/// which transactions' effects are durable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperationType {
    Insert,
    Update,
    Delete,
    Commit,
    Abort,
}

impl OperationType {
    fn as_u8(self) -> u8 {
        match self {
            OperationType::Insert => 1,
            OperationType::Update => 2,
            OperationType::Delete => 3,
            OperationType::Commit => 4,
            OperationType::Abort => 5,
        }
    }

    fn from_u8(tag: u8) -> Result<Self, WalError> {
        match tag {
            1 => Ok(OperationType::Insert),
            2 => Ok(OperationType::Update),
            3 => Ok(OperationType::Delete),
            4 => Ok(OperationType::Commit),
            5 => Ok(OperationType::Abort),
            _ => Err(WalError::CorruptRecord {
                reason: "unknown operation tag",
            }),
        }
    }
}

/// A single write-ahead log record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogRecord {
    /// Log sequence number; strictly increasing, assigned by the manager.
    pub lsn: u64,
    /// Transaction that produced this change.
    pub txn_id: u64,
    pub op: OperationType,
    /// Page the change applies to.
    pub page_id: u32,
    /// Page bytes before the change (for future undo support).
    pub before: Vec<u8>,
    /// Page bytes after the change; recovery redoes by applying these.
    pub after: Vec<u8>,
}

impl LogRecord {
    /// Serializes the record into a self-validating frame.
    pub(crate) fn encode(&self) -> Vec<u8> {
        let body_len = FIXED_BODY_LEN + self.before.len() + self.after.len();
        let mut buf = Vec::with_capacity(LEN_PREFIX + body_len + CRC_LEN);

        buf.extend_from_slice(&(body_len as u32).to_le_bytes());
        buf.extend_from_slice(&self.lsn.to_le_bytes());
        buf.extend_from_slice(&self.txn_id.to_le_bytes());
        buf.push(self.op.as_u8());
        buf.extend_from_slice(&self.page_id.to_le_bytes());
        buf.extend_from_slice(&(self.before.len() as u32).to_le_bytes());
        buf.extend_from_slice(&(self.after.len() as u32).to_le_bytes());
        buf.extend_from_slice(&self.before);
        buf.extend_from_slice(&self.after);

        let crc = crc32(&buf[LEN_PREFIX..]);
        buf.extend_from_slice(&crc.to_le_bytes());
        buf
    }

    /// Attempts to decode one frame from the front of `buf`.
    ///
    /// Returns `Ok(Some((record, frame_len)))` for a valid frame,
    /// `Ok(None)` when `buf` holds only a partial frame (torn tail), and
    /// `Err` when the bytes are present but fail validation.
    pub(crate) fn decode(buf: &[u8]) -> Result<Option<(LogRecord, usize)>, WalError> {
        if buf.len() < LEN_PREFIX {
            return Ok(None);
        }
        let body_len = read_u32(buf, 0) as usize;
        if body_len < FIXED_BODY_LEN || body_len > FIXED_BODY_LEN + 2 * PAGE_SIZE {
            return Err(WalError::CorruptRecord {
                reason: "implausible body length",
            });
        }
        let frame_len = LEN_PREFIX + body_len + CRC_LEN;
        if buf.len() < frame_len {
            return Ok(None);
        }

        let body = &buf[LEN_PREFIX..LEN_PREFIX + body_len];
        let stored_crc = read_u32(buf, LEN_PREFIX + body_len);
        if crc32(body) != stored_crc {
            return Err(WalError::CorruptRecord {
                reason: "checksum mismatch",
            });
        }

        let lsn = read_u64(body, 0);
        let txn_id = read_u64(body, 8);
        let op = OperationType::from_u8(body[16])?;
        let page_id = read_u32(body, 17);
        let before_len = read_u32(body, 21) as usize;
        let after_len = read_u32(body, 25) as usize;
        if FIXED_BODY_LEN + before_len + after_len != body_len {
            return Err(WalError::CorruptRecord {
                reason: "payload lengths disagree with body length",
            });
        }

        let before = body[FIXED_BODY_LEN..FIXED_BODY_LEN + before_len].to_vec();
        let after = body[FIXED_BODY_LEN + before_len..].to_vec();

        Ok(Some((
            LogRecord {
                lsn,
                txn_id,
                op,
                page_id,
                before,
                after,
            },
            frame_len,
        )))
    }
}

/// Scans `bytes` from the front, collecting every valid frame.
///
/// Returns the decoded records plus the byte length of the valid prefix.
/// Scanning stops at the first torn or corrupt frame: everything past
/// that point is unreachable garbage from an interrupted append and the
/// caller is expected to truncate it.
pub(crate) fn scan(bytes: &[u8]) -> (Vec<LogRecord>, usize) {
    let mut records = Vec::new();
    let mut offset = 0;
    while offset < bytes.len() {
        match LogRecord::decode(&bytes[offset..]) {
            Ok(Some((record, frame_len))) => {
                records.push(record);
                offset += frame_len;
            }
            Ok(None) | Err(_) => break,
        }
    }
    (records, offset)
}

fn read_u32(buf: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([buf[off], buf[off + 1], buf[off + 2], buf[off + 3]])
}

fn read_u64(buf: &[u8], off: usize) -> u64 {
    u64::from_le_bytes([
        buf[off],
        buf[off + 1],
        buf[off + 2],
        buf[off + 3],
        buf[off + 4],
        buf[off + 5],
        buf[off + 6],
        buf[off + 7],
    ])
}

/// CRC-32 (IEEE 802.3), table-driven. Kept dependency-free on purpose.
fn crc32(data: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut table = [0u32; 256];
        let mut i = 0;
        while i < 256 {
            let mut crc = i as u32;
            let mut j = 0;
            while j < 8 {
                crc = if crc & 1 != 0 {
                    (crc >> 1) ^ 0xEDB8_8320
                } else {
                    crc >> 1
                };
                j += 1;
            }
            table[i] = crc;
            i += 1;
        }
        table
    };

    let mut crc = 0xFFFF_FFFFu32;
    for &byte in data {
        let idx = ((crc ^ u32::from(byte)) & 0xFF) as usize;
        crc = (crc >> 8) ^ TABLE[idx];
    }
    !crc
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_record() -> LogRecord {
        LogRecord {
            lsn: 42,
            txn_id: 7,
            op: OperationType::Update,
            page_id: 3,
            before: vec![1, 2, 3],
            after: vec![9, 8, 7, 6],
        }
    }

    #[test]
    fn encode_decode_round_trip() {
        let record = sample_record();
        let frame = record.encode();
        let (decoded, consumed) = LogRecord::decode(&frame).unwrap().unwrap();
        assert_eq!(decoded, record);
        assert_eq!(consumed, frame.len());
    }

    #[test]
    fn round_trip_with_empty_payloads() {
        let record = LogRecord {
            before: vec![],
            after: vec![],
            op: OperationType::Delete,
            ..sample_record()
        };
        let frame = record.encode();
        let (decoded, _) = LogRecord::decode(&frame).unwrap().unwrap();
        assert_eq!(decoded, record);
    }

    #[test]
    fn truncated_frame_decodes_as_incomplete() {
        let frame = sample_record().encode();
        for cut in [0, 3, LEN_PREFIX, frame.len() - 1] {
            assert!(
                LogRecord::decode(&frame[..cut]).unwrap().is_none(),
                "prefix of {cut} bytes should be incomplete, not corrupt"
            );
        }
    }

    #[test]
    fn flipped_byte_fails_checksum() {
        let mut frame = sample_record().encode();
        let mid = frame.len() / 2;
        frame[mid] ^= 0xFF;
        assert!(matches!(
            LogRecord::decode(&frame),
            Err(WalError::CorruptRecord { .. })
        ));
    }

    #[test]
    fn unknown_operation_tag_is_corrupt() {
        let record = sample_record();
        let mut frame = record.encode();
        // The op tag sits right after the length prefix, lsn, and txn_id.
        frame[LEN_PREFIX + 16] = 99;
        // Fix the CRC so only the tag is at fault.
        let body_end = frame.len() - CRC_LEN;
        let crc = crc32(&frame[LEN_PREFIX..body_end]);
        frame[body_end..].copy_from_slice(&crc.to_le_bytes());
        assert!(matches!(
            LogRecord::decode(&frame),
            Err(WalError::CorruptRecord {
                reason: "unknown operation tag"
            })
        ));
    }

    #[test]
    fn scan_stops_at_torn_tail() {
        let mut bytes = sample_record().encode();
        let valid_len = bytes.len();
        let second = sample_record().encode();
        bytes.extend_from_slice(&second[..second.len() / 2]);

        let (records, offset) = scan(&bytes);
        assert_eq!(records.len(), 1);
        assert_eq!(offset, valid_len);
    }
}
