use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use stormflow_core::error::{Result, StormFlowError};

fn io_err(e: io::Error) -> StormFlowError {
    StormFlowError::IoError(e.to_string())
}

/// WAL operation type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalOp {
    Set,
    Delete,
    Barrier,
}

impl WalOp {
    fn to_u8(&self) -> u8 {
        match self {
            WalOp::Set => 0,
            WalOp::Delete => 1,
            WalOp::Barrier => 2,
        }
    }

    fn from_u8(v: u8) -> Result<Self> {
        match v {
            0 => Ok(WalOp::Set),
            1 => Ok(WalOp::Delete),
            2 => Ok(WalOp::Barrier),
            _ => Err(StormFlowError::StateError(format!(
                "invalid WAL op type: {}",
                v
            ))),
        }
    }
}

/// A single WAL entry.
#[derive(Debug, Clone)]
pub struct WalEntry {
    pub seq_no: u64,
    pub op: WalOp,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

/// Write-ahead log with binary format and CRC32 integrity checking.
///
/// Binary format per entry:
///   SeqNo (u64 LE) | OpType (u8) | KeyLen (u32 LE) | Key | ValLen (u32 LE) | Value | CRC32 (u32 LE)
pub struct WriteAheadLog {
    path: PathBuf,
    file: File,
    next_seq: u64,
}

impl WriteAheadLog {
    /// Open or create a WAL file at the given path.
    /// Replays existing entries to determine the next sequence number.
    pub fn new(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&path)
            .map_err(io_err)?;

        let mut wal = WriteAheadLog {
            path,
            file,
            next_seq: 0,
        };

        let entries = wal.replay_from(0)?;
        if let Some(last) = entries.last() {
            wal.next_seq = last.seq_no + 1;
        }

        wal.file.seek(SeekFrom::End(0)).map_err(io_err)?;
        Ok(wal)
    }

    /// Returns the file path of this WAL.
    pub fn path(&self) -> &Path {
        &self.path
    }

    fn write_entry(&mut self, entry: &WalEntry) -> Result<()> {
        let mut buf = Vec::new();

        buf.extend_from_slice(&entry.seq_no.to_le_bytes());
        buf.push(entry.op.to_u8());
        buf.extend_from_slice(&(entry.key.len() as u32).to_le_bytes());
        buf.extend_from_slice(&entry.key);
        buf.extend_from_slice(&(entry.value.len() as u32).to_le_bytes());
        buf.extend_from_slice(&entry.value);

        let crc = crc32fast::hash(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());

        self.file.write_all(&buf).map_err(io_err)?;
        Ok(())
    }

    /// Append a Set operation to the WAL. Returns the assigned sequence number.
    pub fn append_set(&mut self, key: &[u8], value: &[u8]) -> Result<u64> {
        let seq = self.next_seq;
        self.next_seq += 1;

        self.write_entry(&WalEntry {
            seq_no: seq,
            op: WalOp::Set,
            key: key.to_vec(),
            value: value.to_vec(),
        })?;
        Ok(seq)
    }

    /// Append a Delete operation to the WAL. Returns the assigned sequence number.
    pub fn append_delete(&mut self, key: &[u8]) -> Result<u64> {
        let seq = self.next_seq;
        self.next_seq += 1;

        self.write_entry(&WalEntry {
            seq_no: seq,
            op: WalOp::Delete,
            key: key.to_vec(),
            value: Vec::new(),
        })?;
        Ok(seq)
    }

    /// Append a Barrier marker to the WAL. Returns the assigned sequence number.
    pub fn append_barrier(&mut self) -> Result<u64> {
        let seq = self.next_seq;
        self.next_seq += 1;

        self.write_entry(&WalEntry {
            seq_no: seq,
            op: WalOp::Barrier,
            key: Vec::new(),
            value: Vec::new(),
        })?;
        Ok(seq)
    }

    /// Flush and sync WAL data to disk.
    pub fn flush(&mut self) -> Result<()> {
        self.file.flush().map_err(io_err)?;
        self.file.sync_all().map_err(io_err)?;
        Ok(())
    }

    /// Replay WAL entries with sequence number >= `start_seq`.
    pub fn replay_from(&mut self, start_seq: u64) -> Result<Vec<WalEntry>> {
        self.file.seek(SeekFrom::Start(0)).map_err(io_err)?;

        let mut entries = Vec::new();
        loop {
            match Self::read_entry(&mut self.file) {
                Ok(Some(entry)) => {
                    if entry.seq_no >= start_seq {
                        entries.push(entry);
                    }
                }
                Ok(None) => break,
                Err(e) => return Err(e),
            }
        }

        self.file.seek(SeekFrom::End(0)).map_err(io_err)?;
        Ok(entries)
    }

    /// Read a single entry from a reader. Returns `Ok(None)` at clean EOF.
    fn read_entry(reader: &mut impl Read) -> Result<Option<WalEntry>> {
        // Read seq_no — EOF here means clean end of WAL
        let mut seq_buf = [0u8; 8];
        match reader.read_exact(&mut seq_buf) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => return Err(io_err(e)),
        }

        let mut op_buf = [0u8; 1];
        reader.read_exact(&mut op_buf).map_err(io_err)?;

        let mut key_len_buf = [0u8; 4];
        reader.read_exact(&mut key_len_buf).map_err(io_err)?;
        let key_len = u32::from_le_bytes(key_len_buf) as usize;

        let mut key = vec![0u8; key_len];
        if key_len > 0 {
            reader.read_exact(&mut key).map_err(io_err)?;
        }

        let mut val_len_buf = [0u8; 4];
        reader.read_exact(&mut val_len_buf).map_err(io_err)?;
        let val_len = u32::from_le_bytes(val_len_buf) as usize;

        let mut value = vec![0u8; val_len];
        if val_len > 0 {
            reader.read_exact(&mut value).map_err(io_err)?;
        }

        let mut crc_buf = [0u8; 4];
        reader.read_exact(&mut crc_buf).map_err(io_err)?;
        let stored_crc = u32::from_le_bytes(crc_buf);

        // Recompute CRC over all fields before the CRC
        let mut data = Vec::new();
        data.extend_from_slice(&seq_buf);
        data.extend_from_slice(&op_buf);
        data.extend_from_slice(&key_len_buf);
        data.extend_from_slice(&key);
        data.extend_from_slice(&val_len_buf);
        data.extend_from_slice(&value);

        let computed_crc = crc32fast::hash(&data);
        if computed_crc != stored_crc {
            return Err(StormFlowError::StateError(format!(
                "CRC mismatch: stored={:#010x}, computed={:#010x}",
                stored_crc, computed_crc
            )));
        }

        Ok(Some(WalEntry {
            seq_no: u64::from_le_bytes(seq_buf),
            op: WalOp::from_u8(op_buf[0])?,
            key,
            value,
        }))
    }

    /// Remove all entries with sequence number < `seq_no`.
    pub fn truncate_before(&mut self, seq_no: u64) -> Result<()> {
        let entries = self.replay_from(seq_no)?;

        self.file.set_len(0).map_err(io_err)?;
        self.file.seek(SeekFrom::Start(0)).map_err(io_err)?;

        for entry in &entries {
            self.write_entry(entry)?;
        }

        self.flush()
    }

    /// Check CRC integrity of all WAL entries. Returns `false` if any entry is corrupt.
    pub fn verify_integrity(&mut self) -> Result<bool> {
        self.file.seek(SeekFrom::Start(0)).map_err(io_err)?;

        loop {
            match Self::read_entry(&mut self.file) {
                Ok(Some(_)) => continue,
                Ok(None) => break,
                Err(_) => {
                    self.file.seek(SeekFrom::End(0)).map_err(io_err)?;
                    return Ok(false);
                }
            }
        }

        self.file.seek(SeekFrom::End(0)).map_err(io_err)?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn test_wal_append_set() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("wal");
        let mut wal = WriteAheadLog::new(&path).unwrap();

        let seq = wal.append_set(b"key1", b"val1").unwrap();
        assert_eq!(seq, 0);

        let seq = wal.append_set(b"key2", b"val2").unwrap();
        assert_eq!(seq, 1);
    }

    #[test]
    fn test_wal_append_delete() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("wal");
        let mut wal = WriteAheadLog::new(&path).unwrap();

        let seq = wal.append_delete(b"key1").unwrap();
        assert_eq!(seq, 0);
    }

    #[test]
    fn test_wal_append_barrier() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("wal");
        let mut wal = WriteAheadLog::new(&path).unwrap();

        wal.append_set(b"k", b"v").unwrap();
        let seq = wal.append_barrier().unwrap();
        assert_eq!(seq, 1);
    }

    #[test]
    fn test_wal_replay_all() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("wal");
        let mut wal = WriteAheadLog::new(&path).unwrap();

        wal.append_set(b"k1", b"v1").unwrap();
        wal.append_delete(b"k2").unwrap();
        wal.append_barrier().unwrap();
        wal.flush().unwrap();

        let entries = wal.replay_from(0).unwrap();
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].op, WalOp::Set);
        assert_eq!(entries[0].key, b"k1");
        assert_eq!(entries[0].value, b"v1");
        assert_eq!(entries[1].op, WalOp::Delete);
        assert_eq!(entries[1].key, b"k2");
        assert_eq!(entries[2].op, WalOp::Barrier);
    }

    #[test]
    fn test_wal_replay_from_seq() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("wal");
        let mut wal = WriteAheadLog::new(&path).unwrap();

        wal.append_set(b"k1", b"v1").unwrap();
        wal.append_set(b"k2", b"v2").unwrap();
        wal.append_set(b"k3", b"v3").unwrap();
        wal.flush().unwrap();

        let entries = wal.replay_from(2).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].seq_no, 2);
        assert_eq!(entries[0].key, b"k3");
    }

    #[test]
    fn test_wal_flush() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("wal");
        let mut wal = WriteAheadLog::new(&path).unwrap();

        wal.append_set(b"k", b"v").unwrap();
        wal.flush().unwrap(); // should not error
    }

    #[test]
    fn test_wal_truncate_before() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("wal");
        let mut wal = WriteAheadLog::new(&path).unwrap();

        wal.append_set(b"k0", b"v0").unwrap();
        wal.append_set(b"k1", b"v1").unwrap();
        wal.append_set(b"k2", b"v2").unwrap();
        wal.append_set(b"k3", b"v3").unwrap();
        wal.flush().unwrap();

        wal.truncate_before(2).unwrap();

        let entries = wal.replay_from(0).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].seq_no, 2);
        assert_eq!(entries[1].seq_no, 3);
    }

    #[test]
    fn test_wal_verify_integrity_valid() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("wal");
        let mut wal = WriteAheadLog::new(&path).unwrap();

        wal.append_set(b"hello", b"world").unwrap();
        wal.append_delete(b"foo").unwrap();
        wal.flush().unwrap();

        assert!(wal.verify_integrity().unwrap());
    }

    #[test]
    fn test_wal_verify_integrity_corrupt() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("wal");

        let mut wal = WriteAheadLog::new(&path).unwrap();
        wal.append_set(b"hello", b"world").unwrap();
        wal.flush().unwrap();

        // Corrupt a data byte through the filesystem
        let mut data = std::fs::read(&path).unwrap();
        data[10] ^= 0xFF;
        std::fs::write(&path, &data).unwrap();

        assert!(!wal.verify_integrity().unwrap());
    }

    #[test]
    fn test_wal_empty_replay() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("wal");
        let mut wal = WriteAheadLog::new(&path).unwrap();

        let entries = wal.replay_from(0).unwrap();
        assert!(entries.is_empty());
    }

    #[test]
    fn test_wal_persistence() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("wal");

        {
            let mut wal = WriteAheadLog::new(&path).unwrap();
            wal.append_set(b"key1", b"val1").unwrap();
            wal.append_delete(b"key2").unwrap();
            wal.flush().unwrap();
        }

        let mut wal = WriteAheadLog::new(&path).unwrap();
        let entries = wal.replay_from(0).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].op, WalOp::Set);
        assert_eq!(entries[0].key, b"key1");
        assert_eq!(entries[0].value, b"val1");
        assert_eq!(entries[1].op, WalOp::Delete);
        assert_eq!(entries[1].key, b"key2");
    }

    #[test]
    fn test_wal_seq_continuity() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("wal");

        {
            let mut wal = WriteAheadLog::new(&path).unwrap();
            wal.append_set(b"k1", b"v1").unwrap(); // seq 0
            wal.append_set(b"k2", b"v2").unwrap(); // seq 1
            wal.flush().unwrap();
        }

        let mut wal = WriteAheadLog::new(&path).unwrap();
        let seq = wal.append_set(b"k3", b"v3").unwrap();
        assert_eq!(seq, 2);
    }

    #[test]
    fn test_crc_corrupt_key() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("wal");

        {
            let mut wal = WriteAheadLog::new(&path).unwrap();
            wal.append_set(b"hello", b"world").unwrap();
            wal.flush().unwrap();
        }

        // Key starts at byte offset 13 (8 seqno + 1 op + 4 keylen)
        let mut data = std::fs::read(&path).unwrap();
        data[13] ^= 0xFF;
        std::fs::write(&path, &data).unwrap();

        assert!(WriteAheadLog::new(&path).is_err());
    }

    #[test]
    fn test_crc_corrupt_value() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("wal");

        {
            let mut wal = WriteAheadLog::new(&path).unwrap();
            wal.append_set(b"hello", b"world").unwrap();
            wal.flush().unwrap();
        }

        // Value starts at byte offset 22 (8 seqno + 1 op + 4 keylen + 5 key + 4 vallen)
        let mut data = std::fs::read(&path).unwrap();
        data[22] ^= 0xFF;
        std::fs::write(&path, &data).unwrap();

        assert!(WriteAheadLog::new(&path).is_err());
    }

    #[test]
    fn test_crc_corrupt_crc_field() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("wal");

        {
            let mut wal = WriteAheadLog::new(&path).unwrap();
            wal.append_set(b"hello", b"world").unwrap();
            wal.flush().unwrap();
        }

        // CRC starts at byte offset 27 (8 + 1 + 4 + 5 + 4 + 5)
        let mut data = std::fs::read(&path).unwrap();
        data[27] ^= 0xFF;
        std::fs::write(&path, &data).unwrap();

        assert!(WriteAheadLog::new(&path).is_err());
    }
}
