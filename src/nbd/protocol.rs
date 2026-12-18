//! Linux NBD wire protocol (old-style requests used with the ioctl client).
//!
//! The kernel NBD driver does not perform a userspace handshake when a server
//! is attached through `NBD_SET_SOCK`/`NBD_DO_IT`. The server reads fixed
//! 28-byte request headers and writes fixed 16-byte replies on the socket pair.
//!
//! All integers on the wire are big endian. Handles are opaque eight-byte
//! tokens copied verbatim from request to reply.

use std::io;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const NBD_REQUEST_MAGIC: u32 = 0x2560_9513;
pub const NBD_REPLY_MAGIC: u32 = 0x6744_6698;
pub const NBD_REQUEST_HEADER_BYTES: usize = 28;
pub const NBD_REPLY_HEADER_BYTES: usize = 16;

pub const NBD_CMD_READ: u32 = 0;
pub const NBD_CMD_WRITE: u32 = 1;
pub const NBD_CMD_DISC: u32 = 2;
pub const NBD_CMD_FLUSH: u32 = 3;
pub const NBD_CMD_TRIM: u32 = 4;
pub const NBD_CMD_WRITE_ZEROES: u32 = 6;

/// The low 16 bits of the request `type` field hold the command.
pub const NBD_CMD_MASK_COMMAND: u32 = 0x0000_ffff;
/// Command flags live in the high 16 bits of the request `type` field.
pub const NBD_CMD_FLAG_FUA: u32 = 1 << 16;

/// Transmission flags advertised to the kernel through `NBD_SET_FLAGS`.
pub const NBD_FLAG_HAS_FLAGS: u32 = 1 << 0;
pub const NBD_FLAG_READ_ONLY: u32 = 1 << 1;
pub const NBD_FLAG_SEND_FLUSH: u32 = 1 << 2;
pub const NBD_FLAG_SEND_FUA: u32 = 1 << 3;
pub const NBD_FLAG_SEND_TRIM: u32 = 1 << 5;

/// Flags the server advertises. TRIM is intentionally not advertised because
/// the storage engine has no deallocate operation.
pub const DEFAULT_SERVER_FLAGS: u32 = NBD_FLAG_HAS_FLAGS | NBD_FLAG_SEND_FLUSH | NBD_FLAG_SEND_FUA;

// Positive errno values carried in the reply `error` field.
pub const NBD_ERR_EPERM: u32 = 1;
pub const NBD_ERR_ENOENT: u32 = 2;
pub const NBD_ERR_EIO: u32 = 5;
pub const NBD_ERR_EEXIST: u32 = 17;
pub const NBD_ERR_EINVAL: u32 = 22;
pub const NBD_ERR_ENOSPC: u32 = 28;
pub const NBD_ERR_EROFS: u32 = 30;
pub const NBD_ERR_EOPNOTSUPP: u32 = 95;
pub const NBD_ERR_ETIMEDOUT: u32 = 110;

/// A decoded NBD request header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    pub command: u32,
    pub flags: u32,
    pub handle: [u8; 8],
    pub offset: u64,
    pub length: u32,
}

impl Request {
    pub fn new(command: u32, flags: u32, handle: [u8; 8], offset: u64, length: u32) -> Self {
        Self {
            command,
            flags,
            handle,
            offset,
            length,
        }
    }

    pub fn fua(&self) -> bool {
        self.flags & NBD_CMD_FLAG_FUA != 0
    }

    pub fn command_name(&self) -> &'static str {
        match self.command {
            NBD_CMD_READ => "read",
            NBD_CMD_WRITE => "write",
            NBD_CMD_DISC => "disc",
            NBD_CMD_FLUSH => "flush",
            NBD_CMD_TRIM => "trim",
            NBD_CMD_WRITE_ZEROES => "write_zeroes",
            _ => "unknown",
        }
    }

    pub fn from_bytes(bytes: &[u8; NBD_REQUEST_HEADER_BYTES]) -> io::Result<Self> {
        let magic = u32::from_be_bytes(bytes[0..4].try_into().unwrap());
        if magic != NBD_REQUEST_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid NBD request magic {magic:#010x}"),
            ));
        }
        let wire_type = u32::from_be_bytes(bytes[4..8].try_into().unwrap());
        let mut handle = [0u8; 8];
        handle.copy_from_slice(&bytes[8..16]);
        Ok(Self {
            command: wire_type & NBD_CMD_MASK_COMMAND,
            flags: wire_type & !NBD_CMD_MASK_COMMAND,
            handle,
            offset: u64::from_be_bytes(bytes[16..24].try_into().unwrap()),
            length: u32::from_be_bytes(bytes[24..28].try_into().unwrap()),
        })
    }

    pub fn encode(&self) -> [u8; NBD_REQUEST_HEADER_BYTES] {
        let mut bytes = [0u8; NBD_REQUEST_HEADER_BYTES];
        bytes[0..4].copy_from_slice(&NBD_REQUEST_MAGIC.to_be_bytes());
        bytes[4..8].copy_from_slice(&(self.command | self.flags).to_be_bytes());
        bytes[8..16].copy_from_slice(&self.handle);
        bytes[16..24].copy_from_slice(&self.offset.to_be_bytes());
        bytes[24..28].copy_from_slice(&self.length.to_be_bytes());
        bytes
    }

    /// Reads one request. Returns `Ok(None)` only when the peer closed the
    /// connection cleanly before sending any byte. A partial header is an
    /// error; the caller treats it as an abrupt disconnect.
    pub async fn read_from<R>(reader: &mut R) -> io::Result<Option<Self>>
    where
        R: AsyncRead + Unpin,
    {
        let mut bytes = [0u8; NBD_REQUEST_HEADER_BYTES];
        let read = reader.read(&mut bytes[..4]).await?;
        if read == 0 {
            return Ok(None);
        }
        if read < 4 {
            reader.read_exact(&mut bytes[read..4]).await?;
        }
        reader.read_exact(&mut bytes[4..]).await?;
        Self::from_bytes(&bytes).map(Some)
    }
}

/// A decoded NBD reply header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Reply {
    pub error: u32,
    pub handle: [u8; 8],
}

impl Reply {
    pub fn ok(handle: [u8; 8]) -> Self {
        Self { error: 0, handle }
    }

    pub fn error(handle: [u8; 8], errno: u32) -> Self {
        Self {
            error: errno,
            handle,
        }
    }

    pub fn is_ok(&self) -> bool {
        self.error == 0
    }

    pub fn encode(&self) -> [u8; NBD_REPLY_HEADER_BYTES] {
        let mut bytes = [0u8; NBD_REPLY_HEADER_BYTES];
        bytes[0..4].copy_from_slice(&NBD_REPLY_MAGIC.to_be_bytes());
        bytes[4..8].copy_from_slice(&self.error.to_be_bytes());
        bytes[8..16].copy_from_slice(&self.handle);
        bytes
    }

    pub fn from_bytes(bytes: &[u8; NBD_REPLY_HEADER_BYTES]) -> io::Result<Self> {
        let magic = u32::from_be_bytes(bytes[0..4].try_into().unwrap());
        if magic != NBD_REPLY_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid NBD reply magic {magic:#010x}"),
            ));
        }
        let mut handle = [0u8; 8];
        handle.copy_from_slice(&bytes[8..16]);
        Ok(Self {
            error: u32::from_be_bytes(bytes[4..8].try_into().unwrap()),
            handle,
        })
    }

    pub async fn write_to<W>(&self, writer: &mut W) -> io::Result<()>
    where
        W: AsyncWrite + Unpin,
    {
        writer.write_all(&self.encode()).await
    }

    pub async fn read_from<R>(reader: &mut R) -> io::Result<Self>
    where
        R: AsyncRead + Unpin,
    {
        let mut bytes = [0u8; NBD_REPLY_HEADER_BYTES];
        reader.read_exact(&mut bytes).await?;
        Self::from_bytes(&bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::duplex;

    fn handle() -> [u8; 8] {
        [1, 2, 3, 4, 5, 6, 7, 8]
    }

    #[test]
    fn request_round_trips_with_fua() {
        let request = Request::new(NBD_CMD_WRITE, NBD_CMD_FLAG_FUA, handle(), 4096, 8192);
        let bytes = request.encode();
        let decoded = Request::from_bytes(&bytes).unwrap();
        assert_eq!(decoded, request);
        assert!(decoded.fua());
        assert_eq!(decoded.command_name(), "write");
        assert_eq!(decoded.flags, NBD_CMD_FLAG_FUA);
    }

    #[test]
    fn request_rejects_bad_magic() {
        let mut bytes = Request::new(NBD_CMD_READ, 0, handle(), 0, 4096).encode();
        bytes[0] = 0;
        let error = Request::from_bytes(&bytes).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn reply_round_trips_and_rejects_bad_magic() {
        let reply = Reply::error(handle(), NBD_ERR_EIO);
        let bytes = reply.encode();
        assert_eq!(Reply::from_bytes(&bytes).unwrap(), reply);
        assert!(!reply.is_ok());

        let mut bad = bytes;
        bad[0] = 0;
        assert!(Reply::from_bytes(&bad).is_err());
    }

    #[tokio::test]
    async fn reads_clean_eof_as_none_and_partial_header_as_error() {
        let (writer, mut reader) = duplex(64);
        drop(writer);
        assert_eq!(Request::read_from(&mut reader).await.unwrap(), None);

        let (mut writer, mut reader) = duplex(64);
        writer
            .write_all(&NBD_REQUEST_MAGIC.to_be_bytes())
            .await
            .unwrap();
        drop(writer);
        let error = Request::read_from(&mut reader).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
    }

    #[tokio::test]
    async fn reads_and_writes_frames_over_a_stream() {
        let request = Request::new(NBD_CMD_READ, 0, handle(), 0, 4096);
        let (mut client, mut server) = duplex(128);
        client.write_all(&request.encode()).await.unwrap();
        let decoded = Request::read_from(&mut server).await.unwrap().unwrap();
        assert_eq!(decoded, request);

        Reply::ok(handle()).write_to(&mut server).await.unwrap();
        assert_eq!(
            Reply::read_from(&mut client).await.unwrap(),
            Reply::ok(handle())
        );
    }

    #[test]
    fn command_and_flags_are_split_from_type() {
        let wire_type = NBD_CMD_FLUSH | NBD_CMD_FLAG_FUA;
        let mut bytes = [0u8; NBD_REQUEST_HEADER_BYTES];
        bytes[0..4].copy_from_slice(&NBD_REQUEST_MAGIC.to_be_bytes());
        bytes[4..8].copy_from_slice(&wire_type.to_be_bytes());
        let decoded = Request::from_bytes(&bytes).unwrap();
        assert_eq!(decoded.command, NBD_CMD_FLUSH);
        assert_eq!(decoded.flags, NBD_CMD_FLAG_FUA);
    }
}
