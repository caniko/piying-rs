//! Pluggable codec traits for remote message serialization.
//!
//! The [`Encode`] and [`Decode`] traits abstract over the serialization
//! framework used for actor messages on the wire.  A blanket implementation
//! is provided behind the `serde-codec` feature flag so that consumer types
//! only need to derive `serde::Serialize` / `serde::Deserialize`.
//!
//! Downstream crates can provide their own blanket or manual implementations
//! for alternative serialization frameworks.

use std::{error, fmt};

// ---------------------------------------------------------------------------
// CodecError
// ---------------------------------------------------------------------------

/// An error that occurs during codec encode/decode operations.
///
/// Wraps an [`anyhow::Error`] for flexible error propagation while
/// implementing the standard [`Error`](error::Error) trait.
pub struct CodecError(anyhow::Error);

impl CodecError {
    /// Create a new codec error from any displayable value.
    ///
    /// This uses [`anyhow::Error::msg`] internally, which accepts any type
    /// implementing `Display + Debug + Send + Sync + 'static`.  Notably this
    /// includes `rkyv::rancor::Error` which does *not* implement
    /// `std::error::Error`.
    pub fn new(err: impl fmt::Display + fmt::Debug + Send + Sync + 'static) -> Self {
        CodecError(anyhow::Error::msg(err))
    }

    /// Consumes the error and returns the inner [`anyhow::Error`].
    pub fn into_inner(self) -> anyhow::Error {
        self.0
    }
}

impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl fmt::Debug for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.0, f)
    }
}

impl error::Error for CodecError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        self.0.source()
    }
}

impl From<String> for CodecError {
    fn from(s: String) -> Self {
        CodecError(anyhow::anyhow!("{s}"))
    }
}

#[cfg(feature = "serde")]
impl serde::Serialize for CodecError {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0.to_string())
    }
}

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for CodecError {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Ok(CodecError::from(s))
    }
}

// ---------------------------------------------------------------------------
// Encode / Decode traits
// ---------------------------------------------------------------------------

/// Encode a value into bytes for remote transmission.
pub trait Encode: Send + 'static {
    /// Serialize this value into a byte vector.
    fn encode(&self) -> Result<Vec<u8>, CodecError>;
}

/// Decode bytes received from the network into a value.
pub trait Decode: Sized + Send + 'static {
    /// Deserialize a value from the given byte slice.
    fn decode(bytes: &[u8]) -> Result<Self, CodecError>;
}

// ---------------------------------------------------------------------------
// serde-codec blanket impls
// ---------------------------------------------------------------------------

#[cfg(all(feature = "serde-codec", not(feature = "rkyv-codec")))]
impl<T> Encode for T
where
    T: serde::Serialize + Send + 'static,
{
    fn encode(&self) -> Result<Vec<u8>, CodecError> {
        rmp_serde::to_vec_named(self).map_err(|e| CodecError::new(e.to_string()))
    }
}

#[cfg(all(feature = "serde-codec", not(feature = "rkyv-codec")))]
impl<T> Decode for T
where
    T: serde::de::DeserializeOwned + Send + 'static,
{
    fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        rmp_serde::decode::from_slice(bytes).map_err(|e| CodecError::new(e.to_string()))
    }
}

// ---------------------------------------------------------------------------
// rkyv-codec blanket impls
// ---------------------------------------------------------------------------

#[cfg(feature = "rkyv-codec")]
impl<T> Encode for T
where
    T: rkyv::Archive
        + for<'a> rkyv::Serialize<
            rkyv::api::high::HighSerializer<
                rkyv::util::AlignedVec,
                rkyv::ser::allocator::ArenaHandle<'a>,
                rkyv::rancor::Error,
            >,
        > + Send
        + 'static,
{
    fn encode(&self) -> Result<Vec<u8>, CodecError> {
        rkyv::to_bytes::<rkyv::rancor::Error>(self)
            .map(|v| v.to_vec())
            .map_err(|e| CodecError::new(e.to_string()))
    }
}

#[cfg(feature = "rkyv-codec")]
impl<T> Decode for T
where
    T: rkyv::Archive + Send + 'static,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>>
        + rkyv::Deserialize<T, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
{
    fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(bytes.len());
        aligned.extend_from_slice(bytes);
        rkyv::from_bytes::<T, rkyv::rancor::Error>(&aligned)
            .map_err(|e| CodecError::new(e.to_string()))
    }
}

// ---------------------------------------------------------------------------
// PiyingRkyvCodec — THSP versioned frames for libp2p request-response
// ---------------------------------------------------------------------------

#[cfg(feature = "rkyv-codec")]
mod rkyv_transport {
    use std::io;

    use futures::prelude::*;
    use libp2p::{StreamProtocol, request_response};
    use rkyv::{rancor, util::AlignedVec};

    use super::super::messaging::{Config, SwarmRequest, SwarmResponse};

    const WIRE_MAGIC: [u8; 4] = *b"THSP";
    const WIRE_VERSION: u16 = 2;

    #[derive(Debug, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
    struct PiyingWireRequestEnvelope {
        magic: [u8; 4],
        version: u16,
        request: SwarmRequest,
    }

    #[derive(Debug, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
    struct PiyingWireResponseEnvelope {
        magic: [u8; 4],
        version: u16,
        response: SwarmResponse,
    }

    /// Length-prefixed rkyv codec for piying's remote messaging protocol.
    ///
    /// The outer frame starts with `THSP`, a wire version, and the rkyv payload
    /// length so incompatible peers fail before actor/game dispatch.
    pub struct PiyingRkyvCodec {
        request_size_maximum: u64,
        response_size_maximum: u64,
    }

    impl PiyingRkyvCodec {
        /// Creates a new `PiyingRkyvCodec` from the messaging configuration.
        pub fn new(config: &Config) -> Self {
            PiyingRkyvCodec {
                request_size_maximum: config.request_size_maximum(),
                response_size_maximum: config.response_size_maximum(),
            }
        }
    }

    impl Clone for PiyingRkyvCodec {
        fn clone(&self) -> Self {
            Self {
                request_size_maximum: self.request_size_maximum,
                response_size_maximum: self.response_size_maximum,
            }
        }
    }

    impl std::fmt::Debug for PiyingRkyvCodec {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("PiyingRkyvCodec")
                .field("wire_magic", &String::from_utf8_lossy(&WIRE_MAGIC))
                .field("wire_version", &WIRE_VERSION)
                .field("request_size_maximum", &self.request_size_maximum)
                .field("response_size_maximum", &self.response_size_maximum)
                .finish()
        }
    }

    fn io_invalid_data(message: impl Into<String>) -> io::Error {
        io::Error::new(io::ErrorKind::InvalidData, message.into())
    }

    async fn read_frame(
        io: &mut (impl AsyncRead + Unpin),
        limit: u64,
        context: &str,
    ) -> io::Result<AlignedVec> {
        let mut header = [0; 10];
        io.read_exact(&mut header).await?;
        if header[..4] != WIRE_MAGIC {
            return Err(io_invalid_data(format!(
                "{context} bad magic: expected THSP, got {:02x?}",
                &header[..4]
            )));
        }
        let version = u16::from_le_bytes([header[4], header[5]]);
        if version != WIRE_VERSION {
            return Err(io_invalid_data(format!(
                "{context} unsupported wire version: {version} (expected {WIRE_VERSION})"
            )));
        }
        let len = u32::from_le_bytes([header[6], header[7], header[8], header[9]]);
        if u64::from(len) > limit {
            return Err(io_invalid_data(format!(
                "{context} frame too large: {len} > {limit}"
            )));
        }
        let mut payload = AlignedVec::new();
        payload.resize(len as usize, 0);
        io.read_exact(&mut payload).await?;
        Ok(payload)
    }

    async fn write_frame(
        io: &mut (impl AsyncWrite + Unpin),
        payload: &[u8],
        limit: u64,
        context: &str,
    ) -> io::Result<()> {
        let len = payload.len();
        if len as u64 > limit {
            return Err(io_invalid_data(format!(
                "{context} frame too large: {len} > {limit}"
            )));
        }
        let len = u32::try_from(len).map_err(|_| {
            io_invalid_data(format!("{context} frame too large for u32 length: {len}"))
        })?;
        let mut header = [0; 10];
        header[..4].copy_from_slice(&WIRE_MAGIC);
        header[4..6].copy_from_slice(&WIRE_VERSION.to_le_bytes());
        header[6..].copy_from_slice(&len.to_le_bytes());
        io.write_all(&header).await?;
        io.write_all(payload).await?;
        io.close().await
    }

    fn validate_request_envelope(envelope: PiyingWireRequestEnvelope) -> io::Result<SwarmRequest> {
        if envelope.magic != WIRE_MAGIC {
            return Err(io_invalid_data(format!(
                "request envelope bad magic: expected THSP, got {:02x?}",
                envelope.magic
            )));
        }
        if envelope.version != WIRE_VERSION {
            return Err(io_invalid_data(format!(
                "request envelope unsupported wire version: {} (expected {WIRE_VERSION})",
                envelope.version
            )));
        }
        Ok(envelope.request)
    }

    fn validate_response_envelope(
        envelope: PiyingWireResponseEnvelope,
    ) -> io::Result<SwarmResponse> {
        if envelope.magic != WIRE_MAGIC {
            return Err(io_invalid_data(format!(
                "response envelope bad magic: expected THSP, got {:02x?}",
                envelope.magic
            )));
        }
        if envelope.version != WIRE_VERSION {
            return Err(io_invalid_data(format!(
                "response envelope unsupported wire version: {} (expected {WIRE_VERSION})",
                envelope.version
            )));
        }
        Ok(envelope.response)
    }

    impl request_response::Codec for PiyingRkyvCodec {
        type Protocol = StreamProtocol;
        type Request = SwarmRequest;
        type Response = SwarmResponse;

        async fn read_request<T>(
            &mut self,
            p: &Self::Protocol,
            io: &mut T,
        ) -> io::Result<Self::Request>
        where
            T: AsyncRead + Unpin + Send,
        {
            #[cfg(not(feature = "tracing"))]
            let _ = p;
            let payload = read_frame(io, self.request_size_maximum, "request").await?;
            let envelope = rkyv::from_bytes::<_, rancor::Error>(&payload)
                .map_err(|e| io_invalid_data(e.to_string()))?;
            let request = validate_request_envelope(envelope)?;
            #[cfg(feature = "tracing")]
            tracing::trace!(protocol = %p, summary = %request.summary(), "decoded piying request");
            Ok(request)
        }

        async fn read_response<T>(
            &mut self,
            p: &Self::Protocol,
            io: &mut T,
        ) -> io::Result<Self::Response>
        where
            T: AsyncRead + Unpin + Send,
        {
            #[cfg(not(feature = "tracing"))]
            let _ = p;
            let payload = read_frame(io, self.response_size_maximum, "response").await?;
            let envelope = rkyv::from_bytes::<_, rancor::Error>(&payload)
                .map_err(|e| io_invalid_data(e.to_string()))?;
            let response = validate_response_envelope(envelope)?;
            #[cfg(feature = "tracing")]
            tracing::trace!(protocol = %p, summary = %response.summary(), "decoded piying response");
            Ok(response)
        }

        async fn write_request<T>(
            &mut self,
            p: &Self::Protocol,
            io: &mut T,
            req: Self::Request,
        ) -> io::Result<()>
        where
            T: AsyncWrite + Unpin + Send,
        {
            #[cfg(not(feature = "tracing"))]
            let _ = p;
            #[cfg(feature = "tracing")]
            tracing::trace!(protocol = %p, summary = %req.summary(), "encoding piying request");
            let envelope = PiyingWireRequestEnvelope {
                magic: WIRE_MAGIC,
                version: WIRE_VERSION,
                request: req,
            };
            let payload = rkyv::to_bytes::<rancor::Error>(&envelope)
                .map_err(|e| io_invalid_data(e.to_string()))?;
            write_frame(io, &payload, self.request_size_maximum, "request").await
        }

        async fn write_response<T>(
            &mut self,
            p: &Self::Protocol,
            io: &mut T,
            resp: Self::Response,
        ) -> io::Result<()>
        where
            T: AsyncWrite + Unpin + Send,
        {
            #[cfg(not(feature = "tracing"))]
            let _ = p;
            #[cfg(feature = "tracing")]
            tracing::trace!(protocol = %p, summary = %resp.summary(), "encoding piying response");
            let envelope = PiyingWireResponseEnvelope {
                magic: WIRE_MAGIC,
                version: WIRE_VERSION,
                response: resp,
            };
            let payload = rkyv::to_bytes::<rancor::Error>(&envelope)
                .map_err(|e| io_invalid_data(e.to_string()))?;
            write_frame(io, &payload, self.response_size_maximum, "response").await
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::remote::wire::WireActorId;
        use libp2p::request_response::Codec;

        const PROTOCOL: StreamProtocol = StreamProtocol::new("/test/rkyv");

        fn test_actor_id() -> WireActorId {
            WireActorId {
                sequence_id: 7,
                peer_id_bytes: vec![1, 2, 3, 4],
            }
        }

        #[tokio::test]
        async fn request_envelope_roundtrip() {
            let request = SwarmRequest::Tell {
                actor_id: test_actor_id(),
                actor_remote_id: "actor".into(),
                message_remote_id: "message".into(),
                payload: vec![1, 2, 3],
                mailbox_timeout: None,
                immediate: false,
            };
            let mut codec = PiyingRkyvCodec::new(&Config::default());
            let mut cursor = futures::io::Cursor::new(Vec::new());
            codec
                .write_request(&PROTOCOL, &mut cursor, request)
                .await
                .unwrap();
            cursor.set_position(0);
            let request = codec.read_request(&PROTOCOL, &mut cursor).await.unwrap();
            assert_eq!(request.summary(), "Tell actor::message payload=3B");
        }

        #[tokio::test]
        async fn response_envelope_roundtrip() {
            let mut codec = PiyingRkyvCodec::new(&Config::default());
            let mut cursor = futures::io::Cursor::new(Vec::new());
            codec
                .write_response(&PROTOCOL, &mut cursor, SwarmResponse::Tell(Ok(())))
                .await
                .unwrap();
            cursor.set_position(0);
            let response = codec.read_response(&PROTOCOL, &mut cursor).await.unwrap();
            assert_eq!(response.summary(), "Tell ok");
        }

        #[tokio::test]
        async fn frame_preserves_v2_bytes_and_checks_limits_before_io() {
            let mut cursor = futures::io::Cursor::new(Vec::new());
            let err = write_frame(&mut cursor, b"abc", 2, "response")
                .await
                .unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
            assert!(cursor.get_ref().is_empty());
            write_frame(&mut cursor, b"abc", 3, "response")
                .await
                .unwrap();
            assert_eq!(cursor.get_ref(), b"THSP\x02\x00\x03\x00\x00\x00abc");
            let mut header = &cursor.get_ref()[..10];
            let err = read_frame(&mut header, 2, "response").await.unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
            let mut truncated = &cursor.get_ref()[..12];
            let err = read_frame(&mut truncated, 3, "response").await.unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        }

        #[tokio::test]
        async fn frame_rejects_bad_magic() {
            let mut header = [0u8; 10];
            header[..4].copy_from_slice(b"BAD!");
            header[4..6].copy_from_slice(&WIRE_VERSION.to_le_bytes());
            let mut cursor = futures::io::Cursor::new(header);
            assert!(
                read_frame(&mut cursor, 1024, "request")
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("bad magic")
            );
        }

        #[tokio::test]
        async fn frame_rejects_unsupported_version() {
            let mut header = [0u8; 10];
            header[..4].copy_from_slice(&WIRE_MAGIC);
            header[4..6].copy_from_slice(&1u16.to_le_bytes());
            let mut cursor = futures::io::Cursor::new(header);
            assert!(
                read_frame(&mut cursor, 1024, "request")
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("unsupported wire version")
            );
        }
    }
}

#[cfg(feature = "rkyv-codec")]
pub use rkyv_transport::PiyingRkyvCodec;

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[cfg(all(feature = "serde-codec", not(feature = "rkyv-codec")))]
mod serde_tests {
    use super::*;

    #[test]
    fn serde_encode_decode_roundtrip() {
        let value: u64 = 12345;
        let bytes = value.encode().unwrap();
        let decoded = u64::decode(&bytes).unwrap();
        assert_eq!(decoded, 12345);
    }

    #[test]
    fn serde_decode_bad_bytes_returns_error() {
        let result = u64::decode(&[0xFF, 0xFF]);
        assert!(result.is_err());
    }
}

#[cfg(test)]
#[cfg(feature = "rkyv-codec")]
mod rkyv_tests {
    use super::*;

    #[test]
    fn rkyv_encode_decode_roundtrip() {
        let value: u64 = 12345;
        let bytes = value.encode().unwrap();
        let decoded = u64::decode(&bytes).unwrap();
        assert_eq!(decoded, 12345);
    }

    #[test]
    fn rkyv_decode_bad_bytes_returns_error() {
        let result = u64::decode(&[0xFF, 0xFF]);
        assert!(result.is_err());
    }
}
