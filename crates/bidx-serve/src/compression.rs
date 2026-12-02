//! HTTP response compression negotiation and encoding.
//!
//! The serving API opts into compression only when the client advertises
//! support through `Accept-Encoding`, the response is a compressible
//! content type, and the body is at least the configured threshold.
//! `Vary: Accept-Encoding` is emitted whenever compression is considered so
//! shared caches do not serve a compressed body to an unsupported client.

/// Content codings supported by the server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContentCoding {
    Identity,
    Gzip,
    Zstd,
}

impl ContentCoding {
    pub fn as_str(self) -> &'static str {
        match self {
            ContentCoding::Identity => "identity",
            ContentCoding::Gzip => "gzip",
            ContentCoding::Zstd => "zstd",
        }
    }
}

/// Choose the strongest coding the client accepts. Server preference is
/// zstd, then gzip, then identity.
pub fn negotiate(header: Option<&str>) -> ContentCoding {
    let Some(h) = header else {
        return ContentCoding::Identity;
    };
    let mut gzip = false;
    let mut zstd = false;
    for part in h.split(',') {
        let mut it = part.trim().split(';');
        let name = it.next().unwrap_or("").trim().to_ascii_lowercase();
        let mut q = 1.0f32;
        for param in it {
            let param = param.trim();
            if let Some(v) = param.strip_prefix("q=") {
                q = v.parse().unwrap_or(0.0);
            }
        }
        if q <= 0.0 {
            continue;
        }
        match name.as_str() {
            "zstd" => zstd = true,
            "gzip" | "x-gzip" => gzip = true,
            _ => {}
        }
    }
    if zstd {
        ContentCoding::Zstd
    } else if gzip {
        ContentCoding::Gzip
    } else {
        ContentCoding::Identity
    }
}

/// True when a response content type is worth compressing.
pub fn compressible_content_type(content_type: &str) -> bool {
    content_type.starts_with("application/json")
        || content_type.starts_with("text/")
        || content_type == "application/octet-stream"
}

/// Result of applying compression to a response body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompressedBody {
    pub coding: ContentCoding,
    pub body: Vec<u8>,
}

/// Compress `body` when the negotiated coding is not identity.
pub fn compress(
    coding: ContentCoding,
    body: &[u8],
    zstd_level: i32,
) -> std::io::Result<CompressedBody> {
    match coding {
        ContentCoding::Identity => Ok(CompressedBody {
            coding,
            body: body.to_vec(),
        }),
        ContentCoding::Gzip => {
            use flate2::write::GzEncoder;
            use flate2::Compression;
            use std::io::Write;
            let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
            enc.write_all(body)?;
            Ok(CompressedBody {
                coding,
                body: enc.finish()?,
            })
        }
        ContentCoding::Zstd => Ok(CompressedBody {
            coding,
            body: zstd::stream::encode_all(body, zstd_level)?,
        }),
    }
}

/// Apply the configured threshold and negotiated coding to a body.
pub fn maybe_compress(
    enabled: bool,
    min_bytes: usize,
    zstd_level: i32,
    accept_encoding: Option<&str>,
    content_type: &str,
    body: &[u8],
) -> std::io::Result<CompressedBody> {
    if !enabled || body.len() < min_bytes || !compressible_content_type(content_type) {
        return Ok(CompressedBody {
            coding: ContentCoding::Identity,
            body: body.to_vec(),
        });
    }
    let coding = negotiate(accept_encoding);
    compress(coding, body, zstd_level)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn negotiate_prefers_zstd_and_honors_q_values_and_aliases() {
        assert_eq!(negotiate(None), ContentCoding::Identity);
        assert_eq!(negotiate(Some("gzip")), ContentCoding::Gzip);
        assert_eq!(negotiate(Some("x-gzip")), ContentCoding::Gzip);
        assert_eq!(negotiate(Some("gzip, zstd")), ContentCoding::Zstd);
        assert_eq!(negotiate(Some("gzip;q=1.0, zstd;q=0.5")), ContentCoding::Zstd);
        assert_eq!(negotiate(Some("gzip;q=0, zstd;q=0")), ContentCoding::Identity);
        assert_eq!(negotiate(Some("br")), ContentCoding::Identity);
        assert_eq!(negotiate(Some("*;q=1")), ContentCoding::Identity);
        assert_eq!(negotiate(Some("gzip;q=bogus")), ContentCoding::Identity);
    }

    #[test]
    fn compressible_content_types_cover_json_text_and_binary() {
        assert!(compressible_content_type("application/json"));
        assert!(compressible_content_type("text/plain; charset=utf-8"));
        assert!(compressible_content_type("application/octet-stream"));
        assert!(!compressible_content_type("image/png"));
    }

    #[test]
    fn compress_roundtrips_gzip_zstd_and_identity() {
        let payload = br#"{"hello":"world","n":12345}"#;
        for coding in [
            ContentCoding::Identity,
            ContentCoding::Gzip,
            ContentCoding::Zstd,
        ] {
            let out = compress(coding, payload, 3).unwrap();
            assert_eq!(out.coding, coding);
            let decoded = match coding {
                ContentCoding::Identity => out.body.clone(),
                ContentCoding::Gzip => {
                    use flate2::read::GzDecoder;
                    use std::io::Read;
                    let mut d = GzDecoder::new(&out.body[..]);
                    let mut v = Vec::new();
                    d.read_to_end(&mut v).unwrap();
                    v
                }
                ContentCoding::Zstd => zstd::stream::decode_all(&out.body[..]).unwrap(),
            };
            assert_eq!(decoded, payload);
        }
    }

    #[test]
    fn maybe_compress_honors_enable_threshold_and_content_type() {
        let body = vec![b'x'; 4096];
        let out = maybe_compress(false, 1, 3, Some("gzip"), "application/json", &body).unwrap();
        assert_eq!(out.coding, ContentCoding::Identity);
        assert_eq!(out.body, body);

        let out = maybe_compress(true, 8192, 3, Some("gzip"), "application/json", &body).unwrap();
        assert_eq!(out.coding, ContentCoding::Identity);

        let out = maybe_compress(true, 1, 3, Some("gzip"), "image/png", &body).unwrap();
        assert_eq!(out.coding, ContentCoding::Identity);

        let out = maybe_compress(true, 1, 3, Some("gzip"), "application/json", &body).unwrap();
        assert_eq!(out.coding, ContentCoding::Gzip);
        assert!(out.body.len() < body.len());

        let out = maybe_compress(true, 1, 3, Some("zstd"), "application/json", &body).unwrap();
        assert_eq!(out.coding, ContentCoding::Zstd);
        assert_eq!(zstd::stream::decode_all(&out.body[..]).unwrap(), body);
    }

    #[test]
    fn coding_names_are_stable() {
        assert_eq!(ContentCoding::Identity.as_str(), "identity");
        assert_eq!(ContentCoding::Gzip.as_str(), "gzip");
        assert_eq!(ContentCoding::Zstd.as_str(), "zstd");
    }
}