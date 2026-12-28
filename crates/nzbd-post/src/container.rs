//! Which media container a file's first bytes announce, and the extension it
//! goes by. The final rename and the publication check share this table: a
//! file one of them publishes as media must be named as media by the other,
//! because an importer selects files by extension.

/// Bytes the table looks at. ISO 9660 has the furthest signature, at 0x8001.
pub(crate) const HEAD_BYTES: usize = 0x8006;

/// `ftyp` brands of still images (HEIF, AVIF, Canon raw), not of video.
const IMAGE_BRANDS: &[&[u8; 4]] = &[
    b"heic", b"heix", b"heim", b"heis", b"hevc", b"hevx", b"hevm", b"hevs", b"mif1", b"msf1",
    b"avif", b"avis", b"crx ",
];

const ASF_HEADER: &[u8] = &[
    0x30, 0x26, 0xb2, 0x75, 0x8e, 0x66, 0xcf, 0x11, 0xa6, 0xd9, 0x00, 0xaa, 0x00, 0x62, 0xce, 0x6c,
];
/// The stream type an ASF file declares for video.
const ASF_VIDEO: &[u8] = &[
    0xc0, 0xef, 0x19, 0xbc, 0x4d, 0x5b, 0xcf, 0x11, 0xa8, 0xfd, 0x00, 0x80, 0x5f, 0x5c, 0x44, 0x2b,
];

/// The usual extension of the container `head` starts, if it is a known one.
pub(crate) fn extension(head: &[u8]) -> Option<&'static str> {
    let at = |offset: usize, magic: &[u8]| head.get(offset..offset + magic.len()) == Some(magic);
    let synced = |first: usize, packet: usize| (0..3).all(|n| at(first + n * packet, &[0x47]));
    if at(0, &[0x1a, 0x45, 0xdf, 0xa3]) {
        return ebml_extension(head);
    }
    if at(4, b"ftyp") {
        // Any other brand is an MP4: writers use dozens, and new ones appear.
        let brand = head.get(8..12)?;
        return match brand {
            b"M4A " => Some("m4a"),
            b"M4B " => Some("m4b"),
            b"qt  " => Some("mov"),
            _ if IMAGE_BRANDS.iter().any(|image| *image == brand) => None,
            _ => Some("mp4"),
        };
    }
    if at(0, b"RIFF") && at(8, b"AVI ") {
        return Some("avi");
    }
    if at(0, b"RIFF") && at(8, b"WAVE") {
        return Some("wav");
    }
    if at(0, ASF_HEADER) {
        let video = head.windows(ASF_VIDEO.len()).any(|w| w == ASF_VIDEO);
        return Some(if video { "wmv" } else { "wma" });
    }
    if synced(0, 188) {
        return Some("ts");
    }
    // Blu-ray packets carry a four-byte timecode before each sync byte.
    if synced(4, 192) {
        return Some("m2ts");
    }
    if at(0, &[0x00, 0x00, 0x01, 0xba]) {
        return Some("mpg");
    }
    if at(0x8001, b"CD001") {
        return Some("iso");
    }
    if at(0, b"fLaC") {
        return Some("flac");
    }
    if at(0, b"OggS") {
        return Some("ogg");
    }
    at(0, b"ID3").then_some("mp3")
}

/// Matroska and WebM share a signature; the header's DocType tells them apart.
fn ebml_extension(bytes: &[u8]) -> Option<&'static str> {
    fn vint(bytes: &[u8], at: &mut usize) -> Option<usize> {
        let first = *bytes.get(*at)?;
        let n = first.leading_zeros() as usize + 1;
        if n > 8 {
            return None;
        }
        let mut value = usize::from(first & (0xff >> n));
        *at += 1;
        for _ in 1..n {
            value = value
                .checked_mul(256)?
                .checked_add(usize::from(*bytes.get(*at)?))?;
            *at += 1;
        }
        Some(value)
    }
    let mut at = 4;
    let size = vint(bytes, &mut at)?;
    let end = at.checked_add(size)?;
    let bytes = bytes.get(..end)?;
    while at < end {
        let start = at;
        let id_len = bytes.get(at)?.leading_zeros() as usize + 1;
        if id_len > 4 {
            return None;
        }
        at = at.checked_add(id_len)?;
        let id = bytes.get(start..at)?;
        let len = vint(bytes, &mut at)?;
        let data = bytes.get(at..at.checked_add(len)?)?;
        if id == [0x42, 0x82] {
            return match data {
                b"matroska" => Some("mkv"),
                b"webm" => Some("webm"),
                _ => None,
            };
        }
        at += len;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_known_container_has_its_extension() {
        let packets = |first: usize, size: usize| {
            let mut head = vec![0u8; first + size * 3];
            for n in 0..3 {
                head[first + n * size] = 0x47;
            }
            head
        };
        let mut disc = vec![0u8; HEAD_BYTES];
        disc[0x8001..].copy_from_slice(b"CD001");
        let video = [ASF_HEADER, b"....", ASF_VIDEO].concat();
        let cases: Vec<(Vec<u8>, Option<&str>)> = vec![
            (
                b"\x1a\x45\xdf\xa3\x8b\x42\x82\x88matroska".to_vec(),
                Some("mkv"),
            ),
            (
                b"\x1a\x45\xdf\xa3\x87\x42\x82\x84webm".to_vec(),
                Some("webm"),
            ),
            (b"\x00\x00\x00\x14ftypdby1".to_vec(), Some("mp4")),
            (b"\x00\x00\x00\x14ftypqt  ".to_vec(), Some("mov")),
            (b"\x00\x00\x00\x14ftypM4A ".to_vec(), Some("m4a")),
            (b"\x00\x00\x00\x14ftypM4B ".to_vec(), Some("m4b")),
            (b"\x00\x00\x00\x14ftypheic".to_vec(), None),
            (b"\x00\x00\x00\x14ftyp".to_vec(), None),
            (b"RIFF\x00\x00\x00\x00AVI ".to_vec(), Some("avi")),
            (b"RIFF\x00\x00\x00\x00WAVE".to_vec(), Some("wav")),
            (video, Some("wmv")),
            (ASF_HEADER.to_vec(), Some("wma")),
            (packets(0, 188), Some("ts")),
            (packets(4, 192), Some("m2ts")),
            (b"\x00\x00\x01\xba".to_vec(), Some("mpg")),
            (disc, Some("iso")),
            (b"fLaC".to_vec(), Some("flac")),
            (b"OggS".to_vec(), Some("ogg")),
            (b"ID3".to_vec(), Some("mp3")),
            (b"Rar!\x1a\x07\x00".to_vec(), None),
            (b"PK\x03\x04".to_vec(), None),
            (b"plain text".to_vec(), None),
            (Vec::new(), None),
        ];
        for (head, expected) in cases {
            let shown = String::from_utf8_lossy(&head[..head.len().min(24)]).into_owned();
            assert_eq!(extension(&head), expected, "{shown:?}");
        }
    }
}
