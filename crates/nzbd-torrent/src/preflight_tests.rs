use super::*;
use sha1::{Digest, Sha1};
use std::net::Ipv4Addr;
use std::panic::{catch_unwind, AssertUnwindSafe};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};

const REPLACEMENTS: &[u8] = &[0, b':', b'0', b'9', b'd', b'e', b'i', b'l', 0xff];
const INSERTIONS: &[u8] = &[0, b':', b'0', b'd', b'e', b'i', b'l', 0xff];

fn bencode_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(bytes.len().to_string().as_bytes());
    out.push(b':');
    out.extend_from_slice(bytes);
}

fn single_file_info(name: &[u8]) -> Vec<u8> {
    single_file_info_with_geometry(name, 1, 16_384, &[0; 20])
}

fn unnamed_single_file_info() -> Vec<u8> {
    let mut info = vec![b'd'];
    bencode_bytes(&mut info, b"length");
    info.extend_from_slice(b"i1e");
    bencode_bytes(&mut info, b"piece length");
    info.extend_from_slice(b"i16384e");
    bencode_bytes(&mut info, b"pieces");
    bencode_bytes(&mut info, &[0; 20]);
    info.push(b'e');
    info
}

fn private_single_file_info(name: &[u8]) -> Vec<u8> {
    let mut info = single_file_info(name);
    info.pop();
    bencode_bytes(&mut info, b"private");
    info.extend_from_slice(b"i1ee");
    info
}

fn single_file_info_with_geometry(
    name: &[u8],
    length: u64,
    piece_length: u32,
    pieces: &[u8],
) -> Vec<u8> {
    let mut info = vec![b'd'];
    bencode_bytes(&mut info, b"length");
    info.extend_from_slice(format!("i{length}e").as_bytes());
    bencode_bytes(&mut info, b"name");
    bencode_bytes(&mut info, name);
    bencode_bytes(&mut info, b"piece length");
    info.extend_from_slice(format!("i{piece_length}e").as_bytes());
    bencode_bytes(&mut info, b"pieces");
    bencode_bytes(&mut info, pieces);
    info.push(b'e');
    info
}

fn metainfo(info: &[u8]) -> Vec<u8> {
    let mut torrent = vec![b'd'];
    bencode_bytes(&mut torrent, b"info");
    torrent.extend_from_slice(info);
    torrent.push(b'e');
    torrent
}

fn metainfo_with_announce(info: &[u8], announce: &[u8]) -> Vec<u8> {
    let mut torrent = vec![b'd'];
    bencode_bytes(&mut torrent, b"announce");
    bencode_bytes(&mut torrent, announce);
    bencode_bytes(&mut torrent, b"info");
    torrent.extend_from_slice(info);
    torrent.push(b'e');
    torrent
}

fn metainfo_with_announce_list(info: &[u8], trackers: &[Vec<u8>]) -> Vec<u8> {
    let mut torrent = vec![b'd'];
    bencode_bytes(&mut torrent, b"announce-list");
    torrent.push(b'l');
    for tracker in trackers {
        torrent.push(b'l');
        bencode_bytes(&mut torrent, tracker);
        torrent.push(b'e');
    }
    torrent.push(b'e');
    bencode_bytes(&mut torrent, b"info");
    torrent.extend_from_slice(info);
    torrent.push(b'e');
    torrent
}

fn v1_metainfo(name: &[u8]) -> Vec<u8> {
    metainfo(&single_file_info(name))
}

fn v2_metainfo(hybrid: bool) -> Vec<u8> {
    let mut info = b"d9:file treede12:meta versioni2e4:name2:v212:piece lengthi16384e".to_vec();
    if hybrid {
        bencode_bytes(&mut info, b"pieces");
        bencode_bytes(&mut info, &[0; 20]);
    }
    info.push(b'e');
    metainfo(&info)
}

fn multi_file_info(
    root: Option<&[u8]>,
    path: &[&[u8]],
    attr: Option<&[u8]>,
    symlink_path: Option<&[&[u8]]>,
) -> Vec<u8> {
    let mut file = vec![b'd'];
    if let Some(attr) = attr {
        bencode_bytes(&mut file, b"attr");
        bencode_bytes(&mut file, attr);
    }
    bencode_bytes(&mut file, b"length");
    file.extend_from_slice(b"i1e");
    bencode_bytes(&mut file, b"path");
    file.push(b'l');
    for component in path {
        bencode_bytes(&mut file, component);
    }
    file.push(b'e');
    if let Some(symlink_path) = symlink_path {
        bencode_bytes(&mut file, b"symlink path");
        file.push(b'l');
        for component in symlink_path {
            bencode_bytes(&mut file, component);
        }
        file.push(b'e');
    }
    file.push(b'e');

    let mut info = vec![b'd'];
    bencode_bytes(&mut info, b"files");
    info.push(b'l');
    info.extend_from_slice(&file);
    info.push(b'e');
    if let Some(root) = root {
        bencode_bytes(&mut info, b"name");
        bencode_bytes(&mut info, root);
    }
    bencode_bytes(&mut info, b"piece length");
    info.extend_from_slice(b"i16384e");
    bencode_bytes(&mut info, b"pieces");
    bencode_bytes(&mut info, &[0; 20]);
    info.push(b'e');
    info
}

fn multi_file_info_many(root: &[u8], paths: &[&[&[u8]]]) -> Vec<u8> {
    let mut info = vec![b'd'];
    bencode_bytes(&mut info, b"files");
    info.push(b'l');
    for path in paths {
        info.push(b'd');
        bencode_bytes(&mut info, b"length");
        info.extend_from_slice(b"i1e");
        bencode_bytes(&mut info, b"path");
        info.push(b'l');
        for component in *path {
            bencode_bytes(&mut info, component);
        }
        info.extend_from_slice(b"ee");
    }
    info.push(b'e');
    bencode_bytes(&mut info, b"name");
    bencode_bytes(&mut info, root);
    bencode_bytes(&mut info, b"piece length");
    info.extend_from_slice(b"i16384e");
    bencode_bytes(&mut info, b"pieces");
    bencode_bytes(&mut info, &[0; 20]);
    info.push(b'e');
    info
}

fn multi_file_info_with_lengths(lengths: &[u64]) -> Vec<u8> {
    let mut info = vec![b'd'];
    bencode_bytes(&mut info, b"files");
    info.push(b'l');
    for (index, length) in lengths.iter().enumerate() {
        info.push(b'd');
        bencode_bytes(&mut info, b"length");
        info.extend_from_slice(format!("i{length}e").as_bytes());
        bencode_bytes(&mut info, b"path");
        info.push(b'l');
        bencode_bytes(&mut info, format!("file-{index}").as_bytes());
        info.extend_from_slice(b"ee");
    }
    info.push(b'e');
    bencode_bytes(&mut info, b"name");
    bencode_bytes(&mut info, b"release");
    bencode_bytes(&mut info, b"piece length");
    info.extend_from_slice(b"i16384e");
    bencode_bytes(&mut info, b"pieces");
    bencode_bytes(&mut info, &[0; 20]);
    info.push(b'e');
    info
}

#[derive(Debug, Default, PartialEq, Eq)]
struct MutationOutcomes {
    accepted: usize,
    rejected: usize,
}

impl MutationOutcomes {
    fn record(&mut self, result: Result<bool, TorrentError>) {
        if result.is_ok() {
            self.accepted += 1;
        } else {
            self.rejected += 1;
        }
    }
}

fn assert_preflight_does_not_panic(case: &str, bytes: &[u8], outcomes: &mut MutationOutcomes) {
    let result = catch_unwind(AssertUnwindSafe(|| {
        validate_metainfo_contract(bytes, false)
    }));
    assert!(result.is_ok(), "preflight panicked for {case}: {bytes:?}");
    outcomes.record(result.unwrap());
}

#[test]
fn bounded_mutation_corpus_never_panics_preflight() {
    let seeds = [
        ("v1", v1_metainfo(b"payload.bin"), (306, 1_489)),
        ("v2", v2_metainfo(false), (0, 1_396)),
        ("hybrid", v2_metainfo(true), (0, 1_985)),
    ];

    for (seed_name, seed, (accepted, rejected)) in seeds {
        let mut outcomes = MutationOutcomes::default();
        for end in 0..=seed.len() {
            assert_preflight_does_not_panic(
                &format!("{seed_name}/truncate/{end}"),
                &seed[..end],
                &mut outcomes,
            );
        }

        for position in 0..seed.len() {
            for replacement in REPLACEMENTS {
                let mut mutated = seed.clone();
                mutated[position] = *replacement;
                assert_preflight_does_not_panic(
                    &format!("{seed_name}/replace/{position}/{replacement}"),
                    &mutated,
                    &mut outcomes,
                );
            }

            let mut deleted = seed.clone();
            deleted.remove(position);
            assert_preflight_does_not_panic(
                &format!("{seed_name}/delete/{position}"),
                &deleted,
                &mut outcomes,
            );
        }

        for position in 0..=seed.len() {
            for insertion in INSERTIONS {
                let mut mutated = seed.clone();
                mutated.insert(position, *insertion);
                assert_preflight_does_not_panic(
                    &format!("{seed_name}/insert/{position}/{insertion}"),
                    &mutated,
                    &mut outcomes,
                );
            }
        }
        assert_eq!(
            outcomes,
            MutationOutcomes { accepted, rejected },
            "{seed_name} mutation disposition changed; review the exact cases before updating this snapshot"
        );
    }
}

#[test]
fn every_truncated_v1_metainfo_is_rejected() {
    let seed = v1_metainfo(b"payload.bin");
    assert!(validate_metainfo_contract(&seed, false).is_ok());
    for end in 0..seed.len() {
        assert!(
            validate_metainfo_contract(&seed[..end], false).is_err(),
            "truncated metainfo was accepted at byte {end}"
        );
    }
}

#[test]
fn scanner_only_treats_direct_info_keys_as_version_markers() {
    let framed = v1_metainfo(b"meta version pieces d4:infoe ../escape");
    assert_eq!(
        MetainfoVersionScanner::new(&framed).scan().unwrap(),
        (true, false)
    );

    assert!(matches!(
        validate_metainfo_version(&v2_metainfo(false)),
        Err(TorrentError::UnsupportedV2Metainfo)
    ));
    assert!(matches!(
        validate_metainfo_version(&v2_metainfo(true)),
        Err(TorrentError::UnsupportedHybridMetainfo)
    ));
}

fn nested_value_metainfo(depth: usize) -> Vec<u8> {
    let mut torrent = b"d1:x".to_vec();
    torrent.extend(std::iter::repeat_n(b'l', depth));
    torrent.extend_from_slice(b"0:");
    torrent.extend(std::iter::repeat_n(b'e', depth));
    bencode_bytes(&mut torrent, b"info");
    torrent.extend_from_slice(&single_file_info(b"payload.bin"));
    torrent.push(b'e');
    torrent
}

#[test]
fn scanner_enforces_structural_bounds_and_exact_root() {
    assert!(MetainfoVersionScanner::new(&nested_value_metainfo(128))
        .scan()
        .is_ok());
    assert!(MetainfoVersionScanner::new(&nested_value_metainfo(129))
        .scan()
        .is_err());

    let overflow = format!("d1:x{}:4:infodee", usize::MAX).into_bytes();
    assert!(MetainfoVersionScanner::new(&overflow).scan().is_err());

    let mut duplicate_info = v1_metainfo(b"payload.bin");
    duplicate_info.pop();
    bencode_bytes(&mut duplicate_info, b"info");
    duplicate_info.extend_from_slice(&single_file_info(b"second.bin"));
    duplicate_info.push(b'e');
    assert!(MetainfoVersionScanner::new(&duplicate_info).scan().is_err());

    let mut trailing = v1_metainfo(b"payload.bin");
    trailing.push(b'e');
    assert!(MetainfoVersionScanner::new(&trailing).scan().is_err());
}

#[test]
fn adapter_owns_portable_single_file_path_rejection() {
    for component in [
        &b""[..],
        &b"."[..],
        &b".."[..],
        &b"../escape"[..],
        &b"sub/escape"[..],
        &b"sub\\escape"[..],
        &b"/absolute"[..],
        &b"\\\\server\\share"[..],
        &b"C:escape"[..],
        &b"nul\0name"[..],
        &b"bad-utf8-\xff"[..],
    ] {
        assert!(
            matches!(
                validate_metainfo_contract(&v1_metainfo(component), false),
                Err(TorrentError::UnsafeMetainfoPath(_))
            ),
            "unsafe single-file component was accepted: {component:?}"
        );
    }
    assert!(validate_metainfo_contract(&v1_metainfo(b"payload.bin"), false).is_ok());
}

#[test]
fn adapter_rejects_windows_device_aliases_and_reserved_characters() {
    for component in [
        &b"CON"[..],
        &b"con.txt"[..],
        &b"NUL .log"[..],
        &b"COM1"[..],
        "com\u{00b9}.txt".as_bytes(),
        &b"LPT9.bin"[..],
        &b"CONIN$"[..],
        &b"payload:stream"[..],
        &b"question?.mkv"[..],
        &b"quote\".mkv"[..],
        &b"control-\x1f.mkv"[..],
        &b"trailing."[..],
        &b"trailing "[..],
    ] {
        assert!(
            matches!(
                validate_metainfo_contract(&v1_metainfo(component), false),
                Err(TorrentError::UnsafeMetainfoPath(_))
            ),
            "Windows-unsafe component was accepted: {component:?}"
        );
    }

    for component in [
        &b"console.txt"[..],
        &b"com0.bin"[..],
        &b"com10.bin"[..],
        &b"lpt0.bin"[..],
        &b"auxiliary.mkv"[..],
        &b"space inside.mkv"[..],
    ] {
        assert!(
            validate_metainfo_contract(&v1_metainfo(component), false).is_ok(),
            "portable component was rejected: {component:?}"
        );
    }
}

#[test]
fn portable_component_limit_is_encoded_bytes_not_scalar_count() {
    let at_limit = "日".repeat(MAX_TORRENT_PATH_COMPONENT_BYTES / 3);
    assert_eq!(at_limit.chars().count(), 85);
    assert_eq!(at_limit.len(), MAX_TORRENT_PATH_COMPONENT_BYTES);
    assert!(validate_metainfo_contract(&v1_metainfo(at_limit.as_bytes()), false).is_ok());

    let over_limit = format!("{at_limit}日");
    assert_eq!(over_limit.chars().count(), 86);
    assert_eq!(over_limit.len(), MAX_TORRENT_PATH_COMPONENT_BYTES + 3);
    assert!(matches!(
        validate_metainfo_contract(&v1_metainfo(over_limit.as_bytes()), false),
        Err(TorrentError::PathComponentTooLong { size, limit })
            if size == MAX_TORRENT_PATH_COMPONENT_BYTES + 3
                && limit == MAX_TORRENT_PATH_COMPONENT_BYTES
    ));
}

#[test]
fn private_metainfo_discovery_policy_fails_closed_when_dht_is_live() {
    let bytes = metainfo_with_announce(
        &private_single_file_info(b"payload.bin"),
        b"https://tracker.example/announce",
    );
    assert!(matches!(
        validate_metainfo_admission(&bytes, false, true),
        Err(TorrentError::PrivateMetainfoWithDht)
    ));
    assert!(validate_metainfo_admission(&bytes, false, false).is_ok());
    assert!(validate_metainfo_admission(&v1_metainfo(b"public.bin"), false, true).is_ok());
}

#[test]
fn adapter_owns_checked_v1_piece_geometry() {
    let engine_piece_length = u32::MAX;
    let engine_piece_count = 16_384_u64;
    let engine_chunks_per_piece = u64::from(engine_piece_length).div_ceil(RQBIT_CHUNK_BYTES);
    let engine_chunk_overflow = single_file_info_with_geometry(
        b"payload.bin",
        u64::from(engine_piece_length) * engine_piece_count,
        engine_piece_length,
        &vec![0; engine_piece_count as usize * 20],
    );
    for (case, info) in [
        (
            "zero piece length",
            single_file_info_with_geometry(b"payload.bin", 1, 0, &[0; 20]),
        ),
        (
            "zero aggregate length",
            single_file_info_with_geometry(b"payload.bin", 0, 16_384, &[]),
        ),
        (
            "partial SHA-1",
            single_file_info_with_geometry(b"payload.bin", 1, 16_384, &[0; 19]),
        ),
        (
            "too many hashes",
            single_file_info_with_geometry(b"payload.bin", 1, 16_384, &[0; 40]),
        ),
        (
            "too few hashes",
            single_file_info_with_geometry(b"payload.bin", 16_385, 16_384, &[0; 20]),
        ),
        (
            "aggregate length overflow",
            multi_file_info_with_lengths(&[i64::MAX as u64, i64::MAX as u64, 2]),
        ),
        ("rqbit chunk count overflow", engine_chunk_overflow),
    ] {
        let result = validate_metainfo_contract(&metainfo(&info), false);
        assert!(
            matches!(result, Err(TorrentError::InvalidMetainfoGeometry(_))),
            "{case}: {result:?}"
        );
    }

    let two_pieces = single_file_info_with_geometry(b"payload.bin", 16_385, 16_384, &[0; 40]);
    assert!(validate_metainfo_contract(&metainfo(&two_pieces), false).is_ok());
    let zero_length_sidecar = multi_file_info_with_lengths(&[0, 1]);
    assert!(validate_metainfo_contract(&metainfo(&zero_length_sidecar), false).is_ok());

    let maximum_engine_chunks = single_file_info_with_geometry(
        b"payload.bin",
        u64::from(engine_piece_length) * (engine_piece_count - 1)
            + (engine_chunks_per_piece - 1) * RQBIT_CHUNK_BYTES,
        engine_piece_length,
        &vec![0; engine_piece_count as usize * 20],
    );
    assert!(validate_metainfo_contract(&metainfo(&maximum_engine_chunks), false).is_ok());
}

#[test]
fn adapter_owns_multi_file_root_component_and_symlink_rejection() {
    let safe = metainfo(&multi_file_info(
        Some(b"release"),
        &[b"sub", b"payload.bin"],
        None,
        None,
    ));
    assert!(validate_metainfo_contract(&safe, false).is_ok());

    let cases = [
        multi_file_info(None, &[b"payload.bin"], None, None),
        multi_file_info(Some(b"C:release"), &[b"payload.bin"], None, None),
        multi_file_info(Some(b"NUL"), &[b"payload.bin"], None, None),
        multi_file_info(Some(b"release"), &[b"payload:stream"], None, None),
        multi_file_info(Some(b"release"), &[], None, None),
        multi_file_info(Some(b"release"), &[b"sub", b""], None, None),
        multi_file_info(
            Some(b"release"),
            &[b"payload.bin"],
            Some(b"l"),
            Some(&[b"target"]),
        ),
        multi_file_info(
            Some(b"release"),
            &[b"payload.bin"],
            None,
            Some(&[b"target"]),
        ),
    ];
    for info in cases {
        assert!(matches!(
            validate_metainfo_contract(&metainfo(&info), false),
            Err(TorrentError::UnsafeMetainfoPath(_))
        ));
    }
}

#[test]
fn adapter_rejects_rqbits_shared_fallback_for_unnamed_single_file_torrents() {
    let bytes = metainfo(&unnamed_single_file_info());
    let parsed = parsed_info(&bytes);
    let fallback = parsed
        .info
        .iter_file_details()
        .unwrap()
        .next()
        .unwrap()
        .filename
        .to_string()
        .unwrap();
    assert_eq!(fallback, "torrent-content");

    assert!(matches!(
        validate_metainfo_contract(&bytes, false),
        Err(TorrentError::UnsafeMetainfoPath(
            "torrent metainfo must declare an explicit payload name"
        ))
    ));
}

fn parsed_info(bytes: &[u8]) -> librqbit::TorrentMetaV1<librqbit::ByteBuf<'_>> {
    librqbit::torrent_from_bytes(bytes).unwrap()
}

#[test]
fn proposal_admission_constants_and_input_boundaries_are_pinned() {
    assert_eq!(DEFAULT_MAX_METAINFO_BYTES, 10 * 1024 * 1024);
    assert_eq!(MIN_CONFIGURED_MAX_METAINFO_BYTES, 1024 * 1024);
    assert_eq!(MAX_CONFIGURED_MAX_METAINFO_BYTES, 100 * 1024 * 1024);
    assert_eq!(MAX_TORRENT_SOURCE_REDIRECTS, 5);
    assert_eq!(
        DEFAULT_TORRENT_SOURCE_CONNECT_TIMEOUT,
        Duration::from_secs(10)
    );
    assert_eq!(
        DEFAULT_TORRENT_SOURCE_TOTAL_TIMEOUT,
        Duration::from_secs(30)
    );
    assert_eq!(MAX_MAGNET_URI_BYTES, 16 * 1024);
    assert_eq!(MAX_TORRENT_FILES, 100_000);
    assert_eq!(MAX_TORRENT_RELATIVE_PATH_BYTES, 4 * 1024);
    assert_eq!(MAX_TORRENT_PATH_COMPONENT_BYTES, 255);
    assert_eq!(MAX_TORRENT_PATH_BYTES, 16 * 1024 * 1024);
    assert_eq!(MAX_INITIAL_PEERS, 80);
    assert_eq!(MAX_TRACKERS_PER_TORRENT, 64);
    assert_eq!(MAX_TRACKER_URL_BYTES, 2 * 1024);

    assert!(validate_metainfo_size_with_limit(
        DEFAULT_MAX_METAINFO_BYTES,
        DEFAULT_MAX_METAINFO_BYTES
    )
    .is_ok());
    assert!(matches!(
        validate_metainfo_size_with_limit(
            DEFAULT_MAX_METAINFO_BYTES + 1,
            DEFAULT_MAX_METAINFO_BYTES
        ),
        Err(TorrentError::MetainfoTooLarge { .. })
    ));
    assert!(validate_magnet_size(MAX_MAGNET_URI_BYTES).is_ok());
    assert!(matches!(
        validate_magnet_size(MAX_MAGNET_URI_BYTES + 1),
        Err(TorrentError::MagnetTooLong { .. })
    ));

    let component_at_limit = vec![b'a'; MAX_TORRENT_PATH_COMPONENT_BYTES];
    assert!(validate_metainfo_contract(&v1_metainfo(&component_at_limit), false).is_ok());
    let component_over_limit = vec![b'a'; MAX_TORRENT_PATH_COMPONENT_BYTES + 1];
    assert!(matches!(
        validate_metainfo_contract(&v1_metainfo(&component_over_limit), false),
        Err(TorrentError::PathComponentTooLong {
            size: 256,
            limit: 255
        })
    ));
}

#[test]
fn path_inventory_limits_fail_at_the_first_excess_byte_or_file() {
    let bytes = metainfo(&multi_file_info(
        Some(b"root"),
        &[b"sub", b"payload.bin"],
        None,
        None,
    ));
    let metainfo = parsed_info(&bytes);
    let projected_path_bytes = b"root/sub/payload.bin".len();

    assert!(validate_metainfo_paths_with_limits(
        &metainfo.info,
        MetainfoPathLimits {
            files: 1,
            relative_path_bytes: projected_path_bytes,
            all_path_bytes: projected_path_bytes,
        },
    )
    .is_ok());

    assert!(matches!(
        validate_metainfo_paths_with_limits(
            &metainfo.info,
            MetainfoPathLimits {
                files: 0,
                relative_path_bytes: usize::MAX,
                all_path_bytes: usize::MAX,
            },
        ),
        Err(TorrentError::TooManyFiles { count: 1, limit: 0 })
    ));
    assert!(matches!(
        validate_metainfo_paths_with_limits(
            &metainfo.info,
            MetainfoPathLimits {
                files: 1,
                relative_path_bytes: projected_path_bytes - 1,
                all_path_bytes: usize::MAX,
            },
        ),
        Err(TorrentError::PathTooLong { .. })
    ));
    assert!(matches!(
        validate_metainfo_paths_with_limits(
            &metainfo.info,
            MetainfoPathLimits {
                files: 1,
                relative_path_bytes: usize::MAX,
                all_path_bytes: projected_path_bytes - 1,
            },
        ),
        Err(TorrentError::PathMetadataTooLarge { .. })
    ));
}

#[test]
fn magnet_preflight_reads_exact_topics_instead_of_substrings() {
    let hex = "00".repeat(20);
    let base32 = "A".repeat(32);
    assert!(validate_magnet_contract(&format!("magnet:?xt=urn:btih:{hex}"), false).is_ok());
    let base32_magnet = format!("MAGNET:?xt=urn:btih:{base32}");
    assert!(validate_magnet_contract(&base32_magnet, false).is_ok());
    assert!(librqbit::Magnet::parse(&base32_magnet).is_ok());

    let lowercase_base32 = "a".repeat(32);
    let lowercase_magnet = format!("magnet:?xt=urn:btih:{lowercase_base32}");
    let normalized = validate_magnet_contract(&lowercase_magnet, false).unwrap();
    assert!(normalized.contains(&"A".repeat(32)));
    assert!(librqbit::Magnet::parse(&normalized).is_ok());

    let marker_in_display = format!("magnet:?xt=urn:btih:{hex}&dn=urn%3Abtmh%3Anot-a-topic");
    assert!(validate_magnet_contract(&marker_in_display, false).is_ok());
    let marker_in_tracker = format!(
        "magnet:?xt=urn:btih:{hex}&tr=https%3A%2F%2Ftracker.example%2Furn%3Abtmh%3Aignored"
    );
    assert!(validate_magnet_contract(&marker_in_tracker, false).is_ok());
}

#[test]
fn indexed_or_case_varied_magnet_keys_match_pinned_rqbit_behavior() {
    let hex = "00".repeat(20);
    for key in ["XT", "Xt", "xt.1"] {
        let magnet = format!("magnet:?{key}=urn:btih:{hex}");
        assert!(matches!(
            validate_magnet_contract(&magnet, false),
            Err(TorrentError::InvalidMagnet(_))
        ));
        assert!(librqbit::Magnet::parse(&magnet).is_err());
    }

    let indexed_selection = format!("magnet:?xt=urn:btih:{hex}&so.1=0-4000000000");
    let normalized = validate_magnet_contract(&indexed_selection, false).unwrap();
    assert!(librqbit::Magnet::parse(&normalized)
        .unwrap()
        .get_select_only()
        .is_none());

    let indexed_tracker =
        format!("magnet:?xt=urn:btih:{hex}&tr.1=https%3A%2F%2Ftracker.example%2Fannounce");
    let normalized = validate_magnet_contract(&indexed_tracker, false).unwrap();
    assert!(librqbit::Magnet::parse(&normalized)
        .unwrap()
        .trackers
        .is_empty());
}

#[test]
fn magnet_preflight_names_format_version_and_proxy_failures() {
    let hex = "00".repeat(20);
    let v2 = format!("urn:btmh:1220{}", "00".repeat(32));
    assert!(matches!(
        validate_magnet_contract(&format!("magnet:?xt={v2}"), false),
        Err(TorrentError::UnsupportedV2Magnet)
    ));
    assert!(matches!(
        validate_magnet_contract(&format!("magnet:?xt=urn:btih:{hex}&xt={v2}"), false),
        Err(TorrentError::UnsupportedHybridMagnet)
    ));

    for magnet in [
        "https://example.test/file.torrent".to_owned(),
        format!("magnet://host?xt=urn:btih:{hex}"),
        format!("magnet:/path?xt=urn:btih:{hex}"),
        "magnet:?dn=missing-topic".to_owned(),
        "magnet:?xt=urn:btih:short".to_owned(),
        format!("magnet:?xt=urn:btih:{}", "Z".repeat(40)),
        format!("magnet:?XT=urn:btih:{hex}"),
        format!("magnet:?xt=URN:BTIH:{hex}"),
        // rqbit 8.1.1 panics after decoding this advertised base32 Id32
        // length to 35 bytes and copying it into a 32-byte destination.
        format!("magnet:?xt=urn:btmh:1220{}", "A".repeat(56)),
        format!("magnet:?xt=urn:btmh:1220{}", "g".repeat(64)),
        format!("magnet:?xt=urn:unknown:{hex}&xt=urn:btih:{hex}"),
        format!("magnet:?xt=urn:btih:{hex}&so=0-4000000000"),
        format!("magnet:?xt=urn:btih:{hex}&xt=urn:btih:{hex}"),
    ] {
        assert!(
            matches!(
                validate_magnet_contract(&magnet, false),
                Err(TorrentError::InvalidMagnet(_))
            ),
            "invalid magnet was accepted: {magnet}"
        );
    }

    let udp = format!("magnet:?xt=urn:btih:{hex}&tr=udp%3A%2F%2F127.0.0.1%3A1%2Fannounce");
    assert!(matches!(
        validate_magnet_contract(&udp, true),
        Err(TorrentError::ProxyWithUdpTracker)
    ));
}

#[test]
fn tracker_preflight_rejects_inputs_the_engine_would_silently_drop() {
    for tracker in [
        &b"not-a-url"[..],
        &b"wss://tracker.example/announce"[..],
        &b"udp://tracker.example/announce"[..],
        &b"http://tracker.example:0/announce"[..],
        &b"udp://tracker.example:0/announce"[..],
        &b"udp:/announce"[..],
        &b"https://\xff/announce"[..],
    ] {
        let result = validate_metainfo_contract(
            &metainfo_with_announce(&single_file_info(b"payload.bin"), tracker),
            false,
        );
        assert!(
            matches!(result, Err(TorrentError::InvalidTracker(_))),
            "invalid tracker was accepted: {}",
            String::from_utf8_lossy(tracker)
        );
    }

    let hex = "00".repeat(20);
    for tracker in [
        "not-a-url",
        "wss%3A%2F%2Ftracker.example%2Fannounce",
        "udp%3A%2F%2Ftracker.example%2Fannounce",
        "https%3A%2F%2Ftracker.example%3A0%2Fannounce",
        "udp%3A%2F%2Ftracker.example%3A0%2Fannounce",
    ] {
        assert!(matches!(
            validate_magnet_contract(&format!("magnet:?xt=urn:btih:{hex}&tr={tracker}"), false),
            Err(TorrentError::InvalidTracker(_))
        ));
    }
    assert!(validate_magnet_contract(&format!("magnet:?xt=urn:btih:{hex}&tr="), false).is_ok());

    for tracker in [
        &b""[..],
        &b"http://tracker.example/announce"[..],
        &b"https://tracker.example/announce"[..],
        &b"udp://tracker.example:6969/announce"[..],
    ] {
        assert!(validate_metainfo_contract(
            &metainfo_with_announce(&single_file_info(b"payload.bin"), tracker),
            false
        )
        .is_ok());
    }

    assert!(matches!(
        validate_metainfo_contract(
            &metainfo_with_announce(&private_single_file_info(b"payload.bin"), b""),
            false,
        ),
        Err(TorrentError::PrivateTrackerCount(0))
    ));
}

#[test]
fn tracker_fanout_and_url_length_fail_at_the_first_excess() {
    let trackers = (0..=MAX_TRACKERS_PER_TORRENT)
        .map(|index| format!("https://tracker-{index}.example/announce").into_bytes())
        .collect::<Vec<_>>();
    assert!(validate_metainfo_contract(
        &metainfo_with_announce_list(
            &single_file_info(b"payload.bin"),
            &trackers[..MAX_TRACKERS_PER_TORRENT],
        ),
        false,
    )
    .is_ok());
    assert!(matches!(
        validate_metainfo_contract(
            &metainfo_with_announce_list(&single_file_info(b"payload.bin"), &trackers),
            false,
        ),
        Err(TorrentError::TooManyTrackers {
            count,
            limit: MAX_TRACKERS_PER_TORRENT,
        }) if count == MAX_TRACKERS_PER_TORRENT + 1
    ));

    let tracker_at_limit = format!(
        "https://tracker.example/{}",
        "a".repeat(MAX_TRACKER_URL_BYTES - "https://tracker.example/".len())
    );
    assert_eq!(tracker_at_limit.len(), MAX_TRACKER_URL_BYTES);
    assert!(validate_tracker_url(tracker_at_limit.as_bytes()).is_ok());
    assert!(matches!(
        validate_tracker_url(format!("{tracker_at_limit}a").as_bytes()),
        Err(TorrentError::TrackerUrlTooLong {
            size,
            limit: MAX_TRACKER_URL_BYTES,
        }) if size == MAX_TRACKER_URL_BYTES + 1
    ));

    let hex = "00".repeat(20);
    let magnet = |count: usize| {
        let mut magnet = format!("magnet:?xt=urn:btih:{hex}");
        for index in 0..count {
            magnet.push_str(&format!(
                "&tr=https%3A%2F%2Ftracker-{index}.example%2Fannounce"
            ));
        }
        magnet
    };
    assert!(validate_magnet_contract(&magnet(MAX_TRACKERS_PER_TORRENT), false).is_ok());
    assert!(matches!(
        validate_magnet_contract(&magnet(MAX_TRACKERS_PER_TORRENT + 1), false),
        Err(TorrentError::TooManyTrackers {
            count,
            limit: MAX_TRACKERS_PER_TORRENT,
        }) if count == MAX_TRACKERS_PER_TORRENT + 1
    ));
}

#[test]
fn adapter_rejects_exact_and_portable_case_path_collisions() {
    let exact = metainfo(&multi_file_info_many(
        b"release",
        &[&[b"disc", b"movie.mkv"], &[b"disc", b"movie.mkv"]],
    ));
    assert!(matches!(
        validate_metainfo_contract(&exact, false),
        Err(TorrentError::PathCollision)
    ));

    let case = metainfo(&multi_file_info_many(
        b"release",
        &[&[b"Disc", b"Movie.mkv"], &[b"disc", b"movie.MKV"]],
    ));
    assert!(matches!(
        validate_metainfo_contract(&case, false),
        Err(TorrentError::PathCollision)
    ));

    let distinct = metainfo(&multi_file_info_many(
        b"release",
        &[&[b"disc-1", b"movie.mkv"], &[b"disc-2", b"movie.mkv"]],
    ));
    assert!(validate_metainfo_contract(&distinct, false).is_ok());
}

#[test]
fn adapter_rejects_canonically_equivalent_unicode_path_collisions() {
    let composed = "Caf\u{e9}.mkv".as_bytes();
    let decomposed = "cafe\u{301}.mkv".as_bytes();
    let composed_path: &[&[u8]] = &[b"Disc", composed];
    let decomposed_path: &[&[u8]] = &[b"disc", decomposed];
    let collision = metainfo(&multi_file_info_many(
        b"release",
        &[composed_path, decomposed_path],
    ));
    assert!(matches!(
        validate_metainfo_contract(&collision, false),
        Err(TorrentError::PathCollision)
    ));

    let distinct_accent = "cafe\u{300}.mkv".as_bytes();
    let distinct_path: &[&[u8]] = &[b"disc", distinct_accent];
    let distinct = metainfo(&multi_file_info_many(
        b"release",
        &[composed_path, distinct_path],
    ));
    assert!(validate_metainfo_contract(&distinct, false).is_ok());

    for (left, right) in [
        ("ΣΑΣ.mkv", "σας.mkv"),
        ("ſong.mkv", "song.mkv"),
        ("ı.mkv", "i.mkv"),
        ("ﬁle.mkv", "file.mkv"),
        ("ß.mkv", "SS.mkv"),
    ] {
        let left_path: &[&[u8]] = &[b"disc", left.as_bytes()];
        let right_path: &[&[u8]] = &[b"disc", right.as_bytes()];
        let collision = metainfo(&multi_file_info_many(b"release", &[left_path, right_path]));
        assert!(matches!(
            validate_metainfo_contract(&collision, false),
            Err(TorrentError::PathCollision)
        ));
    }

    let left_path: &[&[u8]] = &[b"disc", "Ｆ.mkv".as_bytes()];
    let right_path: &[&[u8]] = &[b"disc", b"f.mkv"];
    let distinct = metainfo(&multi_file_info_many(b"release", &[left_path, right_path]));
    assert!(validate_metainfo_contract(&distinct, false).is_ok());
}

#[test]
fn adapter_rejects_case_and_nfc_alias_pairs_before_storage() {
    let upper_case_path: &[&[u8]] = &[b"CaseProbe"];
    let lower_case_path: &[&[u8]] = &[b"caseprobe"];
    let case_collision = metainfo(&multi_file_info_many(
        b"release",
        &[upper_case_path, lower_case_path],
    ));
    assert!(matches!(
        validate_metainfo_contract(&case_collision, false),
        Err(TorrentError::PathCollision)
    ));

    let composed_path: &[&[u8]] = &["Caf\u{e9}Probe".as_bytes()];
    let decomposed_path: &[&[u8]] = &["Cafe\u{301}Probe".as_bytes()];
    let unicode_collision = metainfo(&multi_file_info_many(
        b"release",
        &[composed_path, decomposed_path],
    ));
    assert!(matches!(
        validate_metainfo_contract(&unicode_collision, false),
        Err(TorrentError::PathCollision)
    ));
}

#[test]
fn adapter_rejects_file_directory_path_collisions_in_either_order() {
    let file: &[&[u8]] = &[b"Disc"];
    let child: &[&[u8]] = &[b"disc", b"track.bin"];
    for paths in [&[file, child][..], &[child, file][..]] {
        let collision = metainfo(&multi_file_info_many(b"Release", paths));
        assert!(matches!(
            validate_metainfo_contract(&collision, false),
            Err(TorrentError::PathCollision)
        ));
    }

    let sibling_one: &[&[u8]] = &[b"disc-one", b"track.bin"];
    let sibling_two: &[&[u8]] = &[b"disc-two", b"track.bin"];
    let distinct = metainfo(&multi_file_info_many(
        b"release",
        &[sibling_one, sibling_two],
    ));
    assert!(validate_metainfo_contract(&distinct, false).is_ok());
}

#[test]
fn adapter_rejects_existing_payload_path_type_conflicts() {
    let single_root = tempfile::tempdir().unwrap();
    std::fs::create_dir(single_root.path().join("payload.bin")).unwrap();
    assert!(matches!(
        validate_existing_filesystem_paths(
            &v1_metainfo(b"payload.bin"),
            single_root.path(),
            PayloadLayout::SharedRoot
        ),
        Err(TorrentError::ExistingPathType(
            "a payload leaf is not a regular file"
        ))
    ));

    let multi_root = tempfile::tempdir().unwrap();
    std::fs::write(multi_root.path().join("release"), b"not a directory").unwrap();
    let nested = metainfo(&multi_file_info(
        Some(b"release"),
        &[b"sub", b"payload.bin"],
        None,
        None,
    ));
    assert!(matches!(
        validate_existing_filesystem_paths(&nested, multi_root.path(), PayloadLayout::SharedRoot),
        Err(TorrentError::ExistingPathType(
            "a payload prefix is not a directory"
        ))
    ));

    let resumable_root = tempfile::tempdir().unwrap();
    std::fs::write(resumable_root.path().join("payload.bin"), [0]).unwrap();
    assert!(validate_existing_filesystem_paths(
        &v1_metainfo(b"payload.bin"),
        resumable_root.path(),
        PayloadLayout::SharedRoot
    )
    .is_ok());
}

fn push_test_integer(output: &mut Vec<u8>, value: usize) {
    output.push(b'i');
    output.extend_from_slice(value.to_string().as_bytes());
    output.push(b'e');
}

fn push_repeated_test_byte(output: &mut Vec<u8>, byte: u8, count: usize) {
    output.extend_from_slice(count.to_string().as_bytes());
    output.push(b':');
    output.resize(output.len() + count, byte);
}

fn metainfo_with_file_count(file_count: usize) -> Vec<u8> {
    let mut output = Vec::with_capacity(file_count.saturating_mul(40));
    output.extend_from_slice(b"d4:infod5:filesl");
    for index in 0..file_count {
        output.extend_from_slice(b"d6:lengthi1e4:pathl");
        bencode_bytes(&mut output, format!("{index:06}.bin").as_bytes());
        output.extend_from_slice(b"ee");
    }
    output.extend_from_slice(b"e4:name4:bulk12:piece length");
    push_test_integer(&mut output, file_count);
    output.extend_from_slice(b"6:pieces20:");
    output.extend_from_slice(&[0; 20]);
    output.extend_from_slice(b"ee");
    output
}

fn metainfo_with_total_size(total_size: usize) -> Vec<u8> {
    let mut info = b"d6:lengthi1e4:name11:payload.bin12:piece lengthi1e6:pieces20:".to_vec();
    info.extend_from_slice(&[0; 20]);
    info.push(b'e');

    let fixed_size = b"d7:comment".len() + b"4:info".len() + info.len() + b"e".len();
    let minimum_size = fixed_size
        .checked_add(2)
        .expect("fixture overhead must fit in usize");
    assert!(
        total_size >= minimum_size,
        "requested metainfo size is too small for the fixture"
    );

    let padding_size = (1..=usize::MAX.to_string().len())
        .find_map(|digits| {
            let overhead = fixed_size.checked_add(digits)?.checked_add(1)?;
            let padding_size = total_size.checked_sub(overhead)?;
            (padding_size.to_string().len() == digits).then_some(padding_size)
        })
        .expect("requested metainfo size must admit a decimal string length");

    let mut output = Vec::with_capacity(total_size);
    output.extend_from_slice(b"d7:comment");
    push_repeated_test_byte(&mut output, b'x', padding_size);
    output.extend_from_slice(b"4:info");
    output.extend_from_slice(&info);
    output.push(b'e');
    assert_eq!(output.len(), total_size);
    output
}

#[test]
fn exact_file_inventory_limit_is_accepted_and_first_excess_is_named() {
    let at_limit = metainfo_with_file_count(MAX_TORRENT_FILES);
    assert!(at_limit.len() < DEFAULT_MAX_METAINFO_BYTES);
    assert!(matches!(
        validate_metainfo_contract(&at_limit, false),
        Ok(false)
    ));

    let over_limit = metainfo_with_file_count(MAX_TORRENT_FILES + 1);
    assert!(over_limit.len() < DEFAULT_MAX_METAINFO_BYTES);
    assert!(matches!(
        validate_metainfo_contract(&over_limit, false),
        Err(TorrentError::TooManyFiles { count, limit })
            if count == MAX_TORRENT_FILES + 1 && limit == MAX_TORRENT_FILES
    ));
}

#[test]
fn exact_default_metainfo_size_is_accepted_and_first_excess_is_named() {
    let at_limit = metainfo_with_total_size(DEFAULT_MAX_METAINFO_BYTES);
    assert!(matches!(
        validate_metainfo_contract(&at_limit, false),
        Ok(false)
    ));

    let mut over_limit = at_limit;
    // Keep the document intentionally malformed after the extra byte: this
    // proves the size ceiling is enforced before any parse-order decision.
    over_limit.push(b'e');
    assert!(matches!(
        validate_metainfo_contract(&over_limit, false),
        Err(TorrentError::MetainfoTooLarge { size, limit })
            if size == DEFAULT_MAX_METAINFO_BYTES + 1
                && limit == DEFAULT_MAX_METAINFO_BYTES
    ));
}

#[test]
fn exact_magnet_uri_limit_is_accepted_and_first_excess_is_named() {
    const VALID_V1_PREFIX: &str =
        "magnet:?xt=urn:btih:0000000000000000000000000000000000000000&dn=";

    let mut at_limit = String::from(VALID_V1_PREFIX);
    at_limit.push_str(&"a".repeat(MAX_MAGNET_URI_BYTES - at_limit.len()));
    assert_eq!(at_limit.len(), MAX_MAGNET_URI_BYTES);
    assert!(validate_magnet_contract(&at_limit, false).is_ok());

    let mut over_limit = at_limit;
    over_limit.push('a');
    assert!(matches!(
        validate_magnet_contract(&over_limit, false),
        Err(TorrentError::MagnetTooLong { size, limit })
            if size == MAX_MAGNET_URI_BYTES + 1 && limit == MAX_MAGNET_URI_BYTES
    ));
}

#[test]
fn display_safe_errors_drop_control_bytes_and_separate_a_truncated_token() {
    // `split_whitespace` does not split on non-whitespace control bytes, so the
    // normalizer has to strip them itself and drop a token that was nothing but
    // control bytes instead of emitting an empty word.
    assert_eq!(
        display_safe_error("visible\u{7}context \u{1}\u{2} tail"),
        "visiblecontext tail"
    );

    // Truncation that starts on a later token still separates it from the text
    // already accepted and still ends on the truncation marker.
    let overflow = display_safe_error(&format!(
        "head {}",
        "x".repeat(DISPLAY_SAFE_ERROR_MAX_BYTES)
    ));
    assert!(overflow.starts_with("head x"));
    assert_eq!(overflow.len(), DISPLAY_SAFE_ERROR_MAX_BYTES);
    assert!(overflow.ends_with(ERROR_TRUNCATION_MARKER));
}

#[test]
fn redacted_urls_keep_ipv6_authorities_and_name_hostless_and_windows_forms() {
    // An IPv6 authority keeps exactly one pair of brackets, so the surviving
    // origin is still a parseable URL.
    let ipv6 = display_safe_error("tracker=https://alice:secret@[2001:db8::1]:8080/announce?key=x");
    assert_eq!(ipv6, "tracker=https://[2001:db8::1]:8080/<redacted>");
    assert!(url::Url::parse(ipv6.trim_start_matches("tracker=")).is_ok());

    // A `://` token that carries no authority cannot be reduced to a safe
    // origin, so the whole value disappears instead of leaking its path.
    assert_eq!(
        display_safe_error("socket=unix:///run/nzbd/private.sock"),
        "socket=<redacted-url>"
    );

    // Windows absolute paths are redacted like POSIX ones even though their
    // drive prefix also looks like a `key:value` separator.
    assert_eq!(
        display_safe_error("open C:\\Users\\alice\\payload.bin failed"),
        "open <redacted-path> failed"
    );

    // A drive letter alone is not a path, so a `X:` token that carries no
    // separator keeps its diagnostic value instead of being over-redacted.
    assert_eq!(
        display_safe_error("engine C:relative done"),
        "engine C:relative done"
    );
}

#[test]
fn proxy_urls_name_syntax_authority_and_credential_character_failures() {
    for (url, reason) in [
        ("not-a-url", "URL is not valid"),
        ("http://127.0.0.1:1080", "URL scheme must be socks5"),
        ("socks5://127.0.0.1", "URL must contain a host and port"),
    ] {
        let proxy = TorrentProxyConfig {
            url: url.into(),
            ..Default::default()
        };
        assert!(
            matches!(proxy.engine_url(), Err(TorrentError::InvalidProxy(named)) if named == reason),
            "{url} was not rejected as {reason:?}"
        );
    }

    // Credentials are placed in the URL userinfo, so anything outside the
    // URL-unreserved set is rejected instead of being percent-encoded into a
    // different credential than the operator configured.
    for (username, password) in [("al ice", "hunter2"), ("alice", "hunt@r2")] {
        let proxy = TorrentProxyConfig {
            url: "socks5://127.0.0.1:1080".into(),
            username: Some(username.into()),
            password: Some(password.into()),
        };
        assert!(matches!(
            proxy.engine_url(),
            Err(TorrentError::InvalidProxy(
                "credentials may contain only URL-unreserved ASCII characters"
            ))
        ));
    }
}

#[test]
fn existing_path_preflight_reports_parse_and_root_name_failures() {
    let root = tempfile::tempdir().unwrap();
    assert!(matches!(
        validate_existing_filesystem_paths(b"not bencode", root.path(), PayloadLayout::SharedRoot),
        Err(TorrentError::Engine(_))
    ));

    let non_utf8_root = metainfo(&multi_file_info(
        Some(b"\xff\xfe"),
        &[b"payload.bin"],
        None,
        None,
    ));
    assert!(matches!(
        validate_existing_filesystem_paths(&non_utf8_root, root.path(), PayloadLayout::SharedRoot),
        Err(TorrentError::UnsafeMetainfoPath(
            "path components must contain valid UTF-8"
        ))
    ));
}

#[test]
fn existing_path_preflight_stops_at_a_missing_prefix_and_walks_existing_ones() {
    let nested = metainfo(&multi_file_info(
        Some(b"release"),
        &[b"sub", b"payload.bin"],
        None,
        None,
    ));

    // A missing multi-file root proves no deeper existing symlink can exist,
    // so the walk stops before touching any component below it.
    let missing_root = tempfile::tempdir().unwrap();
    assert!(validate_existing_filesystem_paths(
        &nested,
        missing_root.path(),
        PayloadLayout::SharedRoot
    )
    .is_ok());

    // When the root and the intermediate directory both exist the walk keeps
    // checking each interior component as a directory and the leaf as a file.
    let existing_root = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(existing_root.path().join("release").join("sub")).unwrap();
    assert!(validate_existing_filesystem_paths(
        &nested,
        existing_root.path(),
        PayloadLayout::SharedRoot
    )
    .is_ok());

    // The leaf keeps its own type check once every prefix already exists.
    std::fs::create_dir(
        existing_root
            .path()
            .join("release")
            .join("sub")
            .join("payload.bin"),
    )
    .unwrap();
    assert!(matches!(
        validate_existing_filesystem_paths(
            &nested,
            existing_root.path(),
            PayloadLayout::SharedRoot
        ),
        Err(TorrentError::ExistingPathType(
            "a payload leaf is not a regular file"
        ))
    ));

    // An intermediate directory that turned into a regular file is named as a
    // prefix conflict rather than being followed.
    let file_prefix = tempfile::tempdir().unwrap();
    std::fs::create_dir(file_prefix.path().join("release")).unwrap();
    std::fs::write(file_prefix.path().join("release").join("sub"), [0]).unwrap();
    assert!(matches!(
        validate_existing_filesystem_paths(&nested, file_prefix.path(), PayloadLayout::SharedRoot),
        Err(TorrentError::ExistingPathType(
            "a payload prefix is not a directory"
        ))
    ));
}

#[test]
fn path_components_reject_platform_separators_and_invalid_utf8() {
    for component in [b"a/b".as_slice(), b"a\\b".as_slice()] {
        assert!(matches!(
            validate_path_component(component),
            Err(TorrentError::UnsafeMetainfoPath(
                "path components cannot contain platform separators"
            ))
        ));
    }

    // These bytes clear every byte-level rule above the UTF-8 check, so the
    // decode is what has to reject them.
    assert!(matches!(
        validate_path_component(b"\xff\xfe"),
        Err(TorrentError::UnsafeMetainfoPath(
            "path components must contain valid UTF-8"
        ))
    ));
}

#[test]
fn scanner_rejects_truncated_and_overflowing_info_dictionaries() {
    // The info dictionary ends where the input does, so the key scan itself has
    // to fail instead of reading past the buffer.
    assert!(matches!(
        validate_metainfo_version(b"d4:infod"),
        Err(TorrentError::Engine(message)) if message == "metainfo is truncated"
    ));

    // A declared byte-string length larger than the address space must fail on
    // the length arithmetic, before it is used to slice the buffer.
    assert!(matches!(
        validate_metainfo_version(b"d4:infod99999999999999999999:xe"),
        Err(TorrentError::Engine(message))
            if message == "metainfo byte string length overflows"
    ));

    // An info dictionary with no direct keys declares neither version marker,
    // so the scanner exits its key loop cleanly and leaves the rejection to the
    // metainfo parser rather than guessing a version.
    assert!(validate_metainfo_version(b"d4:infodee").is_ok());
    assert!(matches!(
        validate_metainfo_contract(b"d4:infodee", false),
        Err(TorrentError::Engine(_))
    ));
}

#[test]
fn base32_magnet_topics_are_validated_and_normalized_to_uppercase() {
    const LOWER_BASE32: &str = "abcdefghijklmnopqrstuvwxyz234567";

    // A 32-character base32 btih is accepted and normalized so the same
    // torrent is never admitted twice under two spellings, while every other
    // parameter is carried through unchanged.
    let normalized = validate_magnet_contract(
        &format!("magnet:?xt=urn:btih:{LOWER_BASE32}&dn=release-name"),
        false,
    )
    .expect("lowercase base32 btih");
    assert!(!normalized.contains(LOWER_BASE32));
    let parsed = url::Url::parse(&normalized).expect("normalized magnet stays a URI");
    assert_eq!(
        parsed
            .query_pairs()
            .map(|(key, value)| (key.into_owned(), value.into_owned()))
            .collect::<Vec<_>>(),
        vec![
            (
                "xt".to_owned(),
                format!("urn:btih:{}", LOWER_BASE32.to_ascii_uppercase())
            ),
            ("dn".to_owned(), "release-name".to_owned()),
        ]
    );

    // Base32 accepts only letters and the digits 2-7; `1` and `8` are excluded
    // by the alphabet even though they are alphanumeric.
    for hash in [
        "1bcdefghijklmnopqrstuvwxyz234567",
        "8bcdefghijklmnopqrstuvwxyz234567",
    ] {
        assert!(matches!(
            validate_magnet_contract(&format!("magnet:?xt=urn:btih:{hash}"), false),
            Err(TorrentError::InvalidMagnet(
                "btih must be 40 hexadecimal or 32 base32 characters"
            ))
        ));
    }
}

#[test]
fn magnet_preflight_rejects_input_that_is_not_a_uri() {
    assert!(matches!(
        validate_magnet_contract("magnet", false),
        Err(TorrentError::InvalidMagnet("URI syntax is not valid"))
    ));
}

#[test]
fn engine_rate_conversion_rounds_and_fails_closed_on_unusable_input() {
    assert_eq!(mib_per_second_to_bps(1.0), 1024 * 1024);
    assert_eq!(mib_per_second_to_bps(0.5), 512 * 1024);
    // rqbit reports a float, so the conversion rounds rather than truncating.
    assert_eq!(mib_per_second_to_bps(1.0 / (1024.0 * 1024.0) * 1.5), 2);

    for unusable in [0.0, -1.0, f64::NAN, f64::NEG_INFINITY] {
        assert_eq!(mib_per_second_to_bps(unusable), 0);
    }
}

#[test]
fn existing_path_preflight_rejects_components_the_engine_cannot_project() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("release")).unwrap();

    // The root exists, so the walk reaches the per-component decode instead of
    // stopping at a missing prefix. A component that carries a separator can
    // never be projected into one portable name.
    let separator = metainfo(&multi_file_info(
        Some(b"release"),
        &[b"sub/payload.bin"],
        None,
        None,
    ));
    assert!(matches!(
        validate_existing_filesystem_paths(&separator, root.path(), PayloadLayout::SharedRoot),
        Err(TorrentError::UnsafeMetainfoPath(
            "components must be portable UTF-8 names without traversal or separators"
        ))
    ));

    let traversal = metainfo(&multi_file_info(
        Some(b"release"),
        &[b"..", b"escape.bin"],
        None,
        None,
    ));
    assert!(matches!(
        validate_existing_filesystem_paths(&traversal, root.path(), PayloadLayout::SharedRoot),
        Err(TorrentError::UnsafeMetainfoPath(
            "components must be portable UTF-8 names without traversal or separators"
        ))
    ));
}

#[cfg(unix)]
#[test]
fn existing_path_preflight_fails_closed_on_an_unreadable_prefix() {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::tempdir().unwrap();
    let release = root.path().join("release");
    std::fs::create_dir(&release).unwrap();
    std::fs::set_permissions(&release, std::fs::Permissions::from_mode(0o000)).unwrap();

    // A process with CAP_DAC_OVERRIDE (root in most containers) can still walk
    // the directory, which would make the assertion below meaningless.
    let denied = std::fs::symlink_metadata(release.join("probe"))
        .err()
        .is_some_and(|error| error.kind() != std::io::ErrorKind::NotFound);

    if denied {
        let nested = metainfo(&multi_file_info(
            Some(b"release"),
            &[b"sub", b"payload.bin"],
            None,
            None,
        ));
        // An unreadable prefix is not evidence that the payload path is absent,
        // so it must surface as an error rather than as a clean walk.
        assert!(matches!(
            validate_existing_filesystem_paths(&nested, root.path(), PayloadLayout::SharedRoot),
            Err(TorrentError::Engine(_))
        ));
    }

    std::fs::set_permissions(&release, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(denied, "test process bypassed directory permissions");
}

fn peer_handshake(info_hash: [u8; 20]) -> Vec<u8> {
    let mut handshake = Vec::with_capacity(68);
    handshake.push(19);
    handshake.extend_from_slice(b"BitTorrent protocol");
    let mut reserved = [0_u8; 8];
    reserved[5] = 0x10;
    handshake.extend_from_slice(&reserved);
    handshake.extend_from_slice(&info_hash);
    handshake.extend_from_slice(b"-NZ0001-DHTMETATEST1");
    assert_eq!(handshake.len(), 68);
    handshake
}

fn peer_extended_message(extension_id: u8, payload: &[u8]) -> Vec<u8> {
    let length = u32::try_from(payload.len() + 2).unwrap();
    let mut message = Vec::with_capacity(payload.len() + 6);
    message.extend_from_slice(&length.to_be_bytes());
    message.push(20);
    message.push(extension_id);
    message.extend_from_slice(payload);
    message
}

async fn read_peer_message(stream: &mut TcpStream) -> Vec<u8> {
    let mut length = [0_u8; 4];
    stream.read_exact(&mut length).await.unwrap();
    let mut message = vec![0_u8; u32::from_be_bytes(length) as usize];
    stream.read_exact(&mut message).await.unwrap();
    message
}

fn peer_metadata_extension_id(payload: &[u8]) -> Option<u8> {
    let marker = b"11:ut_metadatai";
    let start = payload
        .windows(marker.len())
        .position(|window| window == marker)?
        + marker.len();
    let end = payload[start..].iter().position(|byte| *byte == b'e')? + start;
    std::str::from_utf8(&payload[start..end]).ok()?.parse().ok()
}

async fn serve_metadata_peer(listener: TcpListener, info: Vec<u8>, info_hash: [u8; 20]) {
    let (mut stream, _) = listener.accept().await.unwrap();
    let mut incoming_handshake = [0_u8; 68];
    stream.read_exact(&mut incoming_handshake).await.unwrap();
    assert_eq!(&incoming_handshake[28..48], &info_hash);
    stream.write_all(&peer_handshake(info_hash)).await.unwrap();

    let extended_handshake = format!("d1:md11:ut_metadatai1ee13:metadata_sizei{}ee", info.len());
    stream
        .write_all(&peer_extended_message(0, extended_handshake.as_bytes()))
        .await
        .unwrap();
    let response_extension_id = tokio::time::timeout(Duration::from_secs(5), async {
        let mut response_extension_id = None;
        loop {
            let request = read_peer_message(&mut stream).await;
            if request.starts_with(&[20, 0]) {
                response_extension_id = peer_metadata_extension_id(&request[2..]);
            }
            if request.starts_with(&[20, 1]) {
                break response_extension_id
                    .expect("client did not advertise a ut_metadata extension id");
            }
        }
    })
    .await
    .expect("metadata request was not received");

    let mut response =
        format!("d8:msg_typei1e5:piecei0e10:total_sizei{}ee", info.len()).into_bytes();
    response.extend_from_slice(&info);
    stream
        .write_all(&peer_extended_message(response_extension_id, &response))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
}

fn dht_transaction_id(packet: &[u8]) -> [u8; 2] {
    let marker = b"1:t2:";
    let start = packet
        .windows(marker.len())
        .position(|window| window == marker)
        .expect("DHT request did not contain a two-byte transaction id")
        + marker.len();
    [packet[start], packet[start + 1]]
}

fn compact_ipv4(address: SocketAddr) -> [u8; 6] {
    let SocketAddr::V4(address) = address else {
        panic!("loopback DHT fixture requires IPv4");
    };
    let mut compact = [0_u8; 6];
    compact[..4].copy_from_slice(&address.ip().octets());
    compact[4..].copy_from_slice(&address.port().to_be_bytes());
    compact
}

fn dht_response(
    transaction: [u8; 2],
    node_id: [u8; 20],
    node: SocketAddr,
    peer: Option<SocketAddr>,
) -> Vec<u8> {
    let mut response = b"d1:rd2:id20:".to_vec();
    response.extend_from_slice(&node_id);
    if let Some(peer) = peer {
        response.extend_from_slice(b"5:token4:test6:valuesl6:");
        response.extend_from_slice(&compact_ipv4(peer));
        response.extend_from_slice(b"ee");
    } else {
        response.extend_from_slice(b"5:nodes26:");
        response.extend_from_slice(&node_id);
        response.extend_from_slice(&compact_ipv4(node));
        response.push(b'e');
    }
    response.extend_from_slice(b"1:t2:");
    response.extend_from_slice(&transaction);
    response.extend_from_slice(b"1:y1:re");
    response
}

async fn serve_dht_node(
    socket: UdpSocket,
    node_id: [u8; 20],
    expected_info_hash: [u8; 20],
    metadata_peer: SocketAddr,
) -> bool {
    let node = socket.local_addr().unwrap();
    let mut packet = [0_u8; 2048];
    let mut saw_get_peers = false;
    let mut saw_announce = false;
    loop {
        let receive_timeout = if saw_get_peers {
            Duration::from_secs(1)
        } else {
            Duration::from_secs(5)
        };
        let received = tokio::time::timeout(receive_timeout, socket.recv_from(&mut packet)).await;
        let Ok(Ok((length, source))) = received else {
            break;
        };
        let request = &packet[..length];
        let transaction = dht_transaction_id(request);
        if request
            .windows(b"13:announce_peer".len())
            .any(|window| window == b"13:announce_peer")
        {
            saw_announce = true;
            continue;
        }
        let peer = if request
            .windows(b"9:get_peers".len())
            .any(|window| window == b"9:get_peers")
        {
            let marker = b"9:info_hash20:";
            let start = request
                .windows(marker.len())
                .position(|window| window == marker)
                .expect("get_peers request omitted info_hash")
                + marker.len();
            assert_eq!(&request[start..start + 20], &expected_info_hash);
            saw_get_peers = true;
            Some(metadata_peer)
        } else {
            None
        };
        socket
            .send_to(&dht_response(transaction, node_id, node, peer), source)
            .await
            .unwrap();
    }
    assert!(saw_get_peers, "DHT fixture never received get_peers");
    saw_announce
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trackerless_public_magnet_resolves_through_loopback_dht_without_announce() {
    let payload = b"loopback-dht";
    let piece_hash = Sha1::digest(payload);
    let info = single_file_info_with_geometry(
        b"loopback.bin",
        payload.len() as u64,
        payload.len() as u32,
        &piece_hash,
    );
    let info_hash: [u8; 20] = Sha1::digest(&info).into();
    let metadata_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let metadata_peer = metadata_listener.local_addr().unwrap();
    let metadata_task = tokio::spawn(serve_metadata_peer(metadata_listener, info, info_hash));
    let dht_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let dht_address = dht_socket.local_addr().unwrap();
    let dht_task = tokio::spawn(serve_dht_node(
        dht_socket,
        [0x42; 20],
        info_hash,
        metadata_peer,
    ));

    let root = tempfile::tempdir().unwrap();
    let session = TorrentSession::start_with_dht_bootstrap_for_test(
        root.path().to_path_buf(),
        TorrentSessionConfig {
            dht: true,
            ..Default::default()
        },
        vec![dht_address],
    )
    .await
    .unwrap();
    let output_root = session.output_root().to_path_buf();
    let magnet = format!(
        "magnet:?xt=urn:btih:{}&dn=loopback",
        info_hash
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    );

    let resolved = tokio::time::timeout(
        Duration::from_secs(10),
        session.resolve_magnet_metadata(magnet),
    )
    .await
    .expect("loopback DHT metadata resolution timed out")
    .expect("public trackerless metadata should resolve through DHT");
    assert_eq!(
        inspect_metainfo(&resolved, false, true)
            .unwrap()
            .info_hash_v1,
        info_hash
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    );
    assert_eq!(session.inner.with_torrents(|torrents| torrents.count()), 0);
    assert_eq!(std::fs::read_dir(&output_root).unwrap().count(), 0);
    metadata_task.await.unwrap();
    assert!(
        !dht_task.await.unwrap(),
        "list-only lookup announced a peer"
    );

    session.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_timeout_drops_owned_peer_work_and_releases_capacity() {
    let payload = b"timeout-recovery";
    let piece_hash = Sha1::digest(payload);
    let info = single_file_info_with_geometry(
        b"timeout.bin",
        payload.len() as u64,
        payload.len() as u32,
        &piece_hash,
    );
    let info_hash: [u8; 20] = Sha1::digest(&info).into();
    let magnet = format!(
        "magnet:?xt=urn:btih:{}",
        info_hash
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    );

    let stalled_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let stalled_peer = stalled_listener.local_addr().unwrap();
    let stalled_task = tokio::spawn(async move {
        let (mut stream, _) = stalled_listener.accept().await.unwrap();
        let mut handshake = [0_u8; 68];
        stream.read_exact(&mut handshake).await.unwrap();
        let mut byte = [0_u8; 1];
        let closed = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut byte))
            .await
            .expect("timed-out resolver left its peer socket open")
            .unwrap();
        assert_eq!(closed, 0, "timed-out resolver kept writing to its peer");
    });

    let root = tempfile::tempdir().unwrap();
    let session = TorrentSession::start(root.path().to_path_buf(), TorrentSessionConfig::default())
        .await
        .unwrap();
    let result = session
        .resolve_validated_magnet_with_timeout(
            magnet.clone(),
            vec![stalled_peer],
            Duration::from_millis(100),
        )
        .await;
    assert!(matches!(result, Err(TorrentError::MagnetMetadataTimeout)));
    stalled_task.await.unwrap();

    let working_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let working_peer = working_listener.local_addr().unwrap();
    let working_task = tokio::spawn(serve_metadata_peer(working_listener, info, info_hash));
    let resolved = session
        .resolve_validated_magnet_with_timeout(magnet, vec![working_peer], Duration::from_secs(5))
        .await
        .expect("a second lookup should reuse capacity released by timeout");
    assert_eq!(
        inspect_metainfo(resolved.torrent_bytes.as_ref(), false, false)
            .unwrap()
            .info_hash_v1,
        info_hash
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    );
    working_task.await.unwrap();
    session.stop().await;
}
