#[cfg(unix)]
use super::media_tools::HostDependencySeverity;
use super::*;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::Duration;
use time::{Date, Month, PrimitiveDateTime, Time, UtcOffset};

fn test_store_dir(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "berrykeep-{name}-{}-{}",
        std::process::id(),
        unix_ts_nanos()
    ))
}

fn mk_record(
    version_id: &str,
    state: VersionConsistencyState,
    created_at_unix: u64,
) -> FileVersionRecord {
    FileVersionRecord {
        version_id: version_id.to_string(),
        object_id: "obj-k".to_string(),
        manifest_hash: format!("m-{version_id}"),
        logical_path: None,
        parent_version_ids: Vec::new(),
        state,
        created_at_unix,
        copied_from_object_id: None,
        copied_from_version_id: None,
        copied_from_path: None,
    }
}

async fn persist_snapshot_fixture(
    store: &PersistentStore,
    snapshot_id: &str,
    created_at_unix: u64,
) {
    let current_state = store.metadata_store.load_current_state().await.unwrap();
    store
        .metadata_store
        .persist_snapshot_manifest(&SnapshotManifest {
            id: snapshot_id.to_string(),
            created_at_unix,
            objects: current_state.objects,
            object_ids: current_state.object_ids,
        })
        .await
        .unwrap();
}

async fn snapshot_ids_chronological(store: &PersistentStore) -> Vec<String> {
    let mut snapshots = store.metadata_store.load_all_snapshots().await.unwrap();
    snapshots.sort_by(|a, b| {
        a.created_at_unix
            .cmp(&b.created_at_unix)
            .then_with(|| a.id.cmp(&b.id))
    });
    snapshots.into_iter().map(|snapshot| snapshot.id).collect()
}

fn sample_png_bytes() -> Vec<u8> {
    let image = image::DynamicImage::new_rgba8(4, 3);
    let mut cursor = std::io::Cursor::new(Vec::new());
    image
        .write_to(&mut cursor, image::ImageFormat::Png)
        .unwrap();
    cursor.into_inner()
}

#[test]
fn measured_embedded_gps_overrides_a_berrykeep_inferred_sidecar() {
    let embedded = MediaGpsCoordinates {
        latitude: 47.3769,
        longitude: 8.5417,
    };
    let inferred_sidecar = MediaGpsCoordinates {
        latitude: 47.4,
        longitude: 8.6,
    };

    let effective = effective_gallery_gps(Some(&embedded), Some(&inferred_sidecar), true)
        .expect("one location is available");
    assert!((effective.latitude - embedded.latitude).abs() < f64::EPSILON);
    assert!((effective.longitude - embedded.longitude).abs() < f64::EPSILON);

    let user_sidecar = effective_gallery_gps(Some(&embedded), Some(&inferred_sidecar), false)
        .expect("one location is available");
    assert!((user_sidecar.latitude - inferred_sidecar.latitude).abs() < f64::EPSILON);
    assert!((user_sidecar.longitude - inferred_sidecar.longitude).abs() < f64::EPSILON);
}

fn sample_heic_bytes() -> Vec<u8> {
    let hex: String = include_str!("../testdata/test-exif-orientation.heic.hex")
        .chars()
        .filter(|character| !character.is_whitespace())
        .collect();
    (0..hex.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&hex[index..index + 2], 16).unwrap())
        .collect()
}

#[tokio::test]
async fn object_id_migration_lock_serializes_metadata_access() {
    let root = test_store_dir("object-id-migration-lock");
    let metadata_db_path = root.join("state/metadata.sqlite");
    fs::create_dir_all(metadata_db_path.parent().unwrap())
        .await
        .unwrap();

    let first_lock = acquire_object_id_migration_lock(&metadata_db_path)
        .await
        .unwrap();
    let second_metadata_db_path = metadata_db_path.clone();
    let mut second_lock =
        tokio::spawn(
            async move { acquire_object_id_migration_lock(&second_metadata_db_path).await },
        );
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut second_lock)
            .await
            .is_err(),
        "the second migration must wait for the first lock holder"
    );

    drop(first_lock);
    let second_lock = tokio::time::timeout(Duration::from_secs(5), second_lock)
        .await
        .expect("the second migration should acquire the released lock")
        .expect("the lock task should not panic")
        .expect("the second migration lock should acquire");
    drop(second_lock);

    let _ = fs::remove_dir_all(root).await;
}

#[test]
fn gallery_map_resolution_is_limited_for_a_world_sized_viewport() {
    let resolution = gallery_map_bounded_resolution(
        1 << 22,
        GalleryViewportBounds {
            south: -90.0,
            west: -180.0,
            north: 90.0,
            east: 180.0,
        },
        2_048,
    );

    assert_eq!(resolution, 32);
}

#[test]
fn gallery_map_prefetch_preserves_visible_grid_density() {
    let visible_viewport = GalleryViewportBounds {
        south: -4.2,
        west: 0.0,
        north: 4.2,
        east: 11.25,
    };
    let prefetched_viewport = GalleryViewportBounds {
        south: -8.4,
        west: -5.625,
        north: 8.4,
        east: 16.875,
    };
    let requested_resolution = 1 << 10;

    assert_eq!(
        gallery_map_bounded_resolution(requested_resolution, visible_viewport, 2_048),
        requested_resolution
    );
    assert_eq!(
        gallery_map_bounded_resolution(requested_resolution, prefetched_viewport, 2_048),
        requested_resolution / 2
    );
    let prefetched_max_clusters = gallery_map_prefetch_max_clusters(
        2_048,
        requested_resolution,
        visible_viewport,
        prefetched_viewport,
    );
    assert_eq!(prefetched_max_clusters, 8_192);
    assert_eq!(
        gallery_map_bounded_resolution(
            requested_resolution,
            prefetched_viewport,
            prefetched_max_clusters,
        ),
        gallery_map_bounded_resolution(requested_resolution, visible_viewport, 2_048)
    );

    let constrained_visible_viewport = GalleryViewportBounds {
        south: -8.9,
        west: -9.0,
        north: 8.9,
        east: 9.0,
    };
    let constrained_prefetched_viewport = GalleryViewportBounds {
        south: -17.8,
        west: -18.0,
        north: 17.8,
        east: 18.0,
    };
    let constrained_prefetched_max_clusters = gallery_map_prefetch_max_clusters(
        2_048,
        requested_resolution,
        constrained_visible_viewport,
        constrained_prefetched_viewport,
    );
    assert_eq!(constrained_prefetched_max_clusters, 8_192);
    assert_eq!(
        gallery_map_bounded_resolution(
            requested_resolution,
            constrained_prefetched_viewport,
            constrained_prefetched_max_clusters,
        ),
        gallery_map_bounded_resolution(requested_resolution, constrained_visible_viewport, 2_048,)
    );
}

#[test]
fn chunk_path_for_hash_rejects_non_blake3_hex_lengths() {
    let chunks_dir = Path::new("chunks");

    assert!(chunk_path_for_hash(chunks_dir, "a").is_err());
    assert!(chunk_path_for_hash(chunks_dir, "ab").is_err());
    assert!(chunk_path_for_hash(chunks_dir, &"a".repeat((blake3::OUT_LEN * 2) - 1)).is_err());
    assert!(chunk_path_for_hash(chunks_dir, &"a".repeat(blake3::OUT_LEN * 2)).is_ok());
}

#[test]
fn manifest_path_from_hash_rejects_non_blake3_hex_lengths() {
    let manifests_dir = Path::new("manifests");

    assert!(manifest_path_from_hash(manifests_dir, TOMBSTONE_MANIFEST_HASH).is_err());
    assert!(manifest_path_from_hash(manifests_dir, "a").is_err());
    assert!(manifest_path_from_hash(manifests_dir, "a".repeat((blake3::OUT_LEN * 2) - 1)).is_err());
    assert!(manifest_path_from_hash(manifests_dir, "a".repeat(blake3::OUT_LEN * 2)).is_ok());
}

fn sample_oriented_jpeg_bytes(orientation: u16) -> Vec<u8> {
    let mut image = image::RgbImage::new(40, 30);
    for y in 0..30 {
        for x in 0..40 {
            let pixel = match (x < 20, y < 15) {
                (true, true) => image::Rgb([255, 0, 0]),
                (false, true) => image::Rgb([0, 255, 0]),
                (true, false) => image::Rgb([0, 0, 255]),
                (false, false) => image::Rgb([255, 255, 0]),
            };
            image.put_pixel(x, y, pixel);
        }
    }

    let mut jpeg = Vec::new();
    let mut encoder = image::codecs::jpeg::JpegEncoder::new_with_quality(&mut jpeg, 100);
    encoder
        .encode_image(&image::DynamicImage::ImageRgb8(image))
        .unwrap();
    jpeg_with_exif_orientation(jpeg, orientation)
}

fn sample_media_jpeg_bytes() -> Vec<u8> {
    let mut image = image::RgbImage::new(8, 6);
    for y in 0..6 {
        for x in 0..8 {
            let pixel = if x < 4 {
                image::Rgb([24, 122, 205])
            } else {
                image::Rgb([242, 173, 41])
            };
            image.put_pixel(x, y, pixel);
        }
    }

    let mut jpeg = Vec::new();
    let mut encoder = image::codecs::jpeg::JpegEncoder::new_with_quality(&mut jpeg, 92);
    encoder
        .encode_image(&image::DynamicImage::ImageRgb8(image))
        .unwrap();
    jpeg
}

fn sample_media_jpeg_with_gps_bytes() -> Vec<u8> {
    jpeg_with_exif_gps(
        sample_media_jpeg_bytes(),
        b'N',
        [(37, 1), (48, 1), (30, 1)],
        b'W',
        [(122, 1), (24, 1), (15, 1)],
    )
}

fn sample_media_jpeg_with_unparseable_gps_bytes() -> Vec<u8> {
    jpeg_with_exif_gps(
        sample_media_jpeg_bytes(),
        b'N',
        [(37, 1), (48, 1), (30, 0)],
        b'W',
        [(122, 1), (24, 1), (15, 1)],
    )
}

fn sample_media_jpeg_with_photo_metadata_bytes() -> Vec<u8> {
    let jpeg = sample_media_jpeg_bytes();
    assert!(jpeg.starts_with(&[0xff, 0xd8]));

    let mut encoded = Vec::with_capacity(jpeg.len() + 256);
    encoded.extend_from_slice(&jpeg[..2]);
    encoded.extend_from_slice(&exif_photo_metadata_app1_segment());
    encoded.extend_from_slice(&jpeg[2..]);
    encoded
}

fn exif_photo_metadata_app1_segment() -> Vec<u8> {
    const MAKE: &[u8] = b"Contoso\0";
    const MODEL: &[u8] = b"Camera One\0";
    const LENS_MAKE: &[u8] = b"LensCo\0";
    const LENS_MODEL: &[u8] = b"Prime 35\0";

    let ifd0_offset = 8u32;
    let ifd0_size = 2u32 + (3 * 12) + 4;
    let make_offset = ifd0_offset + ifd0_size;
    let model_offset = make_offset + MAKE.len() as u32;
    let exif_ifd_offset = model_offset + MODEL.len() as u32 + 1;
    let exif_ifd_size = 2u32 + (8 * 12) + 4;
    let exposure_offset = exif_ifd_offset + exif_ifd_size;
    let f_number_offset = exposure_offset + 8;
    let focal_length_offset = f_number_offset + 8;
    let lens_make_offset = focal_length_offset + 8;
    let lens_model_offset = lens_make_offset + LENS_MAKE.len() as u32;

    let mut tiff = Vec::with_capacity((lens_model_offset as usize) + LENS_MODEL.len());
    tiff.extend_from_slice(b"MM");
    tiff.extend_from_slice(&42u16.to_be_bytes());
    tiff.extend_from_slice(&ifd0_offset.to_be_bytes());

    tiff.extend_from_slice(&3u16.to_be_bytes());
    append_ifd_entry(&mut tiff, 0x010f, 2, MAKE.len() as u32, make_offset);
    append_ifd_entry(&mut tiff, 0x0110, 2, MODEL.len() as u32, model_offset);
    append_ifd_entry(&mut tiff, 0x8769, 4, 1, exif_ifd_offset);
    tiff.extend_from_slice(&0u32.to_be_bytes());
    tiff.extend_from_slice(MAKE);
    tiff.extend_from_slice(MODEL);
    tiff.push(0);

    assert_eq!(tiff.len(), exif_ifd_offset as usize);
    tiff.extend_from_slice(&8u16.to_be_bytes());
    append_ifd_entry(&mut tiff, 0x829a, 5, 1, exposure_offset);
    append_ifd_entry(&mut tiff, 0x829d, 5, 1, f_number_offset);
    append_ifd_inline_entry(&mut tiff, 0x8827, 3, 1, [0, 200, 0, 0]);
    append_ifd_inline_entry(&mut tiff, 0x9209, 3, 1, [0, 1, 0, 0]);
    append_ifd_entry(&mut tiff, 0x920a, 5, 1, focal_length_offset);
    append_ifd_inline_entry(&mut tiff, 0xa403, 3, 1, [0, 1, 0, 0]);
    append_ifd_entry(
        &mut tiff,
        0xa433,
        2,
        LENS_MAKE.len() as u32,
        lens_make_offset,
    );
    append_ifd_entry(
        &mut tiff,
        0xa434,
        2,
        LENS_MODEL.len() as u32,
        lens_model_offset,
    );
    tiff.extend_from_slice(&0u32.to_be_bytes());
    for (numerator, denominator) in [(1u32, 125u32), (28, 10), (35, 1)] {
        tiff.extend_from_slice(&numerator.to_be_bytes());
        tiff.extend_from_slice(&denominator.to_be_bytes());
    }
    tiff.extend_from_slice(LENS_MAKE);
    tiff.extend_from_slice(LENS_MODEL);

    let mut payload = Vec::with_capacity(6 + tiff.len());
    payload.extend_from_slice(b"Exif\0\0");
    payload.extend_from_slice(&tiff);

    let mut segment = Vec::with_capacity(4 + payload.len());
    segment.extend_from_slice(&[0xff, 0xe1]);
    segment.extend_from_slice(&((payload.len() + 2) as u16).to_be_bytes());
    segment.extend_from_slice(&payload);
    segment
}

fn jpeg_with_exif_gps(
    jpeg: Vec<u8>,
    latitude_ref: u8,
    latitude: [(u32, u32); 3],
    longitude_ref: u8,
    longitude: [(u32, u32); 3],
) -> Vec<u8> {
    assert!(jpeg.starts_with(&[0xff, 0xd8]));

    let mut encoded = Vec::with_capacity(jpeg.len() + 160);
    encoded.extend_from_slice(&jpeg[..2]);
    encoded.extend_from_slice(&exif_gps_app1_segment(
        latitude_ref,
        latitude,
        longitude_ref,
        longitude,
    ));
    encoded.extend_from_slice(&jpeg[2..]);
    encoded
}

fn exif_gps_app1_segment(
    latitude_ref: u8,
    latitude: [(u32, u32); 3],
    longitude_ref: u8,
    longitude: [(u32, u32); 3],
) -> Vec<u8> {
    let gps_ifd_entry_count = 5u16;
    let gps_ifd_offset = 8u32 + 2 + 12 + 4;
    let gps_ifd_size = 2u32 + (u32::from(gps_ifd_entry_count) * 12) + 4;
    let latitude_offset = gps_ifd_offset + gps_ifd_size;
    let longitude_offset = latitude_offset + (3 * 8);

    let mut tiff = Vec::with_capacity(longitude_offset as usize + (3 * 8));
    tiff.extend_from_slice(b"MM");
    tiff.extend_from_slice(&42u16.to_be_bytes());
    tiff.extend_from_slice(&8u32.to_be_bytes());

    tiff.extend_from_slice(&1u16.to_be_bytes());
    append_ifd_entry(&mut tiff, 0x8825, 4, 1, gps_ifd_offset);
    tiff.extend_from_slice(&0u32.to_be_bytes());

    tiff.extend_from_slice(&gps_ifd_entry_count.to_be_bytes());
    append_ifd_inline_entry(&mut tiff, 0x0000, 1, 4, [2, 3, 0, 0]);
    append_ifd_inline_entry(&mut tiff, 0x0001, 2, 2, [latitude_ref, 0, 0, 0]);
    append_ifd_entry(&mut tiff, 0x0002, 5, 3, latitude_offset);
    append_ifd_inline_entry(&mut tiff, 0x0003, 2, 2, [longitude_ref, 0, 0, 0]);
    append_ifd_entry(&mut tiff, 0x0004, 5, 3, longitude_offset);
    tiff.extend_from_slice(&0u32.to_be_bytes());

    for (numerator, denominator) in latitude {
        tiff.extend_from_slice(&numerator.to_be_bytes());
        tiff.extend_from_slice(&denominator.to_be_bytes());
    }
    for (numerator, denominator) in longitude {
        tiff.extend_from_slice(&numerator.to_be_bytes());
        tiff.extend_from_slice(&denominator.to_be_bytes());
    }

    let mut payload = Vec::with_capacity(6 + tiff.len());
    payload.extend_from_slice(b"Exif\0\0");
    payload.extend_from_slice(&tiff);

    let mut segment = Vec::with_capacity(4 + payload.len());
    segment.extend_from_slice(&[0xff, 0xe1]);
    segment.extend_from_slice(&((payload.len() + 2) as u16).to_be_bytes());
    segment.extend_from_slice(&payload);
    segment
}

fn append_ifd_entry(
    buffer: &mut Vec<u8>,
    tag: u16,
    field_type: u16,
    count: u32,
    value_or_offset: u32,
) {
    buffer.extend_from_slice(&tag.to_be_bytes());
    buffer.extend_from_slice(&field_type.to_be_bytes());
    buffer.extend_from_slice(&count.to_be_bytes());
    buffer.extend_from_slice(&value_or_offset.to_be_bytes());
}

fn append_ifd_inline_entry(
    buffer: &mut Vec<u8>,
    tag: u16,
    field_type: u16,
    count: u32,
    inline_value: [u8; 4],
) {
    buffer.extend_from_slice(&tag.to_be_bytes());
    buffer.extend_from_slice(&field_type.to_be_bytes());
    buffer.extend_from_slice(&count.to_be_bytes());
    buffer.extend_from_slice(&inline_value);
}

fn sample_video_thumbnail_bytes() -> Vec<u8> {
    let mut image = image::RgbImage::new(256, 144);
    for y in 0..144 {
        for x in 0..256 {
            let pixel = if x < 128 {
                image::Rgb([28, 99, 193])
            } else {
                image::Rgb([244, 180, 0])
            };
            image.put_pixel(x, y, pixel);
        }
    }

    let mut jpeg = Vec::new();
    let mut encoder = image::codecs::jpeg::JpegEncoder::new_with_quality(&mut jpeg, 90);
    encoder
        .encode_image(&image::DynamicImage::ImageRgb8(image))
        .unwrap();
    jpeg
}

fn jpeg_with_exif_orientation(jpeg: Vec<u8>, orientation: u16) -> Vec<u8> {
    assert!(jpeg.starts_with(&[0xff, 0xd8]));
    let mut encoded = Vec::with_capacity(jpeg.len() + 36);
    encoded.extend_from_slice(&jpeg[..2]);
    encoded.extend_from_slice(&exif_orientation_app1_segment(orientation));
    encoded.extend_from_slice(&jpeg[2..]);
    encoded
}

fn exif_orientation_app1_segment(orientation: u16) -> Vec<u8> {
    assert!((1..=8).contains(&orientation));

    let mut segment = vec![0xff, 0xe1, 0x00, 0x22];
    segment.extend_from_slice(b"Exif\0\0");
    segment.extend_from_slice(&[
        0x4d, 0x4d, 0x00, 0x2a, 0x00, 0x00, 0x00, 0x08, 0x00, 0x01, 0x01, 0x12, 0x00, 0x03, 0x00,
        0x00, 0x00, 0x01,
    ]);
    segment.extend_from_slice(&orientation.to_be_bytes());
    segment.extend_from_slice(&[0x00, 0x00, 0x00, 0x00, 0x00, 0x00]);
    segment
}

fn assert_dominant_color(pixel: &image::Rgb<u8>, expected: [u8; 3]) {
    match expected {
        [255, 0, 0] => {
            assert!(pixel[0] > 180, "expected red pixel, got {pixel:?}");
            assert!(pixel[1] < 90, "expected low green channel, got {pixel:?}");
            assert!(pixel[2] < 90, "expected low blue channel, got {pixel:?}");
        }
        [0, 255, 0] => {
            assert!(pixel[1] > 180, "expected green pixel, got {pixel:?}");
            assert!(pixel[0] < 90, "expected low red channel, got {pixel:?}");
            assert!(pixel[2] < 90, "expected low blue channel, got {pixel:?}");
        }
        [0, 0, 255] => {
            assert!(pixel[2] > 180, "expected blue pixel, got {pixel:?}");
            assert!(pixel[0] < 90, "expected low red channel, got {pixel:?}");
            assert!(pixel[1] < 90, "expected low green channel, got {pixel:?}");
        }
        [255, 255, 0] => {
            assert!(pixel[0] > 180, "expected yellow pixel, got {pixel:?}");
            assert!(pixel[1] > 180, "expected yellow pixel, got {pixel:?}");
            assert!(pixel[2] < 90, "expected low blue channel, got {pixel:?}");
        }
        _ => panic!("unsupported expected color: {expected:?}"),
    }
}

#[test]
fn preferred_video_seek_time_falls_back_to_sixty_seconds_without_duration() {
    assert_eq!(preferred_video_seek_time(None).as_deref(), Some("60.000"));
}

#[test]
fn ffprobe_frame_rate_and_timestamp_values_are_normalized() {
    assert_eq!(parse_frame_rate_millihertz("30000/1001"), Some(29_970));
    assert_eq!(parse_frame_rate_millihertz("25"), Some(25_000));
    assert_eq!(parse_frame_rate_millihertz("0/0"), None);
    assert_eq!(parse_frame_rate_millihertz("invalid"), None);

    assert_eq!(
        parse_ffprobe_timestamp("2024-03-04T05:06:07Z"),
        Some(1_709_528_767)
    );
    assert_eq!(
        parse_ffprobe_timestamp("2024-03-04T06:06:07+0100"),
        Some(1_709_528_767)
    );
    assert_eq!(parse_ffprobe_timestamp("invalid"), None);
}

fn sample_large_chunked_payload() -> Vec<u8> {
    let size = 2 * 1024 * 1024 + 1536;
    (0..size).map(|index| (index % 251) as u8).collect()
}

#[test]
fn parse_exif_taken_at_supports_offsets_and_utc_fallback() {
    let with_offset = parse_exif_taken_at(Some("2024:03:04 05:06:07"), Some("+02:30"));
    let expected_with_offset = PrimitiveDateTime::new(
        Date::from_calendar_date(2024, Month::March, 4).unwrap(),
        Time::from_hms(5, 6, 7).unwrap(),
    )
    .assume_offset(UtcOffset::from_hms(2, 30, 0).unwrap())
    .unix_timestamp() as u64;
    assert_eq!(with_offset, Some(expected_with_offset));

    let without_offset = parse_exif_taken_at(Some("2024:03:04 05:06:07"), None);
    let expected_without_offset = PrimitiveDateTime::new(
        Date::from_calendar_date(2024, Month::March, 4).unwrap(),
        Time::from_hms(5, 6, 7).unwrap(),
    )
    .assume_utc()
    .unix_timestamp() as u64;
    assert_eq!(without_offset, Some(expected_without_offset));

    assert_eq!(parse_exif_taken_at(Some("invalid"), Some("+02:00")), None);
}

#[cfg(unix)]
fn install_fake_video_tools(dir: &Path) -> (PathBuf, PathBuf, Vec<u8>) {
    std::fs::create_dir_all(dir).unwrap();
    let poster_path = dir.join("poster.jpg");
    let poster_bytes = sample_video_thumbnail_bytes();
    std::fs::write(&poster_path, &poster_bytes).unwrap();

    let ffprobe_path = dir.join("ffprobe");
    let ffprobe_script = r#"#!/bin/sh
set -eu
input=""
for arg in "$@"; do
  [ "$arg" != "-nostdin" ]
  input="$arg"
done
case "$input" in
  http+unix://*|http://127.0.0.1:*) ;;
  *) printf 'unexpected input: %s\n' "$input" >&2; exit 1 ;;
esac
printf '%s\n' '{"streams":[{"width":1920,"height":1080,"codec_name":"h264","codec_tag_string":"avc1","avg_frame_rate":"30000/1001","bit_rate":"4000000","tags":{"creation_time":"2024-03-04T05:06:07Z"}}],"format":{"format_name":"mov,mp4,m4a,3gp,3g2,mj2","duration":"42.125","bit_rate":"4500000","tags":{"creation_time":"2024-03-04T05:06:07Z","com.apple.quicktime.creationdate":"2024-03-04T06:06:07+0100"}}}'
"#;
    std::fs::write(&ffprobe_path, ffprobe_script).unwrap();

    let ffmpeg_path = dir.join("ffmpeg");
    let ffmpeg_script = format!(
        r#"#!/bin/sh
set -eu
input=""
prev=""
for arg in "$@"; do
  if [ "$prev" = "-i" ]; then
    input="$arg"
    break
  fi
  prev="$arg"
done
case "$input" in
  http+unix://*|http://127.0.0.1:*) ;;
  *) printf 'unexpected input: %s\n' "$input" >&2; exit 1 ;;
esac
cat '{}'
"#,
        poster_path.display()
    );
    std::fs::write(&ffmpeg_path, ffmpeg_script).unwrap();

    for path in [&ffprobe_path, &ffmpeg_path] {
        let mut permissions = std::fs::metadata(path).unwrap().permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(path, permissions).unwrap();
    }

    (ffprobe_path, ffmpeg_path, poster_bytes)
}

#[cfg(unix)]
#[test]
fn host_dependency_report_marks_ready_and_missing_video_tools() {
    let root = test_store_dir("host-dependency-report");
    std::fs::create_dir_all(&root).unwrap();
    let ffprobe_path = root.join("ffprobe");
    std::fs::write(&ffprobe_path, "#!/bin/sh\nexit 0\n").unwrap();
    let mut permissions = std::fs::metadata(&ffprobe_path).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&ffprobe_path, permissions).unwrap();
    let missing_ffmpeg_path = root.join("missing-ffmpeg");

    let report = MediaToolPaths {
        ffprobe: ffprobe_path.clone(),
        ffmpeg: missing_ffmpeg_path.clone(),
    }
    .host_dependency_report();

    let image_check = report
        .checks
        .iter()
        .find(|check| check.id == "image-thumbnails")
        .unwrap();
    assert_eq!(image_check.status, HostDependencyStatus::Builtin);

    let cockpit_check = report
        .checks
        .iter()
        .find(|check| check.id == "cockpit")
        .unwrap();
    assert!(matches!(
        &cockpit_check.status,
        HostDependencyStatus::Ready | HostDependencyStatus::Optional
    ));

    let ffprobe_check = report
        .checks
        .iter()
        .find(|check| check.id == "video-metadata")
        .unwrap();
    assert_eq!(ffprobe_check.status, HostDependencyStatus::Ready);
    assert_eq!(
        ffprobe_check.resolved_path.as_deref(),
        Some(ffprobe_path.to_string_lossy().as_ref())
    );

    let ffmpeg_check = report
        .checks
        .iter()
        .find(|check| check.id == "video-thumbnails")
        .unwrap();
    assert_eq!(ffmpeg_check.status, HostDependencyStatus::Missing);
    assert_eq!(ffmpeg_check.severity, HostDependencySeverity::Info);
    assert_eq!(
        ffmpeg_check.configured_path.as_deref(),
        Some(missing_ffmpeg_path.to_string_lossy().as_ref())
    );
    assert!(
        ffmpeg_check
            .install_hint
            .as_deref()
            .unwrap_or_default()
            .contains("ffmpeg")
    );

    let unzip_check = report
        .checks
        .iter()
        .find(|check| check.id == "natural-earth-unzip")
        .unwrap();
    assert_eq!(unzip_check.configured_path.as_deref(), Some("unzip"));
    assert!(matches!(
        &unzip_check.status,
        HostDependencyStatus::Ready | HostDependencyStatus::Missing
    ));

    let gdal_check = report
        .checks
        .iter()
        .find(|check| check.id == "natural-earth-gdal")
        .unwrap();
    assert_eq!(
        gdal_check.configured_path.as_deref(),
        Some("gdal_rasterize, gdalwarp, gdal_translate, gdaladdo, ogr2ogr")
    );
    assert!(matches!(
        &gdal_check.status,
        HostDependencyStatus::Ready | HostDependencyStatus::Missing
    ));
    if gdal_check.status == HostDependencyStatus::Missing {
        assert!(
            gdal_check
                .install_hint
                .as_deref()
                .unwrap_or_default()
                .contains("gdal-bin")
        );
    }

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn storage_pool_config_can_be_validated_saved_and_loaded_after_restart() {
    let (root, store) = StorageTestBackend::Sqlite
        .init_store("storage-pool-config-save")
        .await;
    let config = store.storage_pool_config();
    let config_path = PathBuf::from(store.storage_pool_config_path());

    store.validate_storage_pool_config(&config).await.unwrap();
    store.save_storage_pool_config(&config).await.unwrap();

    let saved = serde_json::from_slice::<StoragePoolConfig>(&fs::read(&config_path).await.unwrap())
        .unwrap();
    assert_eq!(saved, config);

    drop(store);
    let reloaded = StorageTestBackend::Sqlite.open_store(root.clone()).await;
    assert_eq!(reloaded.storage_pool_config(), config);
    drop(reloaded);
    let _ = fs::remove_dir_all(&root).await;
}

#[derive(Clone, Copy)]
enum StorageTestBackend {
    Sqlite,
    #[cfg(feature = "turso-metadata")]
    Turso,
}

impl StorageTestBackend {
    fn suffix(self) -> &'static str {
        match self {
            Self::Sqlite => "sqlite",
            #[cfg(feature = "turso-metadata")]
            Self::Turso => "turso",
        }
    }

    async fn init_store(self, name: &str) -> (PathBuf, PersistentStore) {
        let root = test_store_dir(&format!("{name}-{}", self.suffix()));
        let store = self.open_store(root.clone()).await;
        (root, store)
    }

    async fn open_store(self, root: PathBuf) -> PersistentStore {
        match self {
            Self::Sqlite => PersistentStore::init_with_sqlite_metadata(root.clone())
                .await
                .unwrap(),
            #[cfg(feature = "turso-metadata")]
            Self::Turso => PersistentStore::init_with_turso_metadata(root.clone())
                .await
                .unwrap(),
        }
    }

    fn metadata_db_path(self, root: &Path) -> PathBuf {
        match self {
            Self::Sqlite => root.join("state/metadata.sqlite"),
            #[cfg(feature = "turso-metadata")]
            Self::Turso => root.join("state/metadata.turso.db"),
        }
    }

    fn supports_metadata_vacuum(self) -> bool {
        match self {
            Self::Sqlite => true,
            #[cfg(feature = "turso-metadata")]
            Self::Turso => false,
        }
    }

    /// Puts a current database in the state from immediately before the sidecar
    /// label backfill existed, while retaining its real media and sidecar data.
    async fn reset_gallery_sidecar_label_backfill(self, root: &Path) {
        match self {
            Self::Sqlite => {
                let database = rusqlite::Connection::open(root.join("state/metadata.sqlite"))
                    .expect("sqlite metadata database should open");
                database
                    .execute_batch(
                        "UPDATE gallery_objects SET labels_json = '[]';
                         DELETE FROM metadata_meta
                          WHERE key = 'gallery_sidecar_labels_v1';",
                    )
                    .expect("legacy sqlite label projection should persist");
            }
            #[cfg(feature = "turso-metadata")]
            Self::Turso => {
                let database = turso::Builder::new_local(
                    &root.join("state/metadata.turso.db").to_string_lossy(),
                )
                .build()
                .await
                .expect("turso metadata database should open");
                let connection = database.connect().expect("turso metadata should connect");
                connection
                    .execute_batch(
                        "UPDATE gallery_objects SET labels_json = '[]';
                         DELETE FROM metadata_meta
                          WHERE key = 'gallery_sidecar_labels_v1';",
                    )
                    .await
                    .expect("legacy Turso label projection should persist");
            }
        }
    }

    /// Simulates an instance that completed the older label-only sidecar
    /// backfill before GPS overlays were added.
    async fn reset_gallery_sidecar_gps_backfill(self, root: &Path) {
        match self {
            Self::Sqlite => {
                let database = rusqlite::Connection::open(root.join("state/metadata.sqlite"))
                    .expect("sqlite metadata database should open");
                database
                    .execute_batch(
                        "UPDATE gallery_objects
                            SET sidecar_latitude = NULL,
                                sidecar_longitude = NULL,
                                sidecar_inferred_by_berrykeep = 0;
                         DELETE FROM metadata_meta
                          WHERE key = 'gallery_sidecar_gps_v2';",
                    )
                    .expect("legacy sqlite GPS projection should persist");
            }
            #[cfg(feature = "turso-metadata")]
            Self::Turso => {
                let database = turso::Builder::new_local(
                    &root.join("state/metadata.turso.db").to_string_lossy(),
                )
                .build()
                .await
                .expect("turso metadata database should open");
                let connection = database.connect().expect("turso metadata should connect");
                connection
                    .execute_batch(
                        "UPDATE gallery_objects
                            SET sidecar_latitude = NULL,
                                sidecar_longitude = NULL,
                                sidecar_inferred_by_berrykeep = 0;
                         DELETE FROM metadata_meta
                          WHERE key = 'gallery_sidecar_gps_v2';",
                    )
                    .await
                    .expect("legacy Turso GPS projection should persist");
            }
        }
    }
}

macro_rules! run_on_all_metadata_backends {
    ($body:ident, $sqlite_test:ident, $turso_test:ident) => {
        #[tokio::test]
        async fn $sqlite_test() {
            $body(StorageTestBackend::Sqlite).await;
        }

        #[cfg(feature = "turso-metadata")]
        #[tokio::test]
        async fn $turso_test() {
            $body(StorageTestBackend::Turso).await;
        }
    };
}

async fn completed_object_id_migration_skips_lock_acquisition_impl(backend: StorageTestBackend) {
    let (root, store) = backend
        .init_store("completed-object-id-migration-skips-lock")
        .await;
    drop(store);

    let metadata_db_path = backend.metadata_db_path(&root);
    let lock_path = object_id_migration_lock_path(&metadata_db_path);
    fs::remove_file(&lock_path)
        .await
        .expect("initial migration should have created its lock file");

    let reloaded = backend.open_store(root.clone()).await;
    assert!(
        !fs::try_exists(&lock_path).await.unwrap(),
        "a completed migration must not acquire its startup lock"
    );
    drop(reloaded);

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    completed_object_id_migration_skips_lock_acquisition_impl,
    completed_object_id_migration_skips_lock_acquisition,
    completed_object_id_migration_skips_lock_acquisition_turso
);

async fn stable_object_id_follows_logical_object_lifecycle_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("stable-object-id-lifecycle").await;
    let original_path = "docs/object.txt";
    let moved_path = "archive/object.txt";

    let created = store
        .put_object_versioned(
            original_path,
            Bytes::from_static(b"version one"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    assert!(!created.object_id.is_empty());

    let modified = store
        .put_object_versioned(
            original_path,
            Bytes::from_static(b"version two"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(modified.object_id, created.object_id);
    assert_ne!(modified.version_id, created.version_id);

    let before_move = store.list_versions(original_path).await.unwrap().unwrap();
    assert_eq!(before_move.object_id, created.object_id);
    assert_eq!(before_move.versions.len(), 2);

    assert_eq!(
        store
            .rename_object_path(original_path, moved_path, false)
            .await
            .unwrap(),
        PathMutationResult::Applied
    );
    let after_move = store.list_versions(moved_path).await.unwrap().unwrap();
    assert_eq!(after_move.object_id, created.object_id);
    assert_eq!(
        store
            .current_path_for_object_id(&created.object_id)
            .await
            .unwrap()
            .as_deref(),
        Some(moved_path)
    );

    let deleted = store
        .tombstone_object_with_identity(moved_path, PutOptions::default())
        .await
        .unwrap();
    assert_eq!(deleted.object_id, created.object_id);
    assert_ne!(deleted.version_id, modified.version_id);
    assert!(
        store
            .current_path_for_object_id(&created.object_id)
            .await
            .unwrap()
            .is_none()
    );

    let tombstoned = store
        .list_versions_by_object_id(&created.object_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(tombstoned.object_id, created.object_id);
    assert_eq!(
        tombstoned.preferred_head_version_id.as_deref(),
        Some(deleted.version_id.as_str())
    );
    let tombstone_index = store
        .load_version_index_by_object_id(&created.object_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        tombstone_index
            .versions
            .get(&deleted.version_id)
            .unwrap()
            .manifest_hash,
        TOMBSTONE_MANIFEST_HASH
    );

    let recreated = store
        .put_object_versioned(
            moved_path,
            Bytes::from_static(b"new logical object"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    assert_ne!(recreated.object_id, created.object_id);
    assert_eq!(
        store
            .current_path_for_object_id(&recreated.object_id)
            .await
            .unwrap()
            .as_deref(),
        Some(moved_path)
    );
    assert_eq!(
        store
            .list_versions_by_object_id(&created.object_id)
            .await
            .unwrap()
            .unwrap()
            .object_id,
        created.object_id
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    stable_object_id_follows_logical_object_lifecycle_impl,
    stable_object_id_follows_logical_object_lifecycle,
    stable_object_id_follows_logical_object_lifecycle_turso
);

async fn object_id_current_binding_recovers_stale_replication_paths_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend
        .init_store("object-id-stale-replication-binding")
        .await;
    let previous_path = "replication/previous.txt";
    let current_path = "replication/current.txt";

    let created = store
        .put_object_versioned(
            previous_path,
            Bytes::from_static(b"replicated object"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .rename_object_path(previous_path, current_path, false)
            .await
            .unwrap(),
        PathMutationResult::Applied
    );

    let index = store
        .load_version_index_by_object_id(&created.object_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        index
            .preferred_head_version_id
            .as_ref()
            .and_then(|version_id| index.versions.get(version_id))
            .and_then(|record| record.logical_path.as_deref()),
        Some(current_path)
    );

    // A stale replica for `previous_path` must not re-bind the same identity
    // after the rename already made `current_path` canonical.
    store
        .sync_current_state_for_key_from_index(previous_path, &index)
        .await
        .unwrap();
    assert!(
        store
            .current_object_entry(previous_path)
            .await
            .unwrap()
            .is_none()
    );

    // Older stores can already have duplicate bindings. Identity-addressed
    // routes must use the preferred head's path, and a later promotion repairs
    // the obsolete binding instead of keeping both paths current.
    let current_entry = store
        .current_object_entry(current_path)
        .await
        .unwrap()
        .unwrap();
    store
        .upsert_current_object(previous_path, current_entry)
        .await
        .unwrap();
    assert_eq!(
        store
            .current_path_for_object_id(&created.object_id)
            .await
            .unwrap()
            .as_deref(),
        Some(current_path)
    );
    store
        .promote_current_state_for_key_from_index(current_path, &index)
        .await
        .unwrap();
    assert!(
        store
            .current_object_entry(previous_path)
            .await
            .unwrap()
            .is_none()
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    object_id_current_binding_recovers_stale_replication_paths_impl,
    object_id_current_binding_recovers_stale_replication_paths,
    object_id_current_binding_recovers_stale_replication_paths_turso
);

async fn object_id_tombstone_cleans_all_stale_current_bindings_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend
        .init_store("object-id-tombstone-stale-current-bindings")
        .await;
    let preferred_path = "replication/preferred.txt";
    let stale_path = "replication/stale.txt";

    let created = store
        .put_object_versioned(
            preferred_path,
            Bytes::from_static(b"replicated object"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let entry = store
        .current_object_entry(preferred_path)
        .await
        .unwrap()
        .unwrap();
    let deleted = store
        .tombstone_object_with_identity(preferred_path, PutOptions::default())
        .await
        .unwrap();
    assert_eq!(deleted.object_id, created.object_id);

    // Simulate stale replica rows that survived the tombstone arriving on a
    // different node. The tombstone must unbind every current projection of
    // its identity, not only its preferred logical path.
    store
        .upsert_current_object(preferred_path, entry.clone())
        .await
        .unwrap();
    store
        .upsert_current_object(stale_path, entry)
        .await
        .unwrap();
    let index = store
        .load_version_index_by_object_id(&created.object_id)
        .await
        .unwrap()
        .unwrap();
    let changed_paths = store
        .sync_current_state_for_key_from_index(preferred_path, &index)
        .await
        .unwrap();
    assert!(changed_paths.contains(preferred_path));
    assert!(changed_paths.contains(stale_path));
    assert_eq!(changed_paths.len(), 2);
    assert!(
        store
            .current_object_entry(preferred_path)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .current_object_entry(stale_path)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .current_path_for_object_id(&created.object_id)
            .await
            .unwrap()
            .is_none()
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    object_id_tombstone_cleans_all_stale_current_bindings_impl,
    object_id_tombstone_cleans_all_stale_current_bindings,
    object_id_tombstone_cleans_all_stale_current_bindings_turso
);

async fn object_id_missing_logical_path_keeps_current_binding_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend
        .init_store("object-id-missing-logical-path-current-bindings")
        .await;
    let current_path = "replication/current.txt";
    let stale_path = "replication/stale.txt";

    let created = store
        .put_object_versioned(
            current_path,
            Bytes::from_static(b"replicated legacy object"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let current_entry = store
        .current_object_entry(current_path)
        .await
        .unwrap()
        .unwrap();
    let mut index = store
        .load_version_index_by_object_id(&created.object_id)
        .await
        .unwrap()
        .unwrap();
    let preferred_version_id = index.preferred_head_version_id.clone().unwrap();
    index
        .versions
        .get_mut(&preferred_version_id)
        .unwrap()
        .logical_path = None;
    store
        .persist_version_index_by_object_id(&created.object_id, &index)
        .await
        .unwrap();

    // A generic synchronization path must preserve the caller's current
    // projection for legacy records without a logical path, while still
    // removing duplicate bindings that would make identity lookup ambiguous.
    store
        .upsert_current_object(stale_path, current_entry)
        .await
        .unwrap();
    let changed_paths = store
        .sync_current_state_for_key_from_index(current_path, &index)
        .await
        .unwrap();
    assert!(changed_paths.contains(stale_path));
    assert_eq!(changed_paths.len(), 1);
    assert!(
        store
            .current_object_entry(current_path)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .current_object_entry(stale_path)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store
            .current_path_for_object_id(&created.object_id)
            .await
            .unwrap()
            .as_deref(),
        Some(current_path)
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    object_id_missing_logical_path_keeps_current_binding_impl,
    object_id_missing_logical_path_keeps_current_binding,
    object_id_missing_logical_path_keeps_current_binding_turso
);

async fn metadata_import_records_duplicate_object_id_binding_cleanup_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend
        .init_store("metadata-import-duplicate-object-id-binding")
        .await;
    let stale_path = "replication/stale.txt";
    let current_path = "replication/current.txt";

    let created = store
        .put_object_versioned(
            stale_path,
            Bytes::from_static(b"replicated object"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .rename_object_path(stale_path, current_path, false)
            .await
            .unwrap(),
        PathMutationResult::Applied
    );
    let bundle = store
        .export_metadata_bundle(current_path, None, ObjectReadMode::Preferred)
        .await
        .unwrap()
        .unwrap();

    let current_entry = store
        .current_object_entry(current_path)
        .await
        .unwrap()
        .unwrap();
    store
        .upsert_current_object(stale_path, current_entry)
        .await
        .unwrap();

    // The bundle contains no new metadata. It must still report the duplicate
    // binding cleanup as a change so replication publishes the namespace update.
    assert!(store.import_metadata_bundle(&bundle).await.unwrap());
    assert!(
        store
            .current_object_entry(stale_path)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store
            .current_path_for_object_id(&created.object_id)
            .await
            .unwrap()
            .as_deref(),
        Some(current_path)
    );
    assert!(!store.import_metadata_bundle(&bundle).await.unwrap());

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    metadata_import_records_duplicate_object_id_binding_cleanup_impl,
    metadata_import_records_duplicate_object_id_binding_cleanup,
    metadata_import_records_duplicate_object_id_binding_cleanup_turso
);

async fn metadata_import_prunes_stale_binding_when_preferred_path_taken_impl(
    backend: StorageTestBackend,
) {
    let (source_root, mut source) = backend
        .init_store("metadata-import-preferred-path-taken-source")
        .await;
    let (target_root, mut target) = backend
        .init_store("metadata-import-preferred-path-taken-target")
        .await;
    let current_path = "replication/current.txt";
    let stale_path = "replication/stale.txt";

    let source_object = source
        .put_object_versioned(
            current_path,
            Bytes::from_static(b"source object"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let source_entry = source
        .current_object_entry(current_path)
        .await
        .unwrap()
        .unwrap();
    let bundle = source
        .export_metadata_bundle(current_path, None, ObjectReadMode::Preferred)
        .await
        .unwrap()
        .unwrap();

    let target_object = target
        .put_object_versioned(
            current_path,
            Bytes::from_static(b"target object"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let target_entry = target
        .current_object_entry(current_path)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(target_object.object_id, source_object.object_id);
    target
        .upsert_current_object(stale_path, source_entry)
        .await
        .unwrap();

    assert!(target.import_metadata_bundle(&bundle).await.unwrap());
    assert_eq!(
        target.current_object_entry(current_path).await.unwrap(),
        Some(target_entry)
    );
    assert!(
        target
            .current_object_entry(stale_path)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        target
            .current_path_for_object_id(&source_object.object_id)
            .await
            .unwrap()
            .is_none()
    );

    drop(source);
    drop(target);
    let _ = fs::remove_dir_all(source_root).await;
    let _ = fs::remove_dir_all(target_root).await;
}

run_on_all_metadata_backends!(
    metadata_import_prunes_stale_binding_when_preferred_path_taken_impl,
    metadata_import_prunes_stale_binding_when_preferred_path_taken,
    metadata_import_prunes_stale_binding_when_preferred_path_taken_turso
);

async fn metadata_import_pathless_preferred_head_cleans_all_current_bindings_impl(
    backend: StorageTestBackend,
) {
    let (source_root, mut source) = backend
        .init_store("metadata-import-pathless-preferred-head-source")
        .await;
    let (target_root, mut target) = backend
        .init_store("metadata-import-pathless-preferred-head-target")
        .await;
    let current_path = "replication/current.txt";
    let stale_path = "replication/stale.txt";

    let created = source
        .put_object_versioned(
            current_path,
            Bytes::from_static(b"replicated legacy object"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let current_entry = source
        .current_object_entry(current_path)
        .await
        .unwrap()
        .unwrap();
    let mut index = source
        .load_version_index_by_object_id(&created.object_id)
        .await
        .unwrap()
        .unwrap();
    let preferred_version_id = index.preferred_head_version_id.clone().unwrap();
    index
        .versions
        .get_mut(&preferred_version_id)
        .unwrap()
        .logical_path = None;
    source
        .persist_version_index_by_object_id(&created.object_id, &index)
        .await
        .unwrap();
    let bundle = source
        .export_metadata_bundle(current_path, None, ObjectReadMode::Preferred)
        .await
        .unwrap()
        .unwrap();

    // Metadata import historically clears the projection when a replicated
    // preferred head has no canonical path. Preserve that behavior even
    // though generic synchronization now falls back to its caller's path.
    target
        .upsert_current_object(stale_path, current_entry)
        .await
        .unwrap();
    assert!(target.import_metadata_bundle(&bundle).await.unwrap());
    assert!(
        target
            .current_object_entry(current_path)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        target
            .current_object_entry(stale_path)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        target
            .current_path_for_object_id(&created.object_id)
            .await
            .unwrap()
            .is_none()
    );

    drop(source);
    drop(target);
    let _ = fs::remove_dir_all(source_root).await;
    let _ = fs::remove_dir_all(target_root).await;
}

run_on_all_metadata_backends!(
    metadata_import_pathless_preferred_head_cleans_all_current_bindings_impl,
    metadata_import_pathless_preferred_head_cleans_all_current_bindings,
    metadata_import_pathless_preferred_head_cleans_all_current_bindings_turso
);

async fn metadata_import_replaces_empty_object_id_impl(backend: StorageTestBackend) {
    let (source_root, mut source) = backend
        .init_store("metadata-import-empty-object-id-source")
        .await;
    let (target_root, mut target) = backend
        .init_store("metadata-import-empty-object-id-target")
        .await;
    let path = "replication/empty-object-id.txt";

    let created = source
        .put_object_versioned(
            path,
            Bytes::from_static(b"replicated object"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let mut bundle = source
        .export_metadata_bundle(path, None, ObjectReadMode::Preferred)
        .await
        .unwrap()
        .unwrap();
    bundle.object_id = Some("  ".to_string());

    assert!(target.import_metadata_bundle(&bundle).await.unwrap());
    let imported = target.current_object_entry(path).await.unwrap().unwrap();
    assert!(!imported.object_id.trim().is_empty());
    assert_ne!(imported.object_id, created.object_id);
    let imported_index = target
        .load_version_index_by_object_id(&imported.object_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(imported_index.object_id, imported.object_id);
    assert!(
        imported_index
            .versions
            .values()
            .all(|record| record.object_id == imported_index.object_id)
    );

    drop(source);
    drop(target);
    let _ = fs::remove_dir_all(source_root).await;
    let _ = fs::remove_dir_all(target_root).await;
}

run_on_all_metadata_backends!(
    metadata_import_replaces_empty_object_id_impl,
    metadata_import_replaces_empty_object_id,
    metadata_import_replaces_empty_object_id_turso
);

#[tokio::test]
async fn sqlite_migrates_legacy_object_identity_and_keeps_it_across_restarts() {
    const LEGACY_OBJECT_ID: &str = "legacy-row-object-id";
    const LEGACY_PATH: &str = "legacy/file.txt";
    const LEGACY_MANIFEST: &str = "legacy-manifest";

    let root = test_store_dir("legacy-object-id-migration");
    let state_dir = root.join("state");
    fs::create_dir_all(&state_dir).await.unwrap();
    let database_path = state_dir.join("metadata.sqlite");
    {
        let database = rusqlite::Connection::open(&database_path).unwrap();
        database
            .execute_batch(
                r#"
                CREATE TABLE metadata_meta (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                INSERT INTO metadata_meta(key, value) VALUES('schema_version', '1');

                CREATE TABLE current_objects (
                    key TEXT PRIMARY KEY,
                    manifest_hash TEXT NOT NULL
                );

                CREATE TABLE version_indexes (
                    object_id TEXT PRIMARY KEY,
                    index_json BLOB NOT NULL
                );
                "#,
            )
            .unwrap();
        database
            .execute(
                "INSERT INTO current_objects(key, manifest_hash) VALUES(?1, ?2)",
                rusqlite::params![LEGACY_PATH, LEGACY_MANIFEST],
            )
            .unwrap();
        let legacy_index = serde_json::to_vec(&serde_json::json!({
            "versions": {
                "legacy-version": {
                    "version_id": "legacy-version",
                    "manifest_hash": LEGACY_MANIFEST,
                    "logical_path": LEGACY_PATH,
                    "parent_version_ids": [],
                    "state": "confirmed",
                    "created_at_unix": 1,
                    "copied_from_object_id": null,
                    "copied_from_version_id": null,
                    "copied_from_path": null
                }
            },
            "head_version_ids": ["legacy-version"],
            "preferred_head_version_id": "legacy-version"
        }))
        .unwrap();
        database
            .execute(
                "INSERT INTO version_indexes(object_id, index_json) VALUES(?1, ?2)",
                rusqlite::params![LEGACY_OBJECT_ID, legacy_index],
            )
            .unwrap();
    }

    let store = PersistentStore::init_with_sqlite_metadata(root.clone())
        .await
        .unwrap();
    let current = store.list_versions(LEGACY_PATH).await.unwrap().unwrap();
    assert_eq!(current.object_id, LEGACY_OBJECT_ID);
    let migrated_index = store
        .load_version_index_by_object_id(LEGACY_OBJECT_ID)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(migrated_index.object_id, LEGACY_OBJECT_ID);
    assert_eq!(migrated_index.versions.len(), 1);
    assert!(migrated_index.versions.contains_key("legacy-version"));
    assert_eq!(
        migrated_index.preferred_head_version_id.as_deref(),
        Some("legacy-version")
    );
    assert!(
        migrated_index
            .versions
            .values()
            .all(|version| version.object_id == LEGACY_OBJECT_ID)
    );
    drop(store);

    {
        let database = rusqlite::Connection::open(&database_path).unwrap();
        let schema_version: String = database
            .query_row(
                "SELECT value FROM metadata_meta WHERE key = 'schema_version'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let backfill_status: String = database
            .query_row(
                "SELECT value FROM metadata_meta WHERE key = ?1",
                [OBJECT_ID_BACKFILL_KEY],
                |row| row.get(0),
            )
            .unwrap();
        let current_object_id: String = database
            .query_row(
                "SELECT object_id FROM current_objects WHERE key = ?1",
                [LEGACY_PATH],
                |row| row.get(0),
            )
            .unwrap();
        let index_json: Vec<u8> = database
            .query_row(
                "SELECT index_json FROM version_indexes WHERE object_id = ?1",
                [LEGACY_OBJECT_ID],
                |row| row.get(0),
            )
            .unwrap();
        let persisted: serde_json::Value = serde_json::from_slice(&index_json).unwrap();

        assert_eq!(schema_version, METADATA_SCHEMA_VERSION_CURRENT.to_string());
        assert_eq!(backfill_status, "complete");
        assert_eq!(current_object_id, LEGACY_OBJECT_ID);
        assert_eq!(persisted["object_id"], LEGACY_OBJECT_ID);
        assert_eq!(
            persisted["versions"]
                .as_object()
                .unwrap()
                .values()
                .next()
                .unwrap()["object_id"],
            LEGACY_OBJECT_ID
        );
    }

    let reopened = PersistentStore::init_with_sqlite_metadata(root.clone())
        .await
        .unwrap();
    assert_eq!(
        reopened
            .list_versions(LEGACY_PATH)
            .await
            .unwrap()
            .unwrap()
            .object_id,
        LEGACY_OBJECT_ID
    );

    drop(reopened);
    let _ = fs::remove_dir_all(root).await;
}

#[tokio::test]
async fn sqlite_migration_keeps_existing_head_without_logical_path() {
    let root = test_store_dir("legacy-object-id-missing-logical-path");
    let database_path = root.join("state/metadata.sqlite");
    let path = "legacy/current.txt";
    let mut seeded = PersistentStore::init_with_sqlite_metadata(root.clone())
        .await
        .unwrap();
    seeded
        .put_object_versioned(path, Bytes::from_static(b"payload"), PutOptions::default())
        .await
        .unwrap();
    let original = seeded.list_versions(path).await.unwrap().unwrap();
    let object_id = original.object_id.clone();
    let version_id = original.preferred_head_version_id.clone().unwrap();
    drop(seeded);

    {
        let database = rusqlite::Connection::open(&database_path).unwrap();
        database
            .execute(
                "DELETE FROM metadata_meta WHERE key = ?1",
                [OBJECT_ID_BACKFILL_KEY],
            )
            .unwrap();
        let index_json: Vec<u8> = database
            .query_row(
                "SELECT index_json FROM version_indexes WHERE object_id = ?1",
                [&object_id],
                |row| row.get(0),
            )
            .unwrap();
        let mut index: serde_json::Value = serde_json::from_slice(&index_json).unwrap();
        index["versions"][&version_id]["logical_path"] = serde_json::Value::Null;
        database
            .execute(
                "UPDATE version_indexes SET index_json = ?1 WHERE object_id = ?2",
                rusqlite::params![serde_json::to_vec(&index).unwrap(), object_id],
            )
            .unwrap();
    }

    let reopened = PersistentStore::init_with_sqlite_metadata(root.clone())
        .await
        .unwrap();
    let migrated = reopened.list_versions(path).await.unwrap().unwrap();
    assert_eq!(migrated.object_id, object_id);
    assert_eq!(migrated.versions.len(), 1);
    assert_eq!(migrated.head_version_ids, vec![version_id.clone()]);
    assert_eq!(migrated.preferred_head_version_id, Some(version_id));

    drop(reopened);
    let _ = fs::remove_dir_all(root).await;
}

#[tokio::test]
async fn sqlite_migration_ignores_tombstoned_lineage_candidates() {
    const STALE_OBJECT_ID: &str = "legacy-tombstoned-object-id";

    let root = test_store_dir("legacy-object-id-tombstoned-lineage");
    let database_path = root.join("state/metadata.sqlite");
    let path = "legacy/current.txt";
    let payload = Bytes::from_static(b"live payload");
    let mut seeded = PersistentStore::init_with_sqlite_metadata(root.clone())
        .await
        .unwrap();
    seeded
        .put_object_versioned(path, payload.clone(), PutOptions::default())
        .await
        .unwrap();
    let live_index = seeded.list_versions(path).await.unwrap().unwrap();
    let live_object_id = live_index.object_id.clone();
    let live_version_id = live_index.preferred_head_version_id.clone().unwrap();
    let manifest_hash = seeded
        .current_object_entry(path)
        .await
        .unwrap()
        .unwrap()
        .manifest_hash;
    drop(seeded);

    {
        let database = rusqlite::Connection::open(&database_path).unwrap();
        database
            .execute(
                "DELETE FROM metadata_meta WHERE key = ?1",
                [OBJECT_ID_BACKFILL_KEY],
            )
            .unwrap();
        database
            .execute(
                "UPDATE current_objects SET object_id = '' WHERE key = ?1",
                [path],
            )
            .unwrap();

        // The live lineage has a head for the current manifest but predates
        // logical_path, so it is only a manifest-to-key fallback candidate.
        let live_index_json: Vec<u8> = database
            .query_row(
                "SELECT index_json FROM version_indexes WHERE object_id = ?1",
                [&live_object_id],
                |row| row.get(0),
            )
            .unwrap();
        let mut live_index_json: serde_json::Value =
            serde_json::from_slice(&live_index_json).unwrap();
        live_index_json["versions"][&live_version_id]["logical_path"] = serde_json::Value::Null;
        database
            .execute(
                "UPDATE version_indexes SET index_json = ?1 WHERE object_id = ?2",
                rusqlite::params![
                    serde_json::to_vec(&live_index_json).unwrap(),
                    live_object_id
                ],
            )
            .unwrap();

        // A stale lineage contains the same manifest and a direct path match, but
        // its preferred head is a tombstone. It must not claim a live object.
        let stale_index = serde_json::json!({
            "object_id": STALE_OBJECT_ID,
            "versions": {
                "stale-current": {
                    "version_id": "stale-current",
                    "object_id": STALE_OBJECT_ID,
                    "manifest_hash": manifest_hash,
                    "logical_path": path,
                    "parent_version_ids": [],
                    "state": "confirmed",
                    "created_at_unix": 1,
                    "copied_from_object_id": null,
                    "copied_from_version_id": null,
                    "copied_from_path": null
                },
                "stale-tombstone": {
                    "version_id": "stale-tombstone",
                    "object_id": STALE_OBJECT_ID,
                    "manifest_hash": TOMBSTONE_MANIFEST_HASH,
                    "logical_path": path,
                    "parent_version_ids": ["stale-current"],
                    "state": "confirmed",
                    "created_at_unix": 2,
                    "copied_from_object_id": null,
                    "copied_from_version_id": null,
                    "copied_from_path": null
                }
            },
            "head_version_ids": ["stale-tombstone"],
            "preferred_head_version_id": "stale-tombstone"
        });
        database
            .execute(
                "INSERT INTO version_indexes(object_id, index_json) VALUES(?1, ?2)",
                rusqlite::params![STALE_OBJECT_ID, serde_json::to_vec(&stale_index).unwrap()],
            )
            .unwrap();
    }

    let reopened = PersistentStore::init_with_sqlite_metadata(root.clone())
        .await
        .unwrap();
    let migrated = reopened.list_versions(path).await.unwrap().unwrap();
    assert_eq!(migrated.object_id, live_object_id);
    assert_eq!(
        reopened
            .get_object(path, None, None, ObjectReadMode::Preferred)
            .await
            .unwrap(),
        payload
    );

    drop(reopened);
    let _ = fs::remove_dir_all(root).await;
}

#[tokio::test]
async fn sqlite_migration_does_not_rewrite_indexes_with_persisted_object_ids() {
    let root = test_store_dir("object-id-migration-already-persisted");
    let database_path = root.join("state/metadata.sqlite");
    let mut seeded = PersistentStore::init_with_sqlite_metadata(root.clone())
        .await
        .unwrap();
    seeded
        .put_object_versioned(
            "already-migrated.txt",
            Bytes::from_static(b"payload"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let object_id = seeded
        .list_versions("already-migrated.txt")
        .await
        .unwrap()
        .unwrap()
        .object_id;
    drop(seeded);

    let persisted_index: Vec<u8> = {
        let database = rusqlite::Connection::open(&database_path).unwrap();
        let index_json = database
            .query_row(
                "SELECT index_json FROM version_indexes WHERE object_id = ?1",
                [&object_id],
                |row| row.get(0),
            )
            .unwrap();
        database
            .execute(
                "DELETE FROM metadata_meta WHERE key = ?1",
                [OBJECT_ID_BACKFILL_KEY],
            )
            .unwrap();
        index_json
    };

    let reopened = PersistentStore::init_with_sqlite_metadata(root.clone())
        .await
        .unwrap();
    assert_eq!(
        reopened
            .list_versions("already-migrated.txt")
            .await
            .unwrap()
            .unwrap()
            .object_id,
        object_id
    );
    drop(reopened);

    let database = rusqlite::Connection::open(&database_path).unwrap();
    let index_after: Vec<u8> = database
        .query_row(
            "SELECT index_json FROM version_indexes WHERE object_id = ?1",
            [&object_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(index_after, persisted_index);

    let _ = fs::remove_dir_all(root).await;
}

#[tokio::test]
async fn sqlite_migration_repairs_empty_persisted_index_identity() {
    let root = test_store_dir("object-id-migration-empty-persisted-index");
    let database_path = root.join("state/metadata.sqlite");
    let mut seeded = PersistentStore::init_with_sqlite_metadata(root.clone())
        .await
        .unwrap();
    seeded
        .put_object_versioned(
            "empty-persisted-index.txt",
            Bytes::from_static(b"payload"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let versions = seeded
        .list_versions("empty-persisted-index.txt")
        .await
        .unwrap()
        .unwrap();
    let object_id = versions.object_id;
    let version_id = versions.preferred_head_version_id.unwrap();
    drop(seeded);

    {
        let database = rusqlite::Connection::open(&database_path).unwrap();
        database
            .execute(
                "DELETE FROM metadata_meta WHERE key = ?1",
                [OBJECT_ID_BACKFILL_KEY],
            )
            .unwrap();
        database
            .execute(
                "UPDATE current_objects SET object_id = '' WHERE key = ?1",
                ["empty-persisted-index.txt"],
            )
            .unwrap();
        database
            .execute(
                "UPDATE version_indexes SET object_id = '' WHERE object_id = ?1",
                [&object_id],
            )
            .unwrap();
    }

    let reopened = PersistentStore::init_with_sqlite_metadata(root.clone())
        .await
        .unwrap();
    assert_eq!(
        reopened
            .list_versions("empty-persisted-index.txt")
            .await
            .unwrap()
            .unwrap()
            .object_id,
        object_id
    );
    drop(reopened);

    let database = rusqlite::Connection::open(&database_path).unwrap();
    let index_json: Vec<u8> = database
        .query_row(
            "SELECT index_json FROM version_indexes WHERE object_id = ?1",
            [&object_id],
            |row| row.get(0),
        )
        .unwrap();
    let index: serde_json::Value = serde_json::from_slice(&index_json).unwrap();
    assert_eq!(index["object_id"], object_id);
    assert_eq!(index["versions"][&version_id]["object_id"], object_id);
    let empty_row_count: i64 = database
        .query_row(
            "SELECT COUNT(*) FROM version_indexes WHERE object_id = ''",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(empty_row_count, 0);

    let _ = fs::remove_dir_all(root).await;
}

#[test]
fn version_index_decode_normalizes_mismatched_payload_identity() {
    let payload = serde_json::to_vec(&serde_json::json!({
        "object_id": "payload-object-id",
        "versions": {
            "version": {
                "version_id": "version",
                "object_id": "payload-version-object-id",
                "manifest_hash": "manifest",
                "logical_path": "path",
                "parent_version_ids": [],
                "state": "confirmed",
                "created_at_unix": 1,
                "copied_from_object_id": null,
                "copied_from_version_id": null,
                "copied_from_path": null
            }
        },
        "head_version_ids": ["version"],
        "preferred_head_version_id": "version"
    }))
    .unwrap();

    let index = decode_version_index("row-object-id", &payload, "test").unwrap();
    assert!(index.identity_was_normalized);
    assert_eq!(index.object_id, "row-object-id");
    assert_eq!(index.versions["version"].object_id, "row-object-id");
}

async fn version_index_keyset_scan_includes_empty_persisted_object_id_impl(
    backend: StorageTestBackend,
) {
    let (root, store) = backend
        .init_store("version-index-keyset-empty-persisted-object-id")
        .await;
    let index = empty_version_index("payload-object-id");
    store
        .metadata_store
        .persist_version_index_by_object_id("", &index)
        .await
        .unwrap();
    store
        .metadata_store
        .persist_version_index_by_object_id(
            "later-object-id",
            &empty_version_index("later-object-id"),
        )
        .await
        .unwrap();

    let first_page = store
        .metadata_store
        .load_version_indexes_after(None, 1)
        .await
        .unwrap();
    assert_eq!(first_page.len(), 1);
    assert_eq!(first_page[0].persisted_object_id, "");
    assert_eq!(first_page[0].object_id, "payload-object-id");
    assert!(first_page[0].identity_was_normalized);
    let second_page = store
        .metadata_store
        .load_version_indexes_after(Some(""), 1)
        .await
        .unwrap();
    assert_eq!(second_page.len(), 1);
    assert_eq!(second_page[0].persisted_object_id, "later-object-id");

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    version_index_keyset_scan_includes_empty_persisted_object_id_impl,
    version_index_keyset_scan_includes_empty_persisted_object_id,
    version_index_keyset_scan_includes_empty_persisted_object_id_turso
);

#[tokio::test]
async fn sqlite_migration_keeps_preferred_head_for_duplicate_legacy_current_object_ids() {
    let root = test_store_dir("duplicate-legacy-object-id-migration");
    let database_path = root.join("state/metadata.sqlite");
    let mut seeded = PersistentStore::init_with_sqlite_metadata(root.clone())
        .await
        .unwrap();
    let created = seeded
        .put_object_versioned(
            "legacy/a.txt",
            Bytes::from_static(b"preferred history"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        seeded
            .rename_object_path("legacy/a.txt", "legacy/b.txt", false)
            .await
            .unwrap(),
        PathMutationResult::Applied
    );
    let original = seeded.list_versions("legacy/b.txt").await.unwrap().unwrap();
    let original_version_count = original.versions.len();
    let original_preferred_head = original.preferred_head_version_id.clone();
    let current_entry = seeded
        .current_object_entry("legacy/b.txt")
        .await
        .unwrap()
        .unwrap();
    seeded
        .upsert_current_object("legacy/a.txt", current_entry)
        .await
        .unwrap();
    drop(seeded);

    {
        let database = rusqlite::Connection::open(&database_path).unwrap();
        database
            .execute(
                "DELETE FROM metadata_meta WHERE key = ?1",
                [OBJECT_ID_BACKFILL_KEY],
            )
            .unwrap();
    }

    let store = PersistentStore::init_with_sqlite_metadata(root.clone())
        .await
        .unwrap();
    let a = store.list_versions("legacy/a.txt").await.unwrap().unwrap();
    let b = store.list_versions("legacy/b.txt").await.unwrap().unwrap();
    assert_ne!(a.object_id, created.object_id);
    assert_eq!(b.object_id, created.object_id);
    assert_eq!(b.versions.len(), original_version_count);
    assert_eq!(b.preferred_head_version_id, original_preferred_head);
    assert_eq!(
        store
            .current_path_for_object_id(&b.object_id)
            .await
            .unwrap(),
        Some("legacy/b.txt".to_string())
    );
    assert_eq!(
        store
            .current_path_for_object_id(&a.object_id)
            .await
            .unwrap(),
        Some("legacy/a.txt".to_string())
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

#[tokio::test]
async fn sqlite_migration_recovers_legacy_identity_from_manifest_when_path_is_stale() {
    let root = test_store_dir("stale-legacy-object-id-migration");
    let database_path = root.join("state/metadata.sqlite");
    let path = "renamed/current.txt";
    let mut seeded = PersistentStore::init_with_sqlite_metadata(root.clone())
        .await
        .unwrap();
    seeded
        .put_object_versioned(path, Bytes::from_static(b"payload"), PutOptions::default())
        .await
        .unwrap();
    let original = seeded.list_versions(path).await.unwrap().unwrap();
    let object_id = original.object_id.clone();
    let version_id = original.preferred_head_version_id.clone().unwrap();
    let version_count = original.versions.len();
    drop(seeded);

    {
        let database = rusqlite::Connection::open(&database_path).unwrap();
        database
            .execute(
                "DELETE FROM metadata_meta WHERE key = ?1",
                [OBJECT_ID_BACKFILL_KEY],
            )
            .unwrap();
        database
            .execute(
                "UPDATE current_objects SET object_id = '' WHERE key = ?1",
                [path],
            )
            .unwrap();
        let index_json: Vec<u8> = database
            .query_row(
                "SELECT index_json FROM version_indexes WHERE object_id = ?1",
                [&object_id],
                |row| row.get(0),
            )
            .unwrap();
        let mut index: serde_json::Value = serde_json::from_slice(&index_json).unwrap();
        index["versions"][&version_id]["logical_path"] =
            serde_json::Value::String("renamed/previous-name.txt".to_string());
        database
            .execute(
                "UPDATE version_indexes SET index_json = ?1 WHERE object_id = ?2",
                rusqlite::params![serde_json::to_vec(&index).unwrap(), object_id],
            )
            .unwrap();
    }

    let reopened = PersistentStore::init_with_sqlite_metadata(root.clone())
        .await
        .unwrap();
    let migrated = reopened.list_versions(path).await.unwrap().unwrap();
    assert_eq!(migrated.object_id, object_id);
    assert_eq!(migrated.versions.len(), version_count);
    assert_eq!(migrated.preferred_head_version_id, Some(version_id));
    assert_eq!(
        reopened
            .list_versions_by_object_id(&object_id)
            .await
            .unwrap()
            .unwrap()
            .key,
        path
    );

    drop(reopened);
    let _ = fs::remove_dir_all(root).await;
}

async fn synthetic_migration_version_extends_preferred_head_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("migration-version-parent").await;
    store
        .put_object_versioned(
            "legacy/current.txt",
            Bytes::from_static(b"original"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let original = store
        .list_versions("legacy/current.txt")
        .await
        .unwrap()
        .unwrap();
    let original_head = original.preferred_head_version_id.unwrap();

    store
        .ensure_migrated_object_version(
            &original.object_id,
            "legacy/current.txt",
            "legacy-migrated-manifest",
            unix_ts(),
        )
        .await
        .unwrap();
    let migrated = store
        .load_version_index_by_object_id(&original.object_id)
        .await
        .unwrap()
        .unwrap();
    let synthetic = migrated
        .versions
        .values()
        .find(|record| record.manifest_hash == "legacy-migrated-manifest")
        .unwrap();
    assert_eq!(synthetic.parent_version_ids, vec![original_head]);
    assert_eq!(
        migrated.head_version_ids,
        vec![synthetic.version_id.clone()]
    );
    assert_eq!(
        migrated.preferred_head_version_id.as_deref(),
        Some(synthetic.version_id.as_str())
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    synthetic_migration_version_extends_preferred_head_impl,
    synthetic_migration_version_extends_preferred_head,
    synthetic_migration_version_extends_preferred_head_turso
);

async fn synthetic_migration_version_reconciles_nonpreferred_current_manifest_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend
        .init_store("migration-version-reconciles-current-manifest")
        .await;
    let path = "legacy/current.txt";
    store
        .put_object_versioned(path, Bytes::from_static(b"current"), PutOptions::default())
        .await
        .unwrap();
    let current = store.current_object_entry(path).await.unwrap().unwrap();
    let mut index = store
        .load_version_index_by_object_id(&current.object_id)
        .await
        .unwrap()
        .unwrap();
    let original_head = index.preferred_head_version_id.clone().unwrap();
    let original_created_at = index.versions[&original_head].created_at_unix;
    let competing_head_id = "legacy-competing-head".to_string();
    index.versions.insert(
        competing_head_id.clone(),
        FileVersionRecord {
            version_id: competing_head_id.clone(),
            object_id: current.object_id.clone(),
            manifest_hash: "legacy-other-manifest".to_string(),
            logical_path: Some(path.to_string()),
            parent_version_ids: Vec::new(),
            state: VersionConsistencyState::Confirmed,
            created_at_unix: original_created_at.saturating_add(1),
            copied_from_object_id: None,
            copied_from_version_id: None,
            copied_from_path: None,
        },
    );
    index.head_version_ids = recompute_head_version_ids(&index);
    index.preferred_head_version_id = choose_preferred_head(&index);
    assert_eq!(
        index.preferred_head_version_id.as_deref(),
        Some(competing_head_id.as_str())
    );
    store
        .persist_version_index_by_object_id(&current.object_id, &index)
        .await
        .unwrap();

    store
        .ensure_migrated_object_version(&current.object_id, path, &current.manifest_hash, unix_ts())
        .await
        .unwrap();
    let migrated = store
        .load_version_index_by_object_id(&current.object_id)
        .await
        .unwrap()
        .unwrap();
    let preferred_head = migrated
        .preferred_head_version_id
        .as_ref()
        .and_then(|version_id| migrated.versions.get(version_id))
        .unwrap();
    assert_eq!(preferred_head.manifest_hash, current.manifest_hash);
    let synthetic = migrated
        .versions
        .values()
        .find(|record| {
            record.version_id.starts_with("migration-")
                && record.manifest_hash == current.manifest_hash
        })
        .unwrap();
    assert_eq!(synthetic.parent_version_ids, vec![competing_head_id]);
    assert!(migrated.head_version_ids.contains(&synthetic.version_id));

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    synthetic_migration_version_reconciles_nonpreferred_current_manifest_impl,
    synthetic_migration_version_reconciles_nonpreferred_current_manifest,
    synthetic_migration_version_reconciles_nonpreferred_current_manifest_turso
);

async fn write_storage_pool_config(root: &Path, config: &StoragePoolConfig) {
    fs::create_dir_all(root.join("state")).await.unwrap();
    fs::write(
        root.join("state").join("storage-pool.json"),
        serde_json::to_vec_pretty(config).unwrap(),
    )
    .await
    .unwrap();
}

fn storage_path(id: &str, path: PathBuf, state: StoragePathState) -> StoragePathConfig {
    StoragePathConfig {
        id: id.to_string(),
        path,
        state,
        weight: 1,
        reserve_bytes: 0,
    }
}

#[tokio::test]
async fn storage_pool_rejects_overlapping_paths() {
    let root = test_store_dir("storage-pool-overlap");
    let first = root.join("first");
    let nested = first.join("nested");
    fs::create_dir_all(&first).await.unwrap();
    let config = StoragePoolConfig {
        version: STORAGE_POOL_CONFIG_VERSION,
        paths: vec![
            storage_path("first", first, StoragePathState::Active),
            storage_path("nested", nested, StoragePathState::Active),
        ],
    };

    let error = match StoragePool::from_test_config(root.join("storage-pool.json"), config).await {
        Ok(_) => panic!("overlapping storage paths must be rejected"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("must not overlap"));

    let _ = fs::remove_dir_all(root).await;
}

async fn storage_pool_legacy_mode_remains_readable_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("storage-pool-legacy").await;
    let payload = Bytes::from_static(b"legacy storage pool data");
    let hash = hash_hex(&payload);
    store
        .put_object_versioned("legacy.txt", payload.clone(), PutOptions::default())
        .await
        .unwrap();

    assert!(
        store
            .chunk_path_for_test(&hash)
            .starts_with(root.join("chunks"))
    );
    assert_eq!(store.storage_pool_config().paths.len(), 1);
    assert_eq!(store.storage_pool_config().paths[0].id, "legacy-primary");

    drop(store);
    let store = backend.open_store(root.clone()).await;
    let read = store
        .get_object("legacy.txt", None, None, ObjectReadMode::Preferred)
        .await
        .unwrap();
    assert_eq!(read, payload);

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    storage_pool_legacy_mode_remains_readable_impl,
    storage_pool_legacy_mode_remains_readable,
    storage_pool_legacy_mode_remains_readable_turso
);

async fn storage_pool_distributes_restarts_and_rebalances_impl(backend: StorageTestBackend) {
    let root = test_store_dir(&format!("storage-pool-multipath-{}", backend.suffix()));
    let first = root.join("first-disk");
    let second = root.join("second-disk");
    fs::create_dir_all(&first).await.unwrap();
    fs::create_dir_all(&second).await.unwrap();
    let mut config = StoragePoolConfig {
        version: STORAGE_POOL_CONFIG_VERSION,
        paths: vec![
            storage_path("first", first.clone(), StoragePathState::Active),
            storage_path("second", second.clone(), StoragePathState::Active),
        ],
    };
    write_storage_pool_config(&root, &config).await;

    let mut store = backend.open_store(root.clone()).await;
    let mut payloads_by_path = HashMap::new();
    for candidate in 0u16..1024 {
        let payload = format!("storage-pool-payload-{candidate}").into_bytes();
        let hash = hash_hex(&payload);
        let selected = store
            .storage_pool
            .select_write_path(&hash, payload.len() as u64)
            .await
            .unwrap()
            .config
            .id
            .clone();
        payloads_by_path.entry(selected).or_insert((hash, payload));
        if payloads_by_path.len() == 2 {
            break;
        }
    }
    assert_eq!(
        payloads_by_path.len(),
        2,
        "both storage paths must be selectable"
    );

    let mut objects = Vec::new();
    for path_id in ["first", "second"] {
        let (hash, payload) = payloads_by_path.remove(path_id).unwrap();
        let key = format!("pool/{path_id}.bin");
        store
            .put_object_versioned(&key, Bytes::from(payload.clone()), PutOptions::default())
            .await
            .unwrap();
        let expected_root = if path_id == "first" { &first } else { &second };
        assert!(store.chunk_path_for_test(&hash).starts_with(expected_root));
        objects.push((key, payload));
    }

    let initial_stats = store.storage_pool_paths().await;
    assert_eq!(initial_stats.len(), 2);
    assert!(initial_stats.iter().all(|path| path.available));
    assert!(initial_stats.iter().any(|path| path.chunk_store_bytes > 0));

    drop(store);
    let store = backend.open_store(root.clone()).await;
    for (key, payload) in &objects {
        let read = store
            .get_object(key, None, None, ObjectReadMode::Preferred)
            .await
            .unwrap();
        assert_eq!(&read[..], payload.as_slice());
    }

    drop(store);
    config.paths[1].state = StoragePathState::Draining;
    write_storage_pool_config(&root, &config).await;
    let store = backend.open_store(root.clone()).await;
    let report = store.rebalance_storage_pool().await.unwrap();
    assert!(report.moved_chunks >= 1);

    let rebalanced_stats = store.storage_pool_paths().await;
    let drained = rebalanced_stats
        .iter()
        .find(|path| path.id == "second")
        .unwrap();
    assert_eq!(drained.state, StoragePathState::Draining);
    assert_eq!(drained.chunk_store_bytes, 0);
    assert_eq!(drained.manifest_store_bytes, 0);
    for (key, payload) in &objects {
        let read = store
            .get_object(key, None, None, ObjectReadMode::Preferred)
            .await
            .unwrap();
        assert_eq!(&read[..], payload.as_slice());
    }

    drop(store);
    let store = backend.open_store(root.clone()).await;
    for (key, payload) in &objects {
        let read = store
            .get_object(key, None, None, ObjectReadMode::Preferred)
            .await
            .unwrap();
        assert_eq!(&read[..], payload.as_slice());
    }

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    storage_pool_distributes_restarts_and_rebalances_impl,
    storage_pool_distributes_restarts_and_rebalances,
    storage_pool_distributes_restarts_and_rebalances_turso
);

async fn storage_pool_recovers_pending_location_after_restart_impl(backend: StorageTestBackend) {
    let root = test_store_dir(&format!("storage-pool-pending-{}", backend.suffix()));
    let data_path = root.join("data-disk");
    fs::create_dir_all(&data_path).await.unwrap();
    write_storage_pool_config(
        &root,
        &StoragePoolConfig {
            version: STORAGE_POOL_CONFIG_VERSION,
            paths: vec![storage_path("data", data_path, StoragePathState::Active)],
        },
    )
    .await;

    let store = backend.open_store(root.clone()).await;
    let payload = b"pending storage location";
    let hash = hash_hex(payload);
    let target = store
        .storage_pool
        .select_write_path(&hash, payload.len() as u64)
        .await
        .unwrap();
    let target_path = content_path_in_runtime(target, StorageContentKind::Chunk, &hash).unwrap();
    write_atomic(&target_path, payload).await.unwrap();
    store
        .metadata_store
        .persist_storage_location(&StorageLocationRecord {
            kind: StorageContentKind::Chunk,
            hash: hash.clone(),
            path_id: target.config.id.clone(),
            size_bytes: payload.len() as u64,
            state: StorageLocationState::Pending,
        })
        .await
        .unwrap();

    drop(store);
    let store = backend.open_store(root.clone()).await;
    assert_eq!(
        store.read_chunk_payload(&hash).await.unwrap().as_deref(),
        Some(payload.as_slice())
    );
    let locations = store.metadata_store.load_storage_locations().await.unwrap();
    assert!(locations.iter().any(|location| {
        location.kind == StorageContentKind::Chunk
            && location.hash == hash
            && location.state == StorageLocationState::Available
    }));

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    storage_pool_recovers_pending_location_after_restart_impl,
    storage_pool_recovers_pending_location_after_restart,
    storage_pool_recovers_pending_location_after_restart_turso
);

async fn load_admin_audit_event_from_metadata_db(
    backend: StorageTestBackend,
    metadata_db_path: &Path,
    event_id: &str,
) -> AdminAuditEvent {
    match backend {
        StorageTestBackend::Sqlite => {
            let db = rusqlite::Connection::open(metadata_db_path).unwrap();
            let payload: Vec<u8> = db
                .query_row(
                    "SELECT event_json FROM admin_audit_events WHERE event_id = ?1",
                    rusqlite::params![event_id],
                    |row| row.get(0),
                )
                .unwrap();
            serde_json::from_slice(&payload).unwrap()
        }
        #[cfg(feature = "turso-metadata")]
        StorageTestBackend::Turso => {
            let db = turso::Builder::new_local(&metadata_db_path.to_string_lossy())
                .build()
                .await
                .unwrap();
            let conn = db.connect().unwrap();
            let mut rows = conn
                .query(
                    "SELECT event_json FROM admin_audit_events WHERE event_id = ?1",
                    (event_id,),
                )
                .await
                .unwrap();
            let row = rows.next().await.unwrap().expect("expected audit row");
            let payload = match row.get_value(0).unwrap() {
                turso::Value::Blob(value) => value,
                turso::Value::Text(value) => value.into_bytes(),
                other => panic!("unexpected audit payload type: {other:?}"),
            };
            serde_json::from_slice(&payload).unwrap()
        }
    }
}

async fn load_data_change_event_from_metadata_db(
    backend: StorageTestBackend,
    metadata_db_path: &Path,
    event_id: &str,
) -> DataChangeEvent {
    match backend {
        StorageTestBackend::Sqlite => {
            let db = rusqlite::Connection::open(metadata_db_path).unwrap();
            let payload: Vec<u8> = db
                .query_row(
                    "SELECT event_json FROM data_change_events WHERE event_id = ?1",
                    rusqlite::params![event_id],
                    |row| row.get(0),
                )
                .unwrap();
            serde_json::from_slice(&payload).unwrap()
        }
        #[cfg(feature = "turso-metadata")]
        StorageTestBackend::Turso => {
            let db = turso::Builder::new_local(&metadata_db_path.to_string_lossy())
                .build()
                .await
                .unwrap();
            let conn = db.connect().unwrap();
            let mut rows = conn
                .query(
                    "SELECT event_json FROM data_change_events WHERE event_id = ?1",
                    (event_id,),
                )
                .await
                .unwrap();
            let row = rows
                .next()
                .await
                .unwrap()
                .expect("expected data change row");
            let payload = match row.get_value(0).unwrap() {
                turso::Value::Blob(value) => value,
                turso::Value::Text(value) => value.into_bytes(),
                other => panic!("unexpected data change payload type: {other:?}"),
            };
            serde_json::from_slice(&payload).unwrap()
        }
    }
}

async fn persist_raw_media_cache_record(
    backend: StorageTestBackend,
    metadata_db_path: &Path,
    content_fingerprint: &str,
    payload: &[u8],
) {
    match backend {
        StorageTestBackend::Sqlite => {
            let db = rusqlite::Connection::open(metadata_db_path).unwrap();
            db.execute(
                "INSERT INTO media_cache (content_fingerprint, metadata_json)
                 VALUES (?1, ?2)
                 ON CONFLICT(content_fingerprint) DO UPDATE SET metadata_json = excluded.metadata_json",
                rusqlite::params![content_fingerprint, payload],
            )
            .unwrap();
        }
        #[cfg(feature = "turso-metadata")]
        StorageTestBackend::Turso => {
            let db = turso::Builder::new_local(&metadata_db_path.to_string_lossy())
                .build()
                .await
                .unwrap();
            let conn = db.connect().unwrap();
            conn.execute(
                "INSERT INTO media_cache (content_fingerprint, metadata_json)
                 VALUES (?1, ?2)
                 ON CONFLICT(content_fingerprint) DO UPDATE SET metadata_json = excluded.metadata_json",
                (content_fingerprint, payload.to_vec()),
            )
            .await
            .unwrap();
        }
    }
}

#[test]
fn preferred_head_prioritizes_confirmed_over_newer_provisional() {
    let mut index = empty_version_index("k");
    index.versions.insert(
        "v-old-confirmed".to_string(),
        mk_record("v-old-confirmed", VersionConsistencyState::Confirmed, 10),
    );
    index.versions.insert(
        "v-new-provisional".to_string(),
        mk_record(
            "v-new-provisional",
            VersionConsistencyState::Provisional,
            100,
        ),
    );
    index.head_version_ids = vec![
        "v-old-confirmed".to_string(),
        "v-new-provisional".to_string(),
    ];

    let preferred = choose_preferred_head(&index);
    assert_eq!(preferred.as_deref(), Some("v-old-confirmed"));
}

#[test]
fn exif_gps_coordinate_rejects_non_finite_rationals() {
    let value = exif::Value::Rational(vec![
        exif::Rational { num: 0, denom: 0 },
        exif::Rational { num: 1, denom: 1 },
        exif::Rational { num: 1, denom: 1 },
    ]);

    assert_eq!(exif_gps_coordinate(&value), None);
}

#[test]
fn preferred_head_uses_latest_when_same_state() {
    let mut index = empty_version_index("k");
    index.versions.insert(
        "v1".to_string(),
        mk_record("v1", VersionConsistencyState::Confirmed, 11),
    );
    index.versions.insert(
        "v2".to_string(),
        mk_record("v2", VersionConsistencyState::Confirmed, 22),
    );
    index.head_version_ids = vec!["v1".to_string(), "v2".to_string()];

    let preferred = choose_preferred_head(&index);
    assert_eq!(preferred.as_deref(), Some("v2"));
}

#[test]
fn preferred_head_none_for_empty_heads() {
    let index = empty_version_index("k");
    assert!(choose_preferred_head(&index).is_none());
}

#[test]
fn preferred_head_reason_is_confirmed_preferred() {
    let mut index = empty_version_index("k");
    index.versions.insert(
        "v-confirmed".to_string(),
        mk_record("v-confirmed", VersionConsistencyState::Confirmed, 10),
    );
    index.versions.insert(
        "v-provisional".to_string(),
        mk_record("v-provisional", VersionConsistencyState::Provisional, 20),
    );
    index.head_version_ids = vec!["v-confirmed".to_string(), "v-provisional".to_string()];

    let preferred = choose_preferred_head_with_reason(&index);
    assert!(matches!(
        preferred,
        Some((_, PreferredHeadReason::ConfirmedPreferredOverProvisional))
    ));
}

#[test]
fn preferred_head_reason_uses_tiebreak_when_needed() {
    let mut index = empty_version_index("k");
    index.versions.insert(
        "v-aaa".to_string(),
        mk_record("v-aaa", VersionConsistencyState::Confirmed, 10),
    );
    index.versions.insert(
        "v-bbb".to_string(),
        mk_record("v-bbb", VersionConsistencyState::Confirmed, 10),
    );
    index.head_version_ids = vec!["v-aaa".to_string(), "v-bbb".to_string()];

    let preferred = choose_preferred_head_with_reason(&index);
    assert!(matches!(
        preferred,
        Some((_, PreferredHeadReason::DeterministicTiebreakVersionId))
    ));
}

#[test]
fn preferred_head_reason_falls_back_to_provisional_when_no_confirmed() {
    let mut index = empty_version_index("k");
    index.versions.insert(
        "v-old".to_string(),
        mk_record("v-old", VersionConsistencyState::Provisional, 10),
    );
    index.versions.insert(
        "v-new".to_string(),
        mk_record("v-new", VersionConsistencyState::Provisional, 20),
    );
    index.head_version_ids = vec!["v-old".to_string(), "v-new".to_string()];

    let preferred = choose_preferred_head_with_reason(&index);
    assert!(matches!(
        preferred,
        Some((_, PreferredHeadReason::ProvisionalFallbackNoConfirmed))
    ));
}

#[test]
fn manifest_hash_preferred_uses_confirmed_when_provisional_is_newer() {
    let mut index = empty_version_index("k");
    index.versions.insert(
        "v-confirmed".to_string(),
        mk_record("v-confirmed", VersionConsistencyState::Confirmed, 10),
    );
    index.versions.insert(
        "v-provisional".to_string(),
        mk_record("v-provisional", VersionConsistencyState::Provisional, 100),
    );
    index.head_version_ids = vec!["v-confirmed".to_string(), "v-provisional".to_string()];

    let selected = manifest_hash_for_read_mode(&index, ObjectReadMode::Preferred);
    assert_eq!(selected.as_deref(), Some("m-v-confirmed"));
}

#[test]
fn manifest_hash_confirmed_only_returns_none_without_confirmed_heads() {
    let mut index = empty_version_index("k");
    index.versions.insert(
        "v1".to_string(),
        mk_record("v1", VersionConsistencyState::Provisional, 10),
    );
    index.versions.insert(
        "v2".to_string(),
        mk_record("v2", VersionConsistencyState::Provisional, 20),
    );
    index.head_version_ids = vec!["v1".to_string(), "v2".to_string()];

    let selected = manifest_hash_for_read_mode(&index, ObjectReadMode::ConfirmedOnly);
    assert!(selected.is_none());
}

#[test]
fn manifest_hash_confirmed_only_picks_latest_confirmed_head() {
    let mut index = empty_version_index("k");
    index.versions.insert(
        "v-confirmed-old".to_string(),
        mk_record("v-confirmed-old", VersionConsistencyState::Confirmed, 10),
    );
    index.versions.insert(
        "v-confirmed-new".to_string(),
        mk_record("v-confirmed-new", VersionConsistencyState::Confirmed, 20),
    );
    index.versions.insert(
        "v-provisional".to_string(),
        mk_record("v-provisional", VersionConsistencyState::Provisional, 30),
    );
    index.head_version_ids = vec![
        "v-confirmed-old".to_string(),
        "v-confirmed-new".to_string(),
        "v-provisional".to_string(),
    ];

    let selected = manifest_hash_for_read_mode(&index, ObjectReadMode::ConfirmedOnly);
    assert_eq!(selected.as_deref(), Some("m-v-confirmed-new"));
}

#[test]
fn manifest_hash_provisional_allowed_picks_latest_head_regardless_of_state() {
    let mut index = empty_version_index("k");
    index.versions.insert(
        "v-confirmed".to_string(),
        mk_record("v-confirmed", VersionConsistencyState::Confirmed, 10),
    );
    index.versions.insert(
        "v-provisional".to_string(),
        mk_record("v-provisional", VersionConsistencyState::Provisional, 20),
    );
    index.head_version_ids = vec!["v-confirmed".to_string(), "v-provisional".to_string()];

    let selected = manifest_hash_for_read_mode(&index, ObjectReadMode::ProvisionalAllowed);
    assert_eq!(selected.as_deref(), Some("m-v-provisional"));
}

async fn reconcile_marker_roundtrip_is_detected_impl(backend: StorageTestBackend) {
    let (root, store) = backend.init_store("reconcile-marker").await;

    assert!(
        !store
            .has_reconcile_marker("node-a", "key-a", "source-v1")
            .await
            .unwrap()
    );

    store
        .mark_reconciled("node-a", "key-a", "source-v1", Some("local-v1"))
        .await
        .unwrap();

    assert!(
        store
            .has_reconcile_marker("node-a", "key-a", "source-v1")
            .await
            .unwrap()
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    reconcile_marker_roundtrip_is_detected_impl,
    reconcile_marker_roundtrip_is_detected,
    reconcile_marker_roundtrip_is_detected_turso
);

async fn list_provisional_versions_filters_and_sorts_by_key_then_time_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("provisional-list").await;

    store
        .put_object_versioned(
            "z-key",
            Bytes::from_static(b"confirmed"),
            PutOptions {
                state: VersionConsistencyState::Confirmed,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    store
        .put_object_versioned(
            "b-key",
            Bytes::from_static(b"prov-b"),
            PutOptions {
                state: VersionConsistencyState::Provisional,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    store
        .put_object_versioned(
            "a-key",
            Bytes::from_static(b"prov-a"),
            PutOptions {
                state: VersionConsistencyState::Provisional,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let provisional = store.list_provisional_versions().await.unwrap();
    assert_eq!(provisional.len(), 2);
    assert_eq!(provisional[0].key, "a-key");
    assert_eq!(provisional[1].key, "b-key");
    assert!(
        provisional
            .iter()
            .all(|entry| entry.state == VersionConsistencyState::Provisional)
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    list_provisional_versions_filters_and_sorts_by_key_then_time_impl,
    list_provisional_versions_filters_and_sorts_by_key_then_time,
    list_provisional_versions_filters_and_sorts_by_key_then_time_turso
);

async fn cleanup_unreferenced_dry_run_reports_without_deleting_impl(backend: StorageTestBackend) {
    let (root, store) = backend.init_store("cleanup-dry-run").await;

    let orphan_chunk_payload = b"orphan-chunk";
    let orphan_chunk_hash = hash_hex(orphan_chunk_payload);
    let orphan_chunk_path = store.chunk_path_for_test(&orphan_chunk_hash);
    fs::create_dir_all(orphan_chunk_path.parent().unwrap())
        .await
        .unwrap();
    fs::write(&orphan_chunk_path, orphan_chunk_payload)
        .await
        .unwrap();

    let orphan_manifest = ObjectManifest {
        key: "orphan-key".to_string(),
        total_size_bytes: orphan_chunk_payload.len(),
        chunks: vec![ChunkRef {
            hash: orphan_chunk_hash.clone(),
            size_bytes: orphan_chunk_payload.len(),
        }],
    };
    let orphan_manifest_bytes = serde_json::to_vec_pretty(&orphan_manifest).unwrap();
    let orphan_manifest_hash = hash_hex(&orphan_manifest_bytes);
    let orphan_manifest_path = store.manifest_path_for_test(&orphan_manifest_hash);
    fs::write(&orphan_manifest_path, orphan_manifest_bytes)
        .await
        .unwrap();

    let report = store.cleanup_unreferenced(0, true).await.unwrap();
    assert_eq!(report.deleted_manifests, 0);
    assert_eq!(report.deleted_chunks, 0);
    assert!(report.protected_manifests == 0);
    assert!(fs::try_exists(&orphan_manifest_path).await.unwrap());
    assert!(fs::try_exists(&orphan_chunk_path).await.unwrap());

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    cleanup_unreferenced_dry_run_reports_without_deleting_impl,
    cleanup_unreferenced_dry_run_reports_without_deleting,
    cleanup_unreferenced_dry_run_reports_without_deleting_turso
);

async fn cleanup_snapshot_allows_repair_pin_registration_during_sweep_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("cleanup-repair-pin-concurrency").await;
    let put = store
        .put_object_versioned(
            "live.bin",
            Bytes::from_static(b"live content"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let reference = store
        .retained_content()
        .await
        .unwrap()
        .reference_for_subject("live.bin")
        .unwrap()
        .clone();
    let task = content_recovery::ContentRepairTask::new(reference, true);
    let hook = CleanupUnreferencedTestHook::new();
    store.set_cleanup_unreferenced_test_hook(Some(hook.clone()));

    let cleanup = store.cleanup_unreferenced(0, false);
    tokio::pin!(cleanup);
    tokio::select! {
        _ = hook.wait_until_started() => {},
        result = &mut cleanup => panic!("cleanup completed before its test hook: {result:?}"),
    }

    tokio::time::timeout(
        Duration::from_millis(250),
        store.persist_content_repair_task(&task),
    )
    .await
    .expect("repair pin registration must not wait for the file sweep")
    .unwrap();
    hook.release_sweep();
    cleanup.await.unwrap();
    assert!(
        store
            .content_repair_tasks()
            .await
            .unwrap()
            .iter()
            .any(|pending| pending.reference.manifest_hash == put.manifest_hash)
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    cleanup_snapshot_allows_repair_pin_registration_during_sweep_impl,
    cleanup_snapshot_allows_repair_pin_registration_during_sweep,
    cleanup_snapshot_allows_repair_pin_registration_during_sweep_turso
);

async fn cleanup_history_collection_does_not_block_chunk_ingest_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend
        .init_store("cleanup-history-ingest-concurrency")
        .await;
    store
        .put_object_versioned(
            "live.bin",
            Bytes::from_static(b"retained history content"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let hook = CleanupUnreferencedTestHook::blocking_history_collection();
    store.set_cleanup_unreferenced_test_hook(Some(hook.clone()));

    let cleanup = store.cleanup_unreferenced(0, false);
    tokio::pin!(cleanup);
    tokio::select! {
        _ = hook.wait_until_history_collection_started() => {},
        result = &mut cleanup => panic!("cleanup completed before reaching its history hook: {result:?}"),
    }

    tokio::time::timeout(
        Duration::from_millis(250),
        store.ingest_chunk_auto(b"upload while retained history is decoded"),
    )
    .await
    .expect("chunk ingest must not wait for retained-history collection")
    .unwrap();
    hook.release_history_collection();
    cleanup.await.unwrap();

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    cleanup_history_collection_does_not_block_chunk_ingest_impl,
    cleanup_history_collection_does_not_block_chunk_ingest,
    cleanup_history_collection_does_not_block_chunk_ingest_turso
);

async fn cleanup_protection_snapshot_does_not_block_chunk_ingest_impl(backend: StorageTestBackend) {
    let (root, store) = backend
        .init_store("cleanup-protection-snapshot-ingest-concurrency")
        .await;
    let snapshot_guard = store.content_gc_gate.write().await;

    let (hash, stored) = tokio::time::timeout(
        Duration::from_millis(250),
        store.ingest_chunk_auto(b"upload while cleanup snapshots protection metadata"),
    )
    .await
    .expect("chunk ingest must not wait for the cleanup protection snapshot")
    .unwrap();

    assert!(stored);
    assert!(
        store.read_chunk_payload(&hash).await.unwrap().is_some(),
        "ingest must publish its atomic chunk while cleanup metadata is gated"
    );
    drop(snapshot_guard);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    cleanup_protection_snapshot_does_not_block_chunk_ingest_impl,
    cleanup_protection_snapshot_does_not_block_chunk_ingest,
    cleanup_protection_snapshot_does_not_block_chunk_ingest_turso
);

async fn cleanup_unreferenced_deletes_orphan_manifest_and_chunk_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("cleanup-delete").await;

    store
        .put_object_versioned(
            "live",
            Bytes::from_static(b"live-data"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let orphan_chunk_payload = b"orphan-chunk-delete";
    let orphan_chunk_hash = hash_hex(orphan_chunk_payload);
    let orphan_chunk_path = store.chunk_path_for_test(&orphan_chunk_hash);
    fs::create_dir_all(orphan_chunk_path.parent().unwrap())
        .await
        .unwrap();
    fs::write(&orphan_chunk_path, orphan_chunk_payload)
        .await
        .unwrap();

    let orphan_manifest = ObjectManifest {
        key: "orphan-key-delete".to_string(),
        total_size_bytes: orphan_chunk_payload.len(),
        chunks: vec![ChunkRef {
            hash: orphan_chunk_hash.clone(),
            size_bytes: orphan_chunk_payload.len(),
        }],
    };
    let orphan_manifest_bytes = serde_json::to_vec_pretty(&orphan_manifest).unwrap();
    let orphan_manifest_hash = hash_hex(&orphan_manifest_bytes);
    let orphan_manifest_path = store.manifest_path_for_test(&orphan_manifest_hash);
    fs::write(&orphan_manifest_path, orphan_manifest_bytes)
        .await
        .unwrap();

    let report = store.cleanup_unreferenced(0, false).await.unwrap();
    assert!(report.deleted_manifests >= 1);
    assert!(report.deleted_chunks >= 1);
    assert!(!fs::try_exists(&orphan_manifest_path).await.unwrap());
    assert!(!fs::try_exists(&orphan_chunk_path).await.unwrap());

    let live = store
        .get_object("live", None, None, ObjectReadMode::Preferred)
        .await
        .unwrap();
    assert_eq!(live.as_ref(), b"live-data");

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    cleanup_unreferenced_deletes_orphan_manifest_and_chunk_impl,
    cleanup_unreferenced_deletes_orphan_manifest_and_chunk,
    cleanup_unreferenced_deletes_orphan_manifest_and_chunk_turso
);

async fn cleanup_unreferenced_reaps_stale_chunk_temp_files_impl(backend: StorageTestBackend) {
    let (root, store) = backend.init_store("cleanup-stale-chunk-temp").await;
    let hash = hash_hex(b"abandoned atomic chunk write");
    let chunk_path = store.chunk_path_for_test(&hash);
    let temp_path = chunk_path.with_extension("tmp-crashed-install");
    fs::create_dir_all(temp_path.parent().unwrap())
        .await
        .unwrap();
    fs::write(&temp_path, b"incomplete atomic chunk")
        .await
        .unwrap();
    std::fs::File::open(&temp_path)
        .unwrap()
        .set_modified(
            std::time::SystemTime::now()
                - Duration::from_secs(CHUNK_ATOMIC_TEMP_MIN_RETENTION_SECS + 1),
        )
        .unwrap();

    let report = store.cleanup_unreferenced(0, false).await.unwrap();
    assert!(report.deleted_chunks >= 1);
    assert!(
        !fs::try_exists(&temp_path).await.unwrap(),
        "a stale atomic-write scratch file must not leak indefinitely"
    );
    assert_eq!(store.current_chunk_store_bytes(None).await.unwrap(), 0);

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    cleanup_unreferenced_reaps_stale_chunk_temp_files_impl,
    cleanup_unreferenced_reaps_stale_chunk_temp_files,
    cleanup_unreferenced_reaps_stale_chunk_temp_files_turso
);

async fn cleanup_unreferenced_processes_retained_manifests_across_batches_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("cleanup-gc-batching").await;
    // Force a batch size far smaller than the number of live objects below so the
    // retained-manifest loop in cleanup_unreferenced must span multiple batches;
    // a bug that only processed the first batch would wrongly treat later objects'
    // chunks as unreferenced and delete them.
    store.set_gc_manifest_load_batch_size_for_test(2);

    let keys: Vec<String> = (0..5).map(|i| format!("docs/live-{i}.txt")).collect();
    for key in &keys {
        store
            .put_object_versioned(
                key,
                Bytes::from(format!("payload-{key}")),
                PutOptions::default(),
            )
            .await
            .unwrap();
    }

    let report = store.cleanup_unreferenced(0, false).await.unwrap();
    assert_eq!(report.deleted_manifests, 0);
    assert_eq!(report.deleted_chunks, 0);
    assert_eq!(report.protected_manifests, keys.len());

    for key in &keys {
        let payload = store
            .get_object(key, None, None, ObjectReadMode::Preferred)
            .await
            .unwrap();
        assert_eq!(payload.as_ref(), format!("payload-{key}").as_bytes());
    }

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    cleanup_unreferenced_processes_retained_manifests_across_batches_impl,
    cleanup_unreferenced_processes_retained_manifests_across_batches,
    cleanup_unreferenced_processes_retained_manifests_across_batches_turso
);

async fn cleanup_unreferenced_ignores_tombstone_manifest_markers_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("cleanup-tombstone-markers").await;

    store
        .put_object_versioned(
            "deleted",
            Bytes::from_static(b"to-be-deleted"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .tombstone_object("deleted", PutOptions::default())
        .await
        .unwrap();

    let orphan_chunk_payload = b"orphan-after-tombstone";
    let orphan_chunk_hash = hash_hex(orphan_chunk_payload);
    let orphan_chunk_path = store.chunk_path_for_test(&orphan_chunk_hash);
    fs::create_dir_all(orphan_chunk_path.parent().unwrap())
        .await
        .unwrap();
    fs::write(&orphan_chunk_path, orphan_chunk_payload)
        .await
        .unwrap();

    let orphan_manifest = ObjectManifest {
        key: "orphan-after-tombstone".to_string(),
        total_size_bytes: orphan_chunk_payload.len(),
        chunks: vec![ChunkRef {
            hash: orphan_chunk_hash.clone(),
            size_bytes: orphan_chunk_payload.len(),
        }],
    };
    let orphan_manifest_bytes = serde_json::to_vec_pretty(&orphan_manifest).unwrap();
    let orphan_manifest_hash = hash_hex(&orphan_manifest_bytes);
    let orphan_manifest_path = store.manifest_path_for_test(&orphan_manifest_hash);
    fs::write(&orphan_manifest_path, orphan_manifest_bytes)
        .await
        .unwrap();

    let report = store.cleanup_unreferenced(0, false).await.unwrap();
    assert!(report.deleted_manifests >= 1);
    assert!(report.deleted_chunks >= 1);
    assert!(!fs::try_exists(&orphan_manifest_path).await.unwrap());
    assert!(!fs::try_exists(&orphan_chunk_path).await.unwrap());
    assert!(store.list_versions("deleted").await.unwrap().is_none());

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    cleanup_unreferenced_ignores_tombstone_manifest_markers_impl,
    cleanup_unreferenced_ignores_tombstone_manifest_markers,
    cleanup_unreferenced_ignores_tombstone_manifest_markers_turso
);

async fn compact_tombstone_indexes_dry_run_reports_without_deleting_index_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("tombstone-compact-dry-run").await;

    store
        .put_object_versioned(
            "gone",
            Bytes::from_static(b"payload"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let before_delete = store.list_versions("gone").await.unwrap().unwrap();
    let object_id = before_delete.object_id.clone();

    store
        .tombstone_object("gone", PutOptions::default())
        .await
        .unwrap();

    let report = store.compact_tombstone_indexes(0, true).await.unwrap();
    assert!(report.scanned_indexes >= 1);
    assert!(report.tombstone_head_indexes >= 1);
    assert!(report.eligible_indexes >= 1);
    assert_eq!(report.archived_indexes, 0);
    assert_eq!(report.removed_indexes, 0);
    assert!(report.archive_path.is_none());
    assert!(store.has_version_index(&object_id).await.unwrap());

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    compact_tombstone_indexes_dry_run_reports_without_deleting_index_impl,
    compact_tombstone_indexes_dry_run_reports_without_deleting_index,
    compact_tombstone_indexes_dry_run_reports_without_deleting_index_turso
);

async fn compact_tombstone_indexes_archives_and_removes_old_tombstoned_index_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("tombstone-compact-delete").await;

    store
        .put_object_versioned(
            "gone",
            Bytes::from_static(b"payload"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let before_delete = store.list_versions("gone").await.unwrap().unwrap();
    let object_id = before_delete.object_id.clone();

    store
        .tombstone_object("gone", PutOptions::default())
        .await
        .unwrap();

    let report = store.compact_tombstone_indexes(0, false).await.unwrap();
    assert!(report.eligible_indexes >= 1);
    assert_eq!(report.archived_indexes, 1);
    assert_eq!(report.removed_indexes, 1);
    let archive_path = report.archive_path.expect("archive path should exist");
    assert!(fs::try_exists(&archive_path).await.unwrap());
    assert!(!store.has_version_index(&object_id).await.unwrap());

    let archive_bytes = fs::read(&archive_path).await.unwrap();
    assert!(!archive_bytes.is_empty());

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    compact_tombstone_indexes_archives_and_removes_old_tombstoned_index_impl,
    compact_tombstone_indexes_archives_and_removes_old_tombstoned_index,
    compact_tombstone_indexes_archives_and_removes_old_tombstoned_index_turso
);

async fn list_tombstone_archives_returns_metadata_for_compaction_artifacts_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("tombstone-archive-list").await;

    store
        .put_object_versioned(
            "gone",
            Bytes::from_static(b"payload"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .tombstone_object("gone", PutOptions::default())
        .await
        .unwrap();
    let compact = store.compact_tombstone_indexes(0, false).await.unwrap();
    assert_eq!(compact.archived_indexes, 1);

    let archives = store.list_tombstone_archives().await.unwrap();
    assert_eq!(archives.len(), 1);
    assert!(archives[0].entries >= 1);
    assert!(archives[0].size_bytes > 0);
    assert!(archives[0].file_name.ends_with(".jsonl"));

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    list_tombstone_archives_returns_metadata_for_compaction_artifacts_impl,
    list_tombstone_archives_returns_metadata_for_compaction_artifacts,
    list_tombstone_archives_returns_metadata_for_compaction_artifacts_turso
);

async fn restore_tombstone_index_from_archive_recreates_deleted_index_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("tombstone-archive-restore").await;

    store
        .put_object_versioned(
            "gone",
            Bytes::from_static(b"payload"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let before_delete = store.list_versions("gone").await.unwrap().unwrap();
    let object_id = before_delete.object_id.clone();
    store
        .tombstone_object("gone", PutOptions::default())
        .await
        .unwrap();
    store.compact_tombstone_indexes(0, false).await.unwrap();
    assert!(!store.has_version_index(&object_id).await.unwrap());

    // Archives written by older servers did not include identity fields inside
    // their embedded version index. Restore must normalize those payloads before
    // applying the modern persistence invariant.
    let archive_path = PathBuf::from(
        store
            .list_tombstone_archives()
            .await
            .unwrap()
            .into_iter()
            .next()
            .unwrap()
            .path,
    );
    let mut archived: serde_json::Value =
        serde_json::from_slice(&fs::read(&archive_path).await.unwrap()).unwrap();
    let index = archived
        .get_mut("index")
        .and_then(serde_json::Value::as_object_mut)
        .unwrap();
    index.remove("object_id");
    for version in index
        .get_mut("versions")
        .and_then(serde_json::Value::as_object_mut)
        .unwrap()
        .values_mut()
    {
        version.as_object_mut().unwrap().remove("object_id");
    }
    fs::write(
        &archive_path,
        format!("{}\n", serde_json::to_string(&archived).unwrap()),
    )
    .await
    .unwrap();

    let dry_run = store
        .restore_tombstone_index_from_archive(&object_id, None, false, true)
        .await
        .unwrap();
    assert!(dry_run.found);
    assert!(dry_run.would_restore);
    assert!(!dry_run.restored);
    assert!(!store.has_version_index(&object_id).await.unwrap());

    let restored = store
        .restore_tombstone_index_from_archive(&object_id, None, false, false)
        .await
        .unwrap();
    assert!(restored.found);
    assert!(restored.restored);
    assert!(store.has_version_index(&object_id).await.unwrap());
    let restored_index = store
        .load_version_index_by_object_id(&object_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(restored_index.object_id, object_id);
    assert!(
        restored_index
            .versions
            .values()
            .all(|version| version.object_id == object_id)
    );

    let skipped = store
        .restore_tombstone_index_from_archive(&object_id, None, false, false)
        .await
        .unwrap();
    assert!(skipped.skipped_existing);

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    restore_tombstone_index_from_archive_recreates_deleted_index_impl,
    restore_tombstone_index_from_archive_recreates_deleted_index,
    restore_tombstone_index_from_archive_recreates_deleted_index_turso
);

async fn purge_tombstone_archives_dry_run_then_delete_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("tombstone-archive-purge").await;

    store
        .put_object_versioned(
            "gone",
            Bytes::from_static(b"payload"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .tombstone_object("gone", PutOptions::default())
        .await
        .unwrap();
    store.compact_tombstone_indexes(0, false).await.unwrap();
    assert_eq!(store.list_tombstone_archives().await.unwrap().len(), 1);

    let dry_run = store.purge_tombstone_archives(0, true).await.unwrap();
    assert!(dry_run.eligible_files >= 1);
    assert_eq!(dry_run.deleted_files, 0);
    assert_eq!(store.list_tombstone_archives().await.unwrap().len(), 1);

    let deleted = store.purge_tombstone_archives(0, false).await.unwrap();
    assert!(deleted.deleted_files >= 1);
    assert!(store.list_tombstone_archives().await.unwrap().is_empty());

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    purge_tombstone_archives_dry_run_then_delete_impl,
    purge_tombstone_archives_dry_run_then_delete,
    purge_tombstone_archives_dry_run_then_delete_turso
);

async fn append_admin_audit_event_roundtrips_via_metadata_backend_impl(
    backend: StorageTestBackend,
) {
    let (root, store) = backend.init_store("admin-audit-log").await;

    let event = AdminAuditEvent {
        event_id: "evt-1".to_string(),
        action: "maintenance/tombstones/compact".to_string(),
        actor: Some("ci".to_string()),
        source_node: None,
        authorized: true,
        dry_run: true,
        approved: false,
        outcome: "success".to_string(),
        details_json: "{\"x\":1}".to_string(),
        created_at_unix: unix_ts(),
    };
    store.append_admin_audit_event(&event).await.unwrap();

    let parsed =
        load_admin_audit_event_from_metadata_db(backend, &store.metadata_db_path, "evt-1").await;
    assert_eq!(parsed.event_id, "evt-1");
    assert_eq!(parsed.action, "maintenance/tombstones/compact");
    assert_eq!(parsed.actor.as_deref(), Some("ci"));

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    append_admin_audit_event_roundtrips_via_metadata_backend_impl,
    append_admin_audit_event_roundtrips_via_metadata_backend,
    append_admin_audit_event_roundtrips_via_metadata_backend_turso
);

async fn data_change_event_roundtrips_and_filters_via_metadata_backend_impl(
    backend: StorageTestBackend,
) {
    let (root, store) = backend.init_store("data-change-log").await;

    let uploaded = DataChangeEvent {
        event_id: "evt-1".to_string(),
        action: DataChangeAction::Upload,
        path: "docs/report.txt".to_string(),
        from_path: None,
        to_path: None,
        recursive: false,
        affected_path_count: 1,
        total_size_bytes: Some(128),
        version_id: Some("ver-1".to_string()),
        snapshot_id: Some("snap-1".to_string()),
        upload_mode: Some(DataChangeUploadMode::Direct),
        actor_kind: DataChangeActorKind::Client,
        actor_id: Some("device-a".to_string()),
        actor_label: Some("Alice Laptop".to_string()),
        actor_credential_fingerprint: Some("cred-a".to_string()),
        actor_source_node: None,
        recorded_by_node_id: NodeId::new_v4(),
        created_at_unix: 1,
    };
    let renamed = DataChangeEvent {
        event_id: "evt-2".to_string(),
        action: DataChangeAction::Rename,
        path: "archive/report.txt".to_string(),
        from_path: Some("docs/report.txt".to_string()),
        to_path: Some("archive/report.txt".to_string()),
        recursive: false,
        affected_path_count: 1,
        total_size_bytes: None,
        version_id: Some("ver-2".to_string()),
        snapshot_id: None,
        upload_mode: None,
        actor_kind: DataChangeActorKind::Client,
        actor_id: Some("device-b".to_string()),
        actor_label: Some("Bob Desktop".to_string()),
        actor_credential_fingerprint: Some("cred-b".to_string()),
        actor_source_node: None,
        recorded_by_node_id: NodeId::new_v4(),
        created_at_unix: 2,
    };
    let copied = DataChangeEvent {
        event_id: "evt-3".to_string(),
        action: DataChangeAction::Copy,
        path: "archive/report-copy.txt".to_string(),
        from_path: Some("archive/report.txt".to_string()),
        to_path: Some("archive/report-copy.txt".to_string()),
        recursive: false,
        affected_path_count: 1,
        total_size_bytes: Some(128),
        version_id: Some("ver-3".to_string()),
        snapshot_id: None,
        upload_mode: None,
        actor_kind: DataChangeActorKind::Client,
        actor_id: Some("device-c".to_string()),
        actor_label: Some("Charlie Workstation".to_string()),
        actor_credential_fingerprint: Some("cred-c".to_string()),
        actor_source_node: None,
        recorded_by_node_id: NodeId::new_v4(),
        created_at_unix: 2,
    };
    let deleted = DataChangeEvent {
        event_id: "evt-4".to_string(),
        action: DataChangeAction::Delete,
        path: "archive/report-copy.txt".to_string(),
        from_path: None,
        to_path: None,
        recursive: false,
        affected_path_count: 1,
        total_size_bytes: None,
        version_id: Some("ver-4".to_string()),
        snapshot_id: None,
        upload_mode: None,
        actor_kind: DataChangeActorKind::Admin,
        actor_id: Some("admin-local".to_string()),
        actor_label: Some("Admin Session".to_string()),
        actor_credential_fingerprint: None,
        actor_source_node: Some("node-a".to_string()),
        recorded_by_node_id: NodeId::new_v4(),
        created_at_unix: 3,
    };

    store.append_data_change_event(&uploaded).await.unwrap();
    store.append_data_change_event(&renamed).await.unwrap();
    store.append_data_change_event(&copied).await.unwrap();
    store.append_data_change_event(&deleted).await.unwrap();

    let parsed =
        load_data_change_event_from_metadata_db(backend, &store.metadata_db_path, "evt-1").await;
    assert_eq!(parsed, uploaded);

    let listed = store
        .list_data_change_events(&DataChangeEventQuery {
            limit: Some(10),
            ..DataChangeEventQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(
        listed,
        vec![
            deleted.clone(),
            copied.clone(),
            renamed.clone(),
            uploaded.clone()
        ]
    );

    let renamed_only = store
        .list_data_change_events(&DataChangeEventQuery {
            limit: Some(10),
            action: Some(DataChangeAction::Rename),
            ..DataChangeEventQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(renamed_only, vec![renamed.clone()]);

    let docs_prefix = store
        .list_data_change_events(&DataChangeEventQuery {
            limit: Some(10),
            path_prefix: Some("docs/".to_string()),
            ..DataChangeEventQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(docs_prefix, vec![renamed.clone(), uploaded.clone()]);

    let actor_filtered = store
        .list_data_change_events(&DataChangeEventQuery {
            limit: Some(10),
            actor_query: Some("device-b".to_string()),
            ..DataChangeEventQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(actor_filtered, vec![renamed.clone()]);

    let first_page = store
        .list_data_change_events(&DataChangeEventQuery {
            limit: Some(2),
            ..DataChangeEventQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(first_page, vec![deleted.clone(), copied.clone()]);

    let second_page = store
        .list_data_change_events(&DataChangeEventQuery {
            limit: Some(2),
            before: Some(DataChangeEventCursor {
                created_at_unix: copied.created_at_unix,
                event_id: copied.event_id.clone(),
            }),
            ..DataChangeEventQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(second_page, vec![renamed, uploaded]);

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    data_change_event_roundtrips_and_filters_via_metadata_backend_impl,
    data_change_event_roundtrips_and_filters_via_metadata_backend,
    data_change_event_roundtrips_and_filters_via_metadata_backend_turso
);

async fn load_repair_attempts_returns_empty_when_file_missing_impl(backend: StorageTestBackend) {
    let (root, store) = backend.init_store("repair-attempts-empty").await;

    let attempts = store.load_repair_attempts().await.unwrap();
    assert!(attempts.is_empty());

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    load_repair_attempts_returns_empty_when_file_missing_impl,
    load_repair_attempts_returns_empty_when_file_missing,
    load_repair_attempts_returns_empty_when_file_missing_turso
);

async fn persist_and_load_repair_attempts_roundtrip_impl(backend: StorageTestBackend) {
    let (root, store) = backend.init_store("repair-attempts-roundtrip").await;

    let mut attempts = HashMap::new();
    attempts.insert(
        "subject@version|node".to_string(),
        RepairAttemptRecord {
            attempts: 2,
            last_failure_unix: 123,
            key_version: 2,
        },
    );

    store.persist_repair_attempts(&attempts).await.unwrap();
    let loaded = store.load_repair_attempts().await.unwrap();

    let entry = loaded.get("subject@version|node").unwrap();
    assert_eq!(entry.attempts, 2);
    assert_eq!(entry.last_failure_unix, 123);
    assert_eq!(entry.key_version, 2);

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    persist_and_load_repair_attempts_roundtrip_impl,
    persist_and_load_repair_attempts_roundtrip,
    persist_and_load_repair_attempts_roundtrip_turso
);

async fn drop_replica_subject_removes_version_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("drop-replica-subject").await;

    let put = store
        .put_object_versioned(
            "drop-key",
            Bytes::from_static(b"payload"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let dropped = store
        .drop_replica_subject("drop-key", Some(&put.version_id))
        .await
        .unwrap();
    assert!(dropped);

    let versions = store.list_versions("drop-key").await.unwrap();
    assert!(versions.is_none());

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    drop_replica_subject_removes_version_impl,
    drop_replica_subject_removes_version,
    drop_replica_subject_removes_version_turso
);

async fn list_replication_subjects_includes_all_heads_for_divergent_versions_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend
        .init_store("replication-subjects-divergent-heads")
        .await;

    let first = store
        .put_object_versioned(
            "hello",
            Bytes::from_static(b"payload-a"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let second = store
        .put_object_versioned(
            "hello",
            Bytes::from_static(b"payload-b"),
            PutOptions {
                parent_version_ids: Vec::new(),
                state: VersionConsistencyState::Provisional,
                inherit_preferred_parent: false,
                create_snapshot: true,
                explicit_version_id: None,
            },
        )
        .await
        .unwrap();

    assert_ne!(first.version_id, second.version_id);

    let versions = store.list_versions("hello").await.unwrap().unwrap();
    assert!(
        versions.head_version_ids.contains(&first.version_id),
        "first write should remain a head when second write is parentless"
    );
    assert!(
        versions.head_version_ids.contains(&second.version_id),
        "second write should be a concurrent head"
    );

    let subjects = store.list_replication_subjects().await.unwrap();

    assert!(subjects.contains(&"hello".to_string()));
    assert!(subjects.contains(&format!("hello@{}", first.version_id)));
    assert!(subjects.contains(&format!("hello@{}", second.version_id)));

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    list_replication_subjects_includes_all_heads_for_divergent_versions_impl,
    list_replication_subjects_includes_all_heads_for_divergent_versions,
    list_replication_subjects_includes_all_heads_for_divergent_versions_turso
);

async fn list_replication_subjects_excludes_non_head_retained_history_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend
        .init_store("replication-subjects-bounded-retained-history")
        .await;
    let key = "history/deep.bin";
    let first = store
        .put_object_versioned(key, Bytes::from_static(b"first"), PutOptions::default())
        .await
        .unwrap();
    let second = store
        .put_object_versioned(
            key,
            Bytes::from_static(b"second"),
            PutOptions {
                parent_version_ids: vec![first.version_id.clone()],
                state: VersionConsistencyState::Confirmed,
                inherit_preferred_parent: false,
                create_snapshot: true,
                explicit_version_id: None,
            },
        )
        .await
        .unwrap();
    let head = store
        .put_object_versioned(
            key,
            Bytes::from_static(b"head"),
            PutOptions {
                parent_version_ids: vec![second.version_id.clone()],
                state: VersionConsistencyState::Confirmed,
                inherit_preferred_parent: false,
                create_snapshot: true,
                explicit_version_id: None,
            },
        )
        .await
        .unwrap();

    let subjects = store.list_replication_subjects().await.unwrap();
    assert!(subjects.contains(&key.to_string()), "{subjects:?}");
    assert!(
        subjects.contains(&format!("{key}@{}", head.version_id)),
        "{subjects:?}"
    );
    assert!(
        !subjects.contains(&format!("{key}@{}", first.version_id))
            && !subjects.contains(&format!("{key}@{}", second.version_id)),
        "availability must stay bounded by current objects and heads, not retained depth: {subjects:?}"
    );
    assert_eq!(subjects.len(), 2, "{subjects:?}");

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    list_replication_subjects_excludes_non_head_retained_history_impl,
    list_replication_subjects_excludes_non_head_retained_history,
    list_replication_subjects_excludes_non_head_retained_history_turso
);

// Regression test: a corrupt manifest (0-byte or invalid JSON) used to make
// `list_replication_subjects` bubble up a hard `Err`, which callers treated as
// "trust every locally indexed key" (see `recompute_local_cluster_available_subjects`
// in lib.rs). That meant a single bad manifest anywhere on the node silently
// disabled replication-gap detection for every object. The scan must instead
// evaluate each manifest independently, excluding only the corrupt ones.
async fn list_replication_subjects_excludes_only_corrupt_manifests_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend
        .init_store("replication-subjects-corrupt-manifests")
        .await;

    let mut valid_keys = Vec::new();
    for i in 0..5 {
        let key = format!("docs/valid-{i}.txt");
        store
            .put_object_versioned(
                &key,
                Bytes::from(format!("valid-payload-{i}").into_bytes()),
                PutOptions::default(),
            )
            .await
            .unwrap();
        valid_keys.push(key);
    }

    let mut corrupt_keys = Vec::new();
    for i in 0..2 {
        let key = format!("docs/corrupt-empty-{i}.txt");
        store
            .put_object_versioned(
                &key,
                Bytes::from(format!("corrupt-payload-{i}").into_bytes()),
                PutOptions::default(),
            )
            .await
            .unwrap();
        // 0-byte manifest file: fails to parse as JSON.
        store
            .replace_manifest_bytes_for_subject_for_test(&key, None, b"")
            .await
            .unwrap();
        corrupt_keys.push(key);
    }
    for i in 0..2 {
        let key = format!("docs/corrupt-invalid-json-{i}.txt");
        store
            .put_object_versioned(
                &key,
                Bytes::from(format!("corrupt-payload-json-{i}").into_bytes()),
                PutOptions::default(),
            )
            .await
            .unwrap();
        store
            .replace_manifest_bytes_for_subject_for_test(&key, None, br#"{not-valid-json"#)
            .await
            .unwrap();
        corrupt_keys.push(key);
    }
    let unreadable_key = "docs/unreadable-manifest.txt".to_string();
    let unreadable_put = store
        .put_object_versioned(
            &unreadable_key,
            Bytes::from_static(b"unreadable-manifest-payload"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let unreadable_path = store.manifest_path_for_test(&unreadable_put.manifest_hash);
    fs::remove_file(&unreadable_path).await.unwrap();
    fs::create_dir(&unreadable_path).await.unwrap();
    corrupt_keys.push(unreadable_key);

    let orphan_corrupt_key = "docs/corrupt-orphan-head.txt";
    let orphan_head = store
        .put_object_versioned(
            orphan_corrupt_key,
            Bytes::from_static(b"orphan-corrupt-payload"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let orphan_object_id = store
        .object_id_for_key(orphan_corrupt_key)
        .await
        .unwrap()
        .expect("orphan corrupt subject should have a current object id before detaching");
    store
        .replace_manifest_bytes_for_subject_for_test(
            orphan_corrupt_key,
            Some(&orphan_head.version_id),
            br#"{not-valid-json"#,
        )
        .await
        .unwrap();
    let mut orphan_index = store
        .load_version_index_by_object_id(&orphan_object_id)
        .await
        .unwrap()
        .expect("orphan corrupt subject should retain its version index");
    orphan_index
        .versions
        .get_mut(&orphan_head.version_id)
        .expect("orphan corrupt subject should retain its head record")
        .logical_path = None;
    store
        .persist_version_index_by_object_id(&orphan_object_id, &orphan_index)
        .await
        .unwrap();
    store
        .remove_current_object(orphan_corrupt_key)
        .await
        .unwrap();
    let current_state = store.metadata_store.load_current_state().await.unwrap();
    assert!(
        !current_state.object_ids.contains_key(orphan_corrupt_key),
        "orphan corrupt subject should be detached from current_state.object_ids"
    );
    assert!(
        !current_state.objects.contains_key(orphan_corrupt_key),
        "orphan corrupt subject should be detached from current_state.objects"
    );

    let inspector = store.replication_subject_inspector().await.unwrap();
    let subjects = inspector
        .list_replication_subjects()
        .await
        .expect("a corrupt manifest must not abort the whole replication-subject scan");

    for key in &valid_keys {
        assert!(
            subjects.contains(key),
            "expected valid key {key} to be reported available, subjects={subjects:?}"
        );
    }
    for key in &corrupt_keys {
        assert!(
            !subjects
                .iter()
                .any(|subject| subject == key || subject.starts_with(&format!("{key}@"))),
            "expected corrupt key {key} to be excluded from available subjects, subjects={subjects:?}"
        );
    }
    assert!(
        !subjects.iter().any(|subject| {
            subject == orphan_corrupt_key || subject.starts_with(&format!("{orphan_corrupt_key}@"))
        }),
        "expected orphan corrupt key {orphan_corrupt_key} to be excluded from available subjects, subjects={subjects:?}"
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    list_replication_subjects_excludes_only_corrupt_manifests_impl,
    list_replication_subjects_excludes_only_corrupt_manifests,
    list_replication_subjects_excludes_only_corrupt_manifests_turso
);

async fn tombstone_creates_tombstone_version_and_removes_current_key_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("tombstone-storage").await;

    let _put = store
        .put_object_versioned(
            "will-delete",
            Bytes::from_static(b"to-be-deleted"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    // verify it's readable
    let read = store
        .get_object("will-delete", None, None, ObjectReadMode::Preferred)
        .await
        .unwrap();
    assert_eq!(read.as_ref(), b"to-be-deleted");

    // tombstone
    let _tomb_id = store
        .tombstone_object("will-delete", PutOptions::default())
        .await
        .unwrap();

    // path is unbound after tombstone under stable-object-id semantics
    assert!(store.list_versions("will-delete").await.unwrap().is_none());

    // current keys should not include the key after tombstone
    let keys = store.current_keys().await.unwrap();
    assert!(!keys.contains(&"will-delete".to_string()));

    // reading the object via store should return NotFound
    let read_after = store
        .get_object("will-delete", None, None, ObjectReadMode::Preferred)
        .await;
    match read_after {
        Err(super::StoreReadError::NotFound) => {}
        other => panic!("expected NotFound after tombstone, got: {:?}", other),
    }

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    tombstone_creates_tombstone_version_and_removes_current_key_impl,
    tombstone_creates_tombstone_version_and_removes_current_key,
    tombstone_creates_tombstone_version_and_removes_current_key_turso
);

async fn tombstone_replication_subjects_keep_deleted_head_version_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("tombstone-replication-subjects").await;

    store
        .put_object_versioned(
            "will-delete",
            Bytes::from_static(b"to-be-deleted"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let tombstone_version_id = store
        .tombstone_object("will-delete", PutOptions::default())
        .await
        .unwrap();

    let subjects = store.list_replication_subjects().await.unwrap();
    assert!(!subjects.contains(&"will-delete".to_string()));
    assert!(subjects.contains(&format!("will-delete@{tombstone_version_id}")));

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    tombstone_replication_subjects_keep_deleted_head_version_impl,
    tombstone_replication_subjects_keep_deleted_head_version,
    tombstone_replication_subjects_keep_deleted_head_version_turso
);

async fn recursive_tombstone_removes_directory_marker_and_descendants_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("recursive-tombstone-subtree").await;

    for (key, payload) in [
        ("docs/", Bytes::from_static(b"")),
        ("docs/a.txt", Bytes::from_static(b"a")),
        ("docs/nested/", Bytes::from_static(b"")),
        ("docs/nested/b.txt", Bytes::from_static(b"b")),
        ("other/keep.txt", Bytes::from_static(b"keep")),
    ] {
        store
            .put_object_versioned(key, payload, PutOptions::default())
            .await
            .unwrap();
    }

    let deleted = store
        .tombstone_subtree("docs/", PutOptions::default())
        .await
        .unwrap();
    let deleted_paths = deleted
        .iter()
        .map(|entry| entry.path.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        deleted_paths,
        std::collections::BTreeSet::from([
            "docs/",
            "docs/a.txt",
            "docs/nested/",
            "docs/nested/b.txt",
        ])
    );

    let current_keys = store.current_keys().await.unwrap();
    assert!(
        !current_keys
            .iter()
            .any(|key| key == "docs/" || key.starts_with("docs/"))
    );
    assert!(current_keys.contains(&"other/keep.txt".to_string()));

    let subjects = store.list_replication_subjects().await.unwrap();
    assert!(
        subjects
            .iter()
            .any(|subject| subject.starts_with("docs/a.txt@")),
        "expected deleted file tombstone subject, subjects={subjects:?}"
    );
    assert!(
        subjects
            .iter()
            .any(|subject| subject.starts_with("docs/nested/b.txt@")),
        "expected nested deleted file tombstone subject, subjects={subjects:?}"
    );

    let kept = store
        .get_object("other/keep.txt", None, None, ObjectReadMode::Preferred)
        .await
        .unwrap();
    assert_eq!(kept.as_ref(), b"keep");

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    recursive_tombstone_removes_directory_marker_and_descendants_impl,
    recursive_tombstone_removes_directory_marker_and_descendants,
    recursive_tombstone_removes_directory_marker_and_descendants_turso
);

async fn export_replication_bundle_supports_tombstone_versions_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("tombstone-export-bundle").await;

    store
        .put_object_versioned(
            "will-delete",
            Bytes::from_static(b"to-be-deleted"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let tombstone_version_id = store
        .tombstone_object("will-delete", PutOptions::default())
        .await
        .unwrap();

    let bundle = store
        .export_replication_bundle(
            "will-delete",
            Some(&tombstone_version_id),
            ObjectReadMode::Preferred,
        )
        .await
        .unwrap()
        .expect("expected tombstone replication bundle");

    assert_eq!(bundle.key, "will-delete");
    assert_eq!(
        bundle.version_id.as_deref(),
        Some(tombstone_version_id.as_str())
    );
    assert_eq!(bundle.manifest_hash, TOMBSTONE_MANIFEST_HASH);
    assert!(bundle.manifest.chunks.is_empty());
    assert_eq!(bundle.manifest.total_size_bytes, 0);

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    export_replication_bundle_supports_tombstone_versions_impl,
    export_replication_bundle_supports_tombstone_versions,
    export_replication_bundle_supports_tombstone_versions_turso
);

async fn import_replication_bundle_preserves_source_object_id_for_repaired_key_impl(
    backend: StorageTestBackend,
) {
    let (source_root, mut source) = backend.init_store("replica-import-source-object-id").await;
    let (target_root, mut target) = backend.init_store("replica-import-target-object-id").await;

    let source_put = source
        .put_object_versioned(
            "docs/conflict.txt",
            Bytes::from_static(b"source-payload"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let source_bundle = source
        .export_replication_bundle(
            "docs/conflict.txt",
            Some(&source_put.version_id),
            ObjectReadMode::Preferred,
        )
        .await
        .unwrap()
        .expect("expected source replication bundle");
    let source_object_id = source_bundle
        .object_id
        .clone()
        .expect("source replication bundle should include object id");

    for chunk in &source_bundle.manifest.chunks {
        let payload = source
            .read_chunk_payload(&chunk.hash)
            .await
            .unwrap()
            .unwrap();
        target
            .ingest_chunk(&chunk.hash, payload.as_ref())
            .await
            .unwrap();
    }
    target
        .import_replication_bundle(&source_bundle)
        .await
        .unwrap();

    let versions = target
        .list_versions("docs/conflict.txt")
        .await
        .unwrap()
        .expect("repaired key should be current on target");
    assert_eq!(versions.object_id, source_object_id);

    let _ = fs::remove_dir_all(source_root).await;
    let _ = fs::remove_dir_all(target_root).await;
}

run_on_all_metadata_backends!(
    import_replication_bundle_preserves_source_object_id_for_repaired_key_impl,
    import_replication_bundle_preserves_source_object_id_for_repaired_key,
    import_replication_bundle_preserves_source_object_id_for_repaired_key_turso
);

async fn import_replication_bundle_replaces_empty_object_id_impl(backend: StorageTestBackend) {
    let (source_root, mut source) = backend
        .init_store("replica-import-empty-object-id-source")
        .await;
    let (target_root, mut target) = backend
        .init_store("replica-import-empty-object-id-target")
        .await;
    let path = "docs/empty-object-id.txt";

    let source_put = source
        .put_object_versioned(
            path,
            Bytes::from_static(b"source-payload"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let mut bundle = source
        .export_replication_bundle(
            path,
            Some(&source_put.version_id),
            ObjectReadMode::Preferred,
        )
        .await
        .unwrap()
        .expect("expected source replication bundle");
    bundle.object_id = Some("\t".to_string());

    for chunk in &bundle.manifest.chunks {
        let payload = source
            .read_chunk_payload(&chunk.hash)
            .await
            .unwrap()
            .unwrap();
        target
            .ingest_chunk(&chunk.hash, payload.as_ref())
            .await
            .unwrap();
    }
    target.import_replication_bundle(&bundle).await.unwrap();

    let imported = target.list_versions(path).await.unwrap().unwrap();
    assert!(!imported.object_id.trim().is_empty());
    assert_ne!(imported.object_id, source_put.object_id);

    let _ = fs::remove_dir_all(source_root).await;
    let _ = fs::remove_dir_all(target_root).await;
}

run_on_all_metadata_backends!(
    import_replication_bundle_replaces_empty_object_id_impl,
    import_replication_bundle_replaces_empty_object_id,
    import_replication_bundle_replaces_empty_object_id_turso
);

async fn replayed_replica_tombstone_does_not_remove_repaired_key_impl(backend: StorageTestBackend) {
    let (source_root, mut source) = backend.init_store("replica-repair-loop-source").await;
    let (target_root, mut target) = backend.init_store("replica-repair-loop-target").await;

    let source_put = source
        .put_object_versioned(
            "docs/conflict.txt",
            Bytes::from_static(b"source-payload"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let source_bundle = source
        .export_replication_bundle(
            "docs/conflict.txt",
            Some(&source_put.version_id),
            ObjectReadMode::Preferred,
        )
        .await
        .unwrap()
        .expect("expected source replication bundle");

    for chunk in &source_bundle.manifest.chunks {
        let payload = source
            .read_chunk_payload(&chunk.hash)
            .await
            .unwrap()
            .unwrap();
        target
            .ingest_chunk(&chunk.hash, payload.as_ref())
            .await
            .unwrap();
    }
    target
        .import_replication_bundle(&source_bundle)
        .await
        .unwrap();

    let tombstone_version_id = target
        .tombstone_object(
            "docs/conflict.txt",
            PutOptions {
                parent_version_ids: vec![source_put.version_id.clone()],
                explicit_version_id: Some("tomb-replayed-repair".to_string()),
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let tombstone_bundle = target
        .export_replication_bundle(
            "docs/conflict.txt",
            Some(&tombstone_version_id),
            ObjectReadMode::Preferred,
        )
        .await
        .unwrap()
        .expect("expected tombstone replication bundle");

    for chunk in &source_bundle.manifest.chunks {
        let payload = source
            .read_chunk_payload(&chunk.hash)
            .await
            .unwrap()
            .unwrap();
        target
            .ingest_chunk(&chunk.hash, payload.as_ref())
            .await
            .unwrap();
    }
    target
        .import_replication_bundle(&source_bundle)
        .await
        .unwrap();
    target
        .import_replication_bundle(&tombstone_bundle)
        .await
        .unwrap();

    let versions = target
        .list_versions("docs/conflict.txt")
        .await
        .unwrap()
        .expect("replayed historical tombstone should not remove repaired key");
    assert_eq!(
        versions.preferred_head_version_id,
        Some(source_put.version_id),
        "replayed tombstone should leave repaired live version current"
    );

    let _ = fs::remove_dir_all(source_root).await;
    let _ = fs::remove_dir_all(target_root).await;
}

run_on_all_metadata_backends!(
    replayed_replica_tombstone_does_not_remove_repaired_key_impl,
    replayed_replica_tombstone_does_not_remove_repaired_key,
    replayed_replica_tombstone_does_not_remove_repaired_key_turso
);

async fn cleanup_duplicate_delete_recreate_loop_metadata_removes_redundant_histories_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("cleanup-delete-recreate-loop").await;

    let key = "docs/loop.txt";
    let put = store
        .put_object_versioned(
            key,
            Bytes::from_static(b"loop-payload"),
            PutOptions {
                explicit_version_id: Some("ver-loop-live".to_string()),
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    let tombstone_version_id = store
        .tombstone_object(
            key,
            PutOptions {
                explicit_version_id: Some("tomb-loop-history".to_string()),
                parent_version_ids: vec![put.version_id.clone()],
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let base_index = store
        .load_all_version_indexes()
        .await
        .unwrap()
        .into_iter()
        .find(|index| {
            index.versions.contains_key(&put.version_id)
                && index.versions.contains_key(&tombstone_version_id)
        })
        .expect("expected base delete/recreate loop history");

    for (offset_secs, object_id) in [(11u64, "obj-dup-loop-a"), (22u64, "obj-dup-loop-b")] {
        let mut duplicate = base_index.clone();
        duplicate.object_id = object_id.to_string();
        for record in duplicate.versions.values_mut() {
            record.object_id = object_id.to_string();
            record.created_at_unix = record.created_at_unix.saturating_add(offset_secs);
        }
        store
            .persist_version_index_by_object_id(object_id, &duplicate)
            .await
            .unwrap();
    }

    let duplicate_history_count = store
        .load_all_version_indexes()
        .await
        .unwrap()
        .into_iter()
        .filter(|index| {
            index.versions.contains_key(&put.version_id)
                && index.versions.contains_key(&tombstone_version_id)
        })
        .count();
    assert_eq!(duplicate_history_count, 3);

    let dry_run = store
        .cleanup_duplicate_delete_recreate_loop_metadata(true)
        .await
        .unwrap();
    assert_eq!(dry_run.duplicate_groups, 1);
    assert_eq!(dry_run.removable_indexes, 2);
    assert_eq!(dry_run.removed_indexes, 0);
    assert_eq!(dry_run.sampled_groups.len(), 1);
    assert_eq!(dry_run.sampled_groups[0].key, key);

    let applied = store
        .cleanup_duplicate_delete_recreate_loop_metadata(false)
        .await
        .unwrap();
    assert_eq!(applied.duplicate_groups, 1);
    assert_eq!(applied.removed_indexes, 2);
    let archive_path = applied
        .archive_path
        .clone()
        .expect("applied cleanup should archive removed loop indexes");
    assert!(fs::try_exists(Path::new(&archive_path)).await.unwrap());

    let remaining_histories = store
        .load_all_version_indexes()
        .await
        .unwrap()
        .into_iter()
        .filter(|index| {
            index.versions.contains_key(&put.version_id)
                && index.versions.contains_key(&tombstone_version_id)
        })
        .collect::<Vec<_>>();
    assert_eq!(remaining_histories.len(), 1);
    let current_state = store.metadata_store.load_current_state().await.unwrap();
    assert!(
        !current_state.object_ids.contains_key(key),
        "tombstoned loop cleanup must not resurrect the deleted key"
    );
    assert!(!current_state.objects.contains_key(key));

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    cleanup_duplicate_delete_recreate_loop_metadata_removes_redundant_histories_impl,
    cleanup_duplicate_delete_recreate_loop_metadata_removes_redundant_histories,
    cleanup_duplicate_delete_recreate_loop_metadata_removes_redundant_histories_turso
);

async fn cleanup_duplicate_delete_recreate_loop_metadata_preserves_legitimate_recreate_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend
        .init_store("cleanup-delete-recreate-safe-skip")
        .await;

    let key = "docs/recreate.txt";
    let payload = Bytes::from_static(b"same-payload");
    let first_put = store
        .put_object_versioned(
            key,
            payload.clone(),
            PutOptions {
                explicit_version_id: Some("ver-legit-first".to_string()),
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    let first_object_id = store
        .list_versions(key)
        .await
        .unwrap()
        .expect("first put should be current")
        .object_id;
    store
        .tombstone_object(
            key,
            PutOptions {
                explicit_version_id: Some("tomb-legit-first".to_string()),
                parent_version_ids: vec![first_put.version_id.clone()],
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    let recreate_put = store
        .put_object_versioned(
            key,
            payload,
            PutOptions {
                explicit_version_id: Some("ver-legit-second".to_string()),
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let recreated_versions = store
        .list_versions(key)
        .await
        .unwrap()
        .expect("recreated key should be current");
    assert_ne!(recreated_versions.object_id, first_object_id);

    let history_count_before = store
        .load_all_version_indexes()
        .await
        .unwrap()
        .into_iter()
        .filter(|index| {
            index
                .versions
                .values()
                .any(|record| record.logical_path.as_deref() == Some(key))
        })
        .count();
    assert_eq!(history_count_before, 2);

    let dry_run = store
        .cleanup_duplicate_delete_recreate_loop_metadata(true)
        .await
        .unwrap();
    assert_eq!(dry_run.duplicate_groups, 0);
    assert_eq!(dry_run.removable_indexes, 0);

    let applied = store
        .cleanup_duplicate_delete_recreate_loop_metadata(false)
        .await
        .unwrap();
    assert_eq!(applied.removed_indexes, 0);

    let history_count_after = store
        .load_all_version_indexes()
        .await
        .unwrap()
        .into_iter()
        .filter(|index| {
            index
                .versions
                .values()
                .any(|record| record.logical_path.as_deref() == Some(key))
        })
        .count();
    assert_eq!(history_count_after, 2);

    let current_versions = store
        .list_versions(key)
        .await
        .unwrap()
        .expect("legitimate recreate should remain current after cleanup");
    assert_eq!(
        current_versions.preferred_head_version_id,
        Some(recreate_put.version_id)
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    cleanup_duplicate_delete_recreate_loop_metadata_preserves_legitimate_recreate_impl,
    cleanup_duplicate_delete_recreate_loop_metadata_preserves_legitimate_recreate,
    cleanup_duplicate_delete_recreate_loop_metadata_preserves_legitimate_recreate_turso
);

async fn import_replication_bundle_replaces_conflicting_same_version_history_impl(
    backend: StorageTestBackend,
) {
    let (source_root, mut source) = backend.init_store("replica-replace-conflict-source").await;
    let (target_root, mut target) = backend.init_store("replica-replace-conflict-target").await;

    let key = "docs/conflict.txt";
    let version_id = "ver-shared-repair".to_string();
    let payload = Bytes::from_static(b"shared-payload");

    source
        .put_object_versioned(
            key,
            payload.clone(),
            PutOptions {
                explicit_version_id: Some(version_id.clone()),
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    target
        .put_object_versioned(
            key,
            payload.clone(),
            PutOptions {
                explicit_version_id: Some(version_id.clone()),
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    target
        .replace_manifest_bytes_for_subject_for_test(key, Some(&version_id), br#"{not-valid-json"#)
        .await
        .unwrap();

    let source_bundle = source
        .export_replication_bundle(key, Some(&version_id), ObjectReadMode::Preferred)
        .await
        .unwrap()
        .expect("expected source replication bundle");
    let source_object_id = source_bundle
        .object_id
        .clone()
        .expect("source replication bundle should include object id");

    for chunk in &source_bundle.manifest.chunks {
        let payload = source
            .read_chunk_payload(&chunk.hash)
            .await
            .unwrap()
            .unwrap();
        target
            .ingest_chunk(&chunk.hash, payload.as_ref())
            .await
            .unwrap();
    }

    target
        .import_replication_bundle(&source_bundle)
        .await
        .unwrap();

    let versions = target
        .list_versions(key)
        .await
        .unwrap()
        .expect("authoritative repair should keep key current");
    assert_eq!(versions.object_id, source_object_id);

    let duplicate_count = target
        .load_all_version_indexes()
        .await
        .unwrap()
        .into_iter()
        .filter(|index| {
            index
                .versions
                .get(&version_id)
                .is_some_and(|record| record.logical_path.as_deref() == Some(key))
        })
        .count();
    assert_eq!(
        duplicate_count, 1,
        "authoritative repair should leave exactly one version lineage for the repaired subject"
    );

    let scrub_report = target.run_data_scrub().await.unwrap();
    assert_eq!(
        scrub_report.issue_count, 0,
        "authoritative repair should clear stale conflicting scrub issues"
    );

    let _ = fs::remove_dir_all(source_root).await;
    let _ = fs::remove_dir_all(target_root).await;
}

run_on_all_metadata_backends!(
    import_replication_bundle_replaces_conflicting_same_version_history_impl,
    import_replication_bundle_replaces_conflicting_same_version_history,
    import_replication_bundle_replaces_conflicting_same_version_history_turso
);

async fn authoritative_replica_repair_keeps_delete_tombstones_effective_impl(
    backend: StorageTestBackend,
) {
    let (source_root, mut source) = backend.init_store("replica-delete-source").await;
    let (target_root, mut target) = backend.init_store("replica-delete-target").await;

    let key = "cluster-delete/target.txt";
    let version_id = "ver-shared-delete".to_string();
    let payload = Bytes::from_static(b"cluster-delete-payload");

    source
        .put_object_versioned(
            key,
            payload.clone(),
            PutOptions {
                explicit_version_id: Some(version_id.clone()),
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    target
        .put_object_versioned(
            key,
            payload,
            PutOptions {
                explicit_version_id: Some(version_id.clone()),
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let live_bundle = source
        .export_replication_bundle(key, Some(&version_id), ObjectReadMode::Preferred)
        .await
        .unwrap()
        .expect("expected live replication bundle");
    let source_object_id = live_bundle
        .object_id
        .clone()
        .expect("live replication bundle should include object id");

    for chunk in &live_bundle.manifest.chunks {
        let payload = source
            .read_chunk_payload(&chunk.hash)
            .await
            .unwrap()
            .unwrap();
        target
            .ingest_chunk(&chunk.hash, payload.as_ref())
            .await
            .unwrap();
    }
    target
        .import_replication_bundle(&live_bundle)
        .await
        .unwrap();

    let current_versions = target
        .list_versions(key)
        .await
        .unwrap()
        .expect("live repair should keep key current");
    assert_eq!(current_versions.object_id, source_object_id);

    let tombstone_version_id = source
        .tombstone_object(
            key,
            PutOptions {
                parent_version_ids: vec![version_id.clone()],
                explicit_version_id: Some("tomb-shared-delete".to_string()),
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    let tombstone_bundle = source
        .export_replication_bundle(key, Some(&tombstone_version_id), ObjectReadMode::Preferred)
        .await
        .unwrap()
        .expect("expected tombstone replication bundle");

    target
        .import_replication_bundle(&tombstone_bundle)
        .await
        .unwrap();

    assert!(
        target.list_versions(key).await.unwrap().is_none(),
        "delete tombstone should remove the repaired key once the live lineage matches the source"
    );

    let _ = fs::remove_dir_all(source_root).await;
    let _ = fs::remove_dir_all(target_root).await;
}

run_on_all_metadata_backends!(
    authoritative_replica_repair_keeps_delete_tombstones_effective_impl,
    authoritative_replica_repair_keeps_delete_tombstones_effective,
    authoritative_replica_repair_keeps_delete_tombstones_effective_turso
);

async fn import_replication_bundles_keep_nested_file_current_with_directory_marker_impl(
    backend: StorageTestBackend,
) {
    let (source_root, mut source) = backend.init_store("replica-dir-file-source").await;
    let (target_root, mut target) = backend.init_store("replica-dir-file-target").await;

    let dir_key = "repair-delete-dir/";
    let file_key = "repair-delete-dir/target.txt";
    let file_payload = Bytes::from_static(b"repair-delete-payload");

    let dir_put = source
        .put_object_versioned(dir_key, Bytes::new(), PutOptions::default())
        .await
        .unwrap();
    let file_put = source
        .put_object_versioned(file_key, file_payload.clone(), PutOptions::default())
        .await
        .unwrap();

    let bundles = vec![
        source
            .export_replication_bundle(
                dir_key,
                Some(&dir_put.version_id),
                ObjectReadMode::Preferred,
            )
            .await
            .unwrap()
            .expect("expected directory version bundle"),
        source
            .export_replication_bundle(
                file_key,
                Some(&file_put.version_id),
                ObjectReadMode::Preferred,
            )
            .await
            .unwrap()
            .expect("expected file version bundle"),
        source
            .export_replication_bundle(dir_key, None, ObjectReadMode::Preferred)
            .await
            .unwrap()
            .expect("expected directory current bundle"),
        source
            .export_replication_bundle(file_key, None, ObjectReadMode::Preferred)
            .await
            .unwrap()
            .expect("expected file current bundle"),
    ];

    for bundle in &bundles {
        for chunk in &bundle.manifest.chunks {
            let payload = source
                .read_chunk_payload(&chunk.hash)
                .await
                .unwrap()
                .unwrap();
            target
                .ingest_chunk(&chunk.hash, payload.as_ref())
                .await
                .unwrap();
        }
        target.import_replication_bundle(bundle).await.unwrap();
    }

    let restored = target
        .get_object(file_key, None, None, ObjectReadMode::Preferred)
        .await
        .expect("nested file should remain current after directory marker replication");
    assert_eq!(restored, file_payload);

    let _ = fs::remove_dir_all(source_root).await;
    let _ = fs::remove_dir_all(target_root).await;
}

run_on_all_metadata_backends!(
    import_replication_bundles_keep_nested_file_current_with_directory_marker_impl,
    import_replication_bundles_keep_nested_file_current_with_directory_marker,
    import_replication_bundles_keep_nested_file_current_with_directory_marker_turso
);

async fn rename_preserves_object_id_and_history_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("rename-preserves-object-id").await;

    let put = store
        .put_object_versioned(
            "docs/a.txt",
            Bytes::from_static(b"hello"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let before = store.list_versions("docs/a.txt").await.unwrap().unwrap();
    let before_object_id = before.object_id.clone();
    assert_eq!(before.versions.len(), 1);
    assert_eq!(before.versions[0].version_id, put.version_id);

    let mutation = store
        .rename_object_path("docs/a.txt", "docs/b.txt", false)
        .await
        .unwrap();
    assert_eq!(mutation, PathMutationResult::Applied);

    assert!(
        store
            .get_object("docs/a.txt", None, None, ObjectReadMode::Preferred)
            .await
            .is_err()
    );

    let after = store.list_versions("docs/b.txt").await.unwrap().unwrap();
    assert_eq!(after.object_id, before_object_id);
    assert!(
        after
            .versions
            .iter()
            .any(|v| v.version_id == put.version_id)
    );
    let original_record = after
        .versions
        .iter()
        .find(|v| v.version_id == put.version_id)
        .expect("renamed object history should retain the original version");
    assert_eq!(
        original_record.logical_path.as_deref(),
        Some("docs/a.txt"),
        "pre-rename versions should keep the path that matches their stored manifest"
    );

    let read = store
        .get_object("docs/b.txt", None, None, ObjectReadMode::Preferred)
        .await
        .unwrap();
    assert_eq!(read.as_ref(), b"hello");

    let historical_read = store
        .get_object(
            "docs/b.txt",
            None,
            Some(&put.version_id),
            ObjectReadMode::Preferred,
        )
        .await
        .unwrap();
    assert_eq!(historical_read.as_ref(), b"hello");

    let scrub = store.run_data_scrub().await.unwrap();
    assert_eq!(
        scrub.issue_count, 0,
        "rename should leave scrub-clean metadata and manifests, report={scrub:?}"
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    rename_preserves_object_id_and_history_impl,
    rename_preserves_object_id_and_history,
    rename_preserves_object_id_and_history_turso
);

/// A label lives in a path-keyed sidecar object next to the media, not inside
/// the media bytes. Renaming the media alone would silently drop the label and
/// leave the sidecar orphaned at the old path -- worse, a photo labelled
/// `private` would reappear in a client view built on `exclude_labels=private`.
async fn rename_carries_the_sidecar_and_its_label_along_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("rename-carries-sidecar").await;

    put_labelled_image(&mut store, "album/a.jpg", &["private"]).await;

    let mutation = store
        .rename_object_path("album/a.jpg", "album/b.jpg", false)
        .await
        .unwrap();
    assert_eq!(mutation, PathMutationResult::Applied);

    assert!(
        store
            .get_object("album/a.jpg.xmp", None, None, ObjectReadMode::Preferred)
            .await
            .is_err(),
        "the sidecar must not stay orphaned at the old path"
    );
    let moved_sidecar = store
        .get_object("album/b.jpg.xmp", None, None, ObjectReadMode::Preferred)
        .await
        .expect("the sidecar must have moved to the new path");
    assert_eq!(
        common::xmp::XmpSidecar::parse(&moved_sidecar)
            .unwrap()
            .keywords(),
        ["private".to_string()]
    );

    assert_eq!(
        gallery_keys_matching_labels(
            &store,
            GalleryLabelFilter {
                excluded: vec!["private".to_string()],
                ..Default::default()
            }
        )
        .await,
        Vec::<String>::new(),
        "the renamed photo must still be excluded, not reappear unlabelled"
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    rename_carries_the_sidecar_and_its_label_along_impl,
    rename_carries_the_sidecar_and_its_label_along,
    rename_carries_the_sidecar_and_its_label_along_turso
);

/// The copy counterpart of `rename_carries_the_sidecar_and_its_label_along`:
/// copying a labelled photo must copy its sidecar too, and the original must
/// keep its own label untouched.
async fn copy_carries_the_sidecar_and_its_label_along_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("copy-carries-sidecar").await;

    put_labelled_image(&mut store, "album/source.jpg", &["private"]).await;

    let mutation = store
        .copy_object_path("album/source.jpg", "album/copy.jpg", false)
        .await
        .unwrap();
    assert_eq!(mutation, PathMutationResult::Applied);

    for key in ["album/source.jpg.xmp", "album/copy.jpg.xmp"] {
        let sidecar = store
            .get_object(key, None, None, ObjectReadMode::Preferred)
            .await
            .unwrap_or_else(|_| panic!("{key} should carry the copied label"));
        assert_eq!(
            common::xmp::XmpSidecar::parse(&sidecar).unwrap().keywords(),
            ["private".to_string()]
        );
    }

    assert_eq!(
        gallery_keys_matching_labels(
            &store,
            GalleryLabelFilter {
                required: vec!["private".to_string()],
                ..Default::default()
            }
        )
        .await,
        vec!["album/copy.jpg".to_string(), "album/source.jpg".to_string()],
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    copy_carries_the_sidecar_and_its_label_along_impl,
    copy_carries_the_sidecar_and_its_label_along,
    copy_carries_the_sidecar_and_its_label_along_turso
);

/// A conflicting destination sidecar must reject the operation before the
/// media mutation is persisted, otherwise callers receive a failure for a path
/// that already moved or copied.
async fn sidecar_target_conflicts_do_not_partially_apply_media_mutations_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("sidecar-target-conflict").await;

    put_labelled_image(&mut store, "album/a.jpg", &["private"]).await;
    store
        .set_media_labels("album/b.jpg", vec!["stale".to_string()])
        .await
        .unwrap();

    assert_eq!(
        store
            .rename_object_path("album/a.jpg", "album/b.jpg", false)
            .await
            .unwrap(),
        PathMutationResult::TargetExists,
        "the sidecar conflict must be found before renaming the media"
    );
    assert_eq!(
        store
            .copy_object_path("album/a.jpg", "album/b.jpg", false)
            .await
            .unwrap(),
        PathMutationResult::TargetExists,
        "the sidecar conflict must be found before copying the media"
    );

    store
        .get_object("album/a.jpg", None, None, ObjectReadMode::Preferred)
        .await
        .expect("the source media must remain in place after both rejected operations");
    assert!(
        store
            .get_object("album/b.jpg", None, None, ObjectReadMode::Preferred)
            .await
            .is_err(),
        "neither rejected operation may create the destination media"
    );
    store
        .get_object("album/a.jpg.xmp", None, None, ObjectReadMode::Preferred)
        .await
        .expect("the source sidecar must remain in place");
    store
        .get_object("album/b.jpg.xmp", None, None, ObjectReadMode::Preferred)
        .await
        .expect("the conflicting destination sidecar must remain in place");

    assert_eq!(
        store
            .copy_object_path("album/a.jpg", "album/b.jpg", true)
            .await
            .unwrap(),
        PathMutationResult::Applied,
        "copy with overwrite may replace a conflicting sidecar with the source label"
    );
    assert_eq!(
        gallery_labels_for_key(&store, "album/b.jpg").await,
        vec!["private".to_string()],
        "the copied media must not retain the destination sidecar's stale label"
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    sidecar_target_conflicts_do_not_partially_apply_media_mutations_impl,
    sidecar_target_conflicts_do_not_partially_apply_media_mutations,
    sidecar_target_conflicts_do_not_partially_apply_media_mutations_turso
);

/// Overwriting with media that has no sidecar must not leave the destination's
/// stale label sidecar attached to unrelated bytes.
async fn overwrite_without_a_source_sidecar_clears_the_destination_sidecar_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("sidecar-overwrite-without-source").await;

    store
        .put_object_versioned(
            "album/copy-source.jpg",
            Bytes::from(sample_media_jpeg_bytes()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    put_labelled_image(&mut store, "album/copy-target.jpg", &["private"]).await;

    assert_eq!(
        store
            .copy_object_path("album/copy-source.jpg", "album/copy-target.jpg", true)
            .await
            .unwrap(),
        PathMutationResult::Applied
    );
    assert!(
        store
            .get_object(
                "album/copy-target.jpg.xmp",
                None,
                None,
                ObjectReadMode::Preferred,
            )
            .await
            .is_err(),
        "copy overwrite must delete a destination sidecar the source does not carry"
    );
    assert!(
        gallery_labels_for_key(&store, "album/copy-target.jpg")
            .await
            .is_empty(),
        "copied bytes must not retain labels that described the replaced destination"
    );

    store
        .put_object_versioned(
            "album/rename-source.jpg",
            Bytes::from(sample_media_jpeg_bytes()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .set_media_labels("album/rename-target.jpg", vec!["private".to_string()])
        .await
        .unwrap()
        .expect("the stale destination sidecar must exist before the rename");

    assert_eq!(
        store
            .rename_object_path("album/rename-source.jpg", "album/rename-target.jpg", true)
            .await
            .unwrap(),
        PathMutationResult::Applied
    );
    assert!(
        store
            .get_object(
                "album/rename-target.jpg.xmp",
                None,
                None,
                ObjectReadMode::Preferred,
            )
            .await
            .is_err(),
        "rename overwrite must delete a destination sidecar the source does not carry"
    );
    assert!(
        gallery_labels_for_key(&store, "album/rename-target.jpg")
            .await
            .is_empty(),
        "renamed bytes must not inherit labels from an orphaned destination sidecar"
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    overwrite_without_a_source_sidecar_clears_the_destination_sidecar_impl,
    overwrite_without_a_source_sidecar_clears_the_destination_sidecar,
    overwrite_without_a_source_sidecar_clears_the_destination_sidecar_turso
);

async fn reconcile_legacy_rename_logical_paths_repairs_old_rename_metadata_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend
        .init_store("legacy-rename-logical-path-reconcile")
        .await;

    let put = store
        .put_object_versioned(
            "docs/a.txt",
            Bytes::from_static(b"hello"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let mutation = store
        .rename_object_path("docs/a.txt", "docs/b.txt", false)
        .await
        .unwrap();
    assert_eq!(mutation, PathMutationResult::Applied);

    let object_id = store
        .object_id_for_key("docs/b.txt")
        .await
        .unwrap()
        .expect("renamed object should be current at destination");
    let mut index = store
        .load_version_index_by_object_id(&object_id)
        .await
        .unwrap()
        .expect("renamed object should retain version index");
    index
        .versions
        .get_mut(&put.version_id)
        .expect("original version should remain in renamed object history")
        .logical_path = Some("docs/b.txt".to_string());
    store
        .persist_version_index_by_object_id(&object_id, &index)
        .await
        .unwrap();

    let dirty_scrub = store.run_data_scrub().await.unwrap();
    assert!(
        dirty_scrub
            .issues
            .iter()
            .any(|issue| issue.kind == super::DataScrubIssueKind::ManifestKeyMismatch),
        "simulated legacy rename metadata should trigger manifest_key_mismatch, report={dirty_scrub:?}"
    );

    let dry_run = store
        .reconcile_legacy_rename_logical_paths(true)
        .await
        .unwrap();
    assert_eq!(dry_run.eligible_records, 1);
    assert_eq!(dry_run.updated_records, 0);

    let after_dry_run = store.list_versions("docs/b.txt").await.unwrap().unwrap();
    let dry_run_original = after_dry_run
        .versions
        .iter()
        .find(|record| record.version_id == put.version_id)
        .expect("original version should still be present after dry run");
    assert_eq!(dry_run_original.logical_path.as_deref(), Some("docs/b.txt"));

    let applied = store
        .reconcile_legacy_rename_logical_paths(false)
        .await
        .unwrap();
    assert_eq!(applied.eligible_records, 1);
    assert_eq!(applied.updated_records, 1);
    assert_eq!(applied.sampled_updates.len(), 1);
    assert_eq!(
        applied.sampled_updates[0].corrected_logical_path,
        "docs/a.txt"
    );

    let after_apply = store.list_versions("docs/b.txt").await.unwrap().unwrap();
    let repaired_original = after_apply
        .versions
        .iter()
        .find(|record| record.version_id == put.version_id)
        .expect("original version should still be present after repair");
    assert_eq!(
        repaired_original.logical_path.as_deref(),
        Some("docs/a.txt")
    );

    let clean_scrub = store.run_data_scrub().await.unwrap();
    assert_eq!(
        clean_scrub.issue_count, 0,
        "legacy rename reconcile should leave scrub clean, report={clean_scrub:?}"
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    reconcile_legacy_rename_logical_paths_repairs_old_rename_metadata_impl,
    reconcile_legacy_rename_logical_paths_repairs_old_rename_metadata,
    reconcile_legacy_rename_logical_paths_repairs_old_rename_metadata_turso
);

async fn reconcile_legacy_rename_logical_paths_repairs_intermediate_stale_paths_impl(
    backend: StorageTestBackend,
) {
    // Regression test for the multi-rename case: legacy rename behavior updated a non-head
    // version's logical_path to an intermediate path (not the current live head path), so the
    // original guard that only repaired versions pointing at the current head path would
    // incorrectly skip them as "unrelated mismatches".
    let (root, mut store) = backend
        .init_store("legacy-rename-logical-path-intermediate")
        .await;

    let put = store
        .put_object_versioned(
            "docs/a.txt",
            Bytes::from_static(b"hello"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let mutation = store
        .rename_object_path("docs/a.txt", "docs/b.txt", false)
        .await
        .unwrap();
    assert_eq!(mutation, PathMutationResult::Applied);

    let object_id = store
        .object_id_for_key("docs/b.txt")
        .await
        .unwrap()
        .expect("renamed object should be current at destination");

    // Simulate legacy rename behavior: the original put version's logical_path was incorrectly
    // updated to the intermediate path "docs/b.txt" when the first rename happened.
    let mut index = store
        .load_version_index_by_object_id(&object_id)
        .await
        .unwrap()
        .expect("renamed object should retain version index");
    index
        .versions
        .get_mut(&put.version_id)
        .expect("original version should remain in renamed object history")
        .logical_path = Some("docs/b.txt".to_string());
    store
        .persist_version_index_by_object_id(&object_id, &index)
        .await
        .unwrap();

    // Second rename using the current (correct) behavior, which does not touch non-head paths.
    let mutation = store
        .rename_object_path("docs/b.txt", "docs/c.txt", false)
        .await
        .unwrap();
    assert_eq!(mutation, PathMutationResult::Applied);

    // Now the original put version has logical_path = "docs/b.txt" (the intermediate stale path)
    // but its manifest key is "docs/a.txt". "docs/b.txt" != current head "docs/c.txt", so the
    // old guard classified this as an "unrelated mismatch" and skipped it.
    let dirty_scrub = store.run_data_scrub().await.unwrap();
    assert!(
        dirty_scrub
            .issues
            .iter()
            .any(|issue| issue.kind == super::DataScrubIssueKind::ManifestKeyMismatch),
        "stale intermediate logical_path should trigger manifest_key_mismatch, report={dirty_scrub:?}"
    );

    let dry_run = store
        .reconcile_legacy_rename_logical_paths(true)
        .await
        .unwrap();
    assert_eq!(
        dry_run.eligible_records, 1,
        "record with stale intermediate path should be eligible for repair, report={dry_run:?}"
    );
    assert_eq!(dry_run.updated_records, 0);
    assert_eq!(dry_run.skipped_unrelated_mismatches, 0);

    let after_dry_run = store.list_versions("docs/c.txt").await.unwrap().unwrap();
    let dry_run_original = after_dry_run
        .versions
        .iter()
        .find(|record| record.version_id == put.version_id)
        .expect("original version should still be present after dry run");
    assert_eq!(
        dry_run_original.logical_path.as_deref(),
        Some("docs/b.txt"),
        "dry run must not mutate"
    );

    let applied = store
        .reconcile_legacy_rename_logical_paths(false)
        .await
        .unwrap();
    assert_eq!(applied.eligible_records, 1);
    assert_eq!(applied.updated_records, 1);
    assert_eq!(applied.sampled_updates.len(), 1);
    assert_eq!(applied.sampled_updates[0].old_logical_path, "docs/b.txt");
    assert_eq!(
        applied.sampled_updates[0].corrected_logical_path,
        "docs/a.txt"
    );

    let after_apply = store.list_versions("docs/c.txt").await.unwrap().unwrap();
    let repaired_original = after_apply
        .versions
        .iter()
        .find(|record| record.version_id == put.version_id)
        .expect("original version should still be present after repair");
    assert_eq!(
        repaired_original.logical_path.as_deref(),
        Some("docs/a.txt"),
        "original version should have its path corrected back to the manifest key"
    );

    let clean_scrub = store.run_data_scrub().await.unwrap();
    assert_eq!(
        clean_scrub.issue_count, 0,
        "reconcile should leave scrub clean after repairing intermediate stale paths, report={clean_scrub:?}"
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    reconcile_legacy_rename_logical_paths_repairs_intermediate_stale_paths_impl,
    reconcile_legacy_rename_logical_paths_repairs_intermediate_stale_paths,
    reconcile_legacy_rename_logical_paths_repairs_intermediate_stale_paths_turso
);

async fn compact_snapshot_history_keeps_overlap_boundaries_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("compact-snapshot-history-overlap").await;

    store
        .put_object_versioned(
            "docs/a.txt",
            Bytes::from_static(b"alpha-1"),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    persist_snapshot_fixture(&store, "snap-overlap-001", 100).await;

    store
        .put_object_versioned(
            "docs/b.txt",
            Bytes::from_static(b"bravo-1"),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    persist_snapshot_fixture(&store, "snap-overlap-002", 200).await;

    store
        .put_object_versioned(
            "docs/a.txt",
            Bytes::from_static(b"alpha-2"),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    persist_snapshot_fixture(&store, "snap-overlap-003", 300).await;

    store
        .put_object_versioned(
            "docs/c.txt",
            Bytes::from_static(b"charlie-1"),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    persist_snapshot_fixture(&store, "snap-overlap-004", 400).await;

    let dry_run = store.compact_snapshot_history(true).await.unwrap();
    assert_eq!(dry_run.snapshots_before, 4);
    assert_eq!(dry_run.snapshots_retained, 2);
    assert_eq!(dry_run.removable_snapshots, 2);
    assert_eq!(dry_run.removed_snapshots, 0);
    assert!(!dry_run.vacuumed_metadata_db);
    assert_eq!(dry_run.overlap_flush_boundaries, 1);
    assert_eq!(dry_run.time_window_flush_boundaries, 0);
    assert_eq!(
        snapshot_ids_chronological(&store).await,
        vec![
            "snap-overlap-001".to_string(),
            "snap-overlap-002".to_string(),
            "snap-overlap-003".to_string(),
            "snap-overlap-004".to_string(),
        ]
    );

    let applied = store.compact_snapshot_history(false).await.unwrap();
    assert_eq!(applied.removed_snapshots, 2);
    assert_eq!(
        applied.vacuumed_metadata_db,
        backend.supports_metadata_vacuum()
    );
    assert_eq!(
        snapshot_ids_chronological(&store).await,
        vec![
            "snap-overlap-002".to_string(),
            "snap-overlap-004".to_string(),
        ]
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    compact_snapshot_history_keeps_overlap_boundaries_impl,
    compact_snapshot_history_keeps_overlap_boundaries,
    compact_snapshot_history_keeps_overlap_boundaries_turso
);

async fn compact_snapshot_history_limits_batch_window_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("compact-snapshot-history-window").await;

    store
        .put_object_versioned(
            "docs/a.txt",
            Bytes::from_static(b"alpha"),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    persist_snapshot_fixture(&store, "snap-window-001", 1_000).await;

    store
        .put_object_versioned(
            "docs/b.txt",
            Bytes::from_static(b"bravo"),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    persist_snapshot_fixture(&store, "snap-window-002", 1_000 + 3_600).await;

    store
        .put_object_versioned(
            "docs/c.txt",
            Bytes::from_static(b"charlie"),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    persist_snapshot_fixture(&store, "snap-window-003", 1_000 + 7_201).await;

    let dry_run = store.compact_snapshot_history(true).await.unwrap();
    assert_eq!(dry_run.snapshots_before, 3);
    assert_eq!(dry_run.snapshots_retained, 2);
    assert_eq!(dry_run.removable_snapshots, 1);
    assert!(!dry_run.vacuumed_metadata_db);
    assert_eq!(dry_run.overlap_flush_boundaries, 0);
    assert_eq!(dry_run.time_window_flush_boundaries, 1);

    let applied = store.compact_snapshot_history(false).await.unwrap();
    assert_eq!(applied.removed_snapshots, 1);
    assert_eq!(
        applied.vacuumed_metadata_db,
        backend.supports_metadata_vacuum()
    );
    assert_eq!(
        snapshot_ids_chronological(&store).await,
        vec!["snap-window-002".to_string(), "snap-window-003".to_string(),]
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    compact_snapshot_history_limits_batch_window_impl,
    compact_snapshot_history_limits_batch_window,
    compact_snapshot_history_limits_batch_window_turso
);

async fn persist_uncompressed_snapshot_fixture(
    backend: StorageTestBackend,
    metadata_db_path: &Path,
    snapshot_id: &str,
    created_at_unix: u64,
) {
    let manifest = SnapshotManifest {
        id: snapshot_id.to_string(),
        created_at_unix,
        objects: HashMap::new(),
        object_ids: HashMap::new(),
    };
    let payload = serde_json::to_vec_pretty(&manifest).unwrap();
    match backend {
        StorageTestBackend::Sqlite => {
            let db = rusqlite::Connection::open(metadata_db_path).unwrap();
            db.execute(
                "INSERT INTO snapshots (snapshot_id, created_at_unix, object_count, snapshot_json)
                 VALUES (?1, ?2, 0, ?3)
                 ON CONFLICT(snapshot_id) DO UPDATE SET
                     created_at_unix = excluded.created_at_unix,
                     object_count = excluded.object_count,
                     snapshot_json = excluded.snapshot_json",
                rusqlite::params![snapshot_id, created_at_unix as i64, payload],
            )
            .unwrap();
        }
        #[cfg(feature = "turso-metadata")]
        StorageTestBackend::Turso => {
            let db = turso::Builder::new_local(&metadata_db_path.to_string_lossy())
                .build()
                .await
                .unwrap();
            let conn = db.connect().unwrap();
            conn.execute(
                "INSERT INTO snapshots (snapshot_id, created_at_unix, object_count, snapshot_json)
                 VALUES (?1, ?2, 0, ?3)
                 ON CONFLICT(snapshot_id) DO UPDATE SET
                     created_at_unix = excluded.created_at_unix,
                     object_count = excluded.object_count,
                     snapshot_json = excluded.snapshot_json",
                (snapshot_id, created_at_unix as i64, payload),
            )
            .await
            .unwrap();
        }
    }
}

async fn compress_snapshot_json_data_compresses_uncompressed_snapshots_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("compress-snapshot-json").await;

    // One compressed snapshot via the normal path.
    persist_snapshot_fixture(&store, "snap-compress-001", 100).await;

    // Two uncompressed snapshots inserted directly, simulating pre-compression legacy data.
    persist_uncompressed_snapshot_fixture(
        backend,
        &store.metadata_db_path,
        "snap-compress-002",
        200,
    )
    .await;
    persist_uncompressed_snapshot_fixture(
        backend,
        &store.metadata_db_path,
        "snap-compress-003",
        300,
    )
    .await;

    let dry_run = store.compress_snapshot_json_data(true).await.unwrap();
    assert_eq!(dry_run.snapshots_scanned, 3);
    assert_eq!(dry_run.snapshots_eligible, 2);
    assert_eq!(dry_run.snapshots_compressed, 0);
    assert_eq!(dry_run.snapshots_already_compressed, 1);
    assert!(dry_run.dry_run);
    // Dry run must not have changed anything.
    let still_eligible = store
        .metadata_store
        .list_uncompressed_snapshot_ids()
        .await
        .unwrap();
    assert_eq!(still_eligible.len(), 2);

    let applied = store.compress_snapshot_json_data(false).await.unwrap();
    assert_eq!(applied.snapshots_compressed, 2);
    assert!(!applied.dry_run);

    // No uncompressed snapshots remain.
    let second_run = store.compress_snapshot_json_data(true).await.unwrap();
    assert_eq!(second_run.snapshots_eligible, 0);
    assert_eq!(second_run.snapshots_already_compressed, 3);

    // All snapshots are still readable with correct IDs.
    let ids = snapshot_ids_chronological(&store).await;
    assert_eq!(
        ids,
        vec![
            "snap-compress-001".to_string(),
            "snap-compress-002".to_string(),
            "snap-compress-003".to_string(),
        ]
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    compress_snapshot_json_data_compresses_uncompressed_snapshots_impl,
    compress_snapshot_json_data_compresses_uncompressed_snapshots,
    compress_snapshot_json_data_compresses_uncompressed_snapshots_turso
);

async fn live_snapshot_batch_reuses_snapshot_for_distinct_paths_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("live-snapshot-batch-distinct").await;

    let first = store
        .put_object_versioned(
            "docs/a.txt",
            Bytes::from_static(b"a1"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let second = store
        .put_object_versioned(
            "docs/b.txt",
            Bytes::from_static(b"b1"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    assert_eq!(first.snapshot_id, second.snapshot_id);
    assert_eq!(
        snapshot_ids_chronological(&store).await,
        vec![first.snapshot_id.clone()]
    );
    assert_eq!(
        store.active_snapshot_batch_id_for_test(),
        Some(first.snapshot_id.clone())
    );

    let snapshot = store
        .load_snapshot_manifest(&first.snapshot_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.objects.len(), 2);
    assert!(snapshot.objects.contains_key("docs/a.txt"));
    assert!(snapshot.objects.contains_key("docs/b.txt"));

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    live_snapshot_batch_reuses_snapshot_for_distinct_paths_impl,
    live_snapshot_batch_reuses_snapshot_for_distinct_paths,
    live_snapshot_batch_reuses_snapshot_for_distinct_paths_turso
);

async fn live_snapshot_batch_flushes_on_overlap_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("live-snapshot-batch-overlap").await;

    let first = store
        .put_object_versioned(
            "docs/readme.txt",
            Bytes::from_static(b"v1"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let second = store
        .put_object_versioned(
            "docs/readme.txt",
            Bytes::from_static(b"v2"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    assert_ne!(first.snapshot_id, second.snapshot_id);
    assert_eq!(
        snapshot_ids_chronological(&store).await,
        vec![first.snapshot_id.clone(), second.snapshot_id.clone()]
    );

    let payload = store
        .get_object(
            "docs/readme.txt",
            Some(&first.snapshot_id),
            None,
            ObjectReadMode::Preferred,
        )
        .await
        .unwrap();
    assert_eq!(payload.as_ref(), b"v1");

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    live_snapshot_batch_flushes_on_overlap_impl,
    live_snapshot_batch_flushes_on_overlap,
    live_snapshot_batch_flushes_on_overlap_turso
);

async fn live_snapshot_batch_honors_max_window_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("live-snapshot-batch-window").await;

    let first = store
        .put_object_versioned(
            "docs/a.txt",
            Bytes::from_static(b"a1"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .set_snapshot_batch_started_at_unix_for_test(
            unix_ts().saturating_sub(SNAPSHOT_HISTORY_MAX_BATCH_WINDOW_SECS + 1),
        )
        .await
        .unwrap();

    let second = store
        .put_object_versioned(
            "docs/b.txt",
            Bytes::from_static(b"b1"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    assert_ne!(first.snapshot_id, second.snapshot_id);
    assert_eq!(
        snapshot_ids_chronological(&store).await,
        vec![first.snapshot_id.clone(), second.snapshot_id.clone()]
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    live_snapshot_batch_honors_max_window_impl,
    live_snapshot_batch_honors_max_window,
    live_snapshot_batch_honors_max_window_turso
);

async fn live_snapshot_batch_state_survives_restart_impl(backend: StorageTestBackend) {
    let root = test_store_dir(&format!("live-snapshot-batch-restart-{}", backend.suffix()));
    let mut store = backend.open_store(root.clone()).await;

    let first = store
        .put_object_versioned(
            "docs/a.txt",
            Bytes::from_static(b"a1"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let second = store
        .put_object_versioned(
            "docs/b.txt",
            Bytes::from_static(b"b1"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(first.snapshot_id, second.snapshot_id);

    drop(store);

    let mut reopened = backend.open_store(root.clone()).await;
    assert_eq!(
        reopened.active_snapshot_batch_id_for_test(),
        Some(first.snapshot_id.clone())
    );

    let third = reopened
        .put_object_versioned(
            "docs/c.txt",
            Bytes::from_static(b"c1"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(third.snapshot_id, first.snapshot_id);
    assert_eq!(
        snapshot_ids_chronological(&reopened).await,
        vec![first.snapshot_id.clone()]
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    live_snapshot_batch_state_survives_restart_impl,
    live_snapshot_batch_state_survives_restart,
    live_snapshot_batch_state_survives_restart_turso
);

async fn rename_replication_subjects_include_source_path_deletion_event_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend
        .init_store("rename-replication-subjects-source-delete")
        .await;

    store
        .put_object_versioned(
            "docs/a.txt",
            Bytes::from_static(b"hello"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let mutation = store
        .rename_object_path("docs/a.txt", "docs/b.txt", false)
        .await
        .unwrap();
    assert_eq!(mutation, PathMutationResult::Applied);

    let subjects = store.list_replication_subjects().await.unwrap();
    assert!(subjects.contains(&"docs/b.txt".to_string()));
    assert!(
        subjects
            .iter()
            .any(|subject| subject.starts_with("docs/a.txt@")),
        "expected rename to leave a versioned deletion subject for the old path, subjects={subjects:?}"
    );
    assert!(
        !subjects.contains(&"docs/a.txt".to_string()),
        "old path should only remain visible as a deletion/version subject, subjects={subjects:?}"
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    rename_replication_subjects_include_source_path_deletion_event_impl,
    rename_replication_subjects_include_source_path_deletion_event,
    rename_replication_subjects_include_source_path_deletion_event_turso
);

async fn rename_replication_subjects_use_each_heads_own_logical_path_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend
        .init_store("rename-replication-subjects-own-head-path")
        .await;

    store
        .put_object_versioned(
            "docs/a.txt",
            Bytes::from_static(b"hello"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let mutation = store
        .rename_object_path("docs/a.txt", "docs/b.txt", false)
        .await
        .unwrap();
    assert_eq!(mutation, PathMutationResult::Applied);

    let renamed_object_id = store
        .object_id_for_key("docs/b.txt")
        .await
        .unwrap()
        .expect("renamed destination path should remain current");
    let renamed_index = store
        .load_version_index_by_object_id(&renamed_object_id)
        .await
        .unwrap()
        .expect("renamed destination should have a version index");
    let renamed_record = renamed_index
        .versions
        .values()
        .find(|record| record.version_id.starts_with("ren-"))
        .cloned()
        .expect("expected renamed head version record");

    let tombstone_subject = store
        .list_metadata_subjects()
        .await
        .unwrap()
        .into_iter()
        .find(|subject| subject.starts_with("docs/a.txt@rename-tomb-"))
        .expect("expected rename tombstone subject on source path");
    let (_, tombstone_version_id) = tombstone_subject
        .split_once('@')
        .expect("rename tombstone subject should include version id");
    let tombstone_object_id = store
        .resolve_object_id_for_key_version("docs/a.txt", tombstone_version_id)
        .await
        .unwrap()
        .expect("expected object id for rename tombstone");
    let mut tombstone_index = store
        .load_version_index_by_object_id(&tombstone_object_id)
        .await
        .unwrap()
        .expect("expected version index for rename tombstone");

    let mut divergent_renamed_record = renamed_record.clone();
    divergent_renamed_record.object_id = tombstone_object_id.clone();
    tombstone_index.versions.insert(
        divergent_renamed_record.version_id.clone(),
        divergent_renamed_record.clone(),
    );
    tombstone_index.head_version_ids = vec![
        tombstone_version_id.to_string(),
        divergent_renamed_record.version_id.clone(),
    ];
    tombstone_index.preferred_head_version_id = Some(tombstone_version_id.to_string());
    store
        .persist_version_index_by_object_id(&tombstone_object_id, &tombstone_index)
        .await
        .unwrap();

    let subjects = store.list_replication_subjects().await.unwrap();
    assert!(
        subjects.contains(&format!(
            "docs/b.txt@{}",
            divergent_renamed_record.version_id
        )),
        "renamed head should remain advertised on its destination path, subjects={subjects:?}"
    );
    assert!(
        !subjects.contains(&format!(
            "docs/a.txt@{}",
            divergent_renamed_record.version_id
        )),
        "renamed head must not be advertised under the old path, subjects={subjects:?}"
    );

    let wrong_export = store
        .export_replication_bundle(
            "docs/a.txt",
            Some(&divergent_renamed_record.version_id),
            ObjectReadMode::Preferred,
        )
        .await
        .unwrap();
    assert!(
        wrong_export.is_none(),
        "source path should not resolve to renamed destination version"
    );

    let right_export = store
        .export_replication_bundle(
            "docs/b.txt",
            Some(&divergent_renamed_record.version_id),
            ObjectReadMode::Preferred,
        )
        .await
        .unwrap()
        .expect("destination path should resolve the renamed version");
    assert_eq!(right_export.key, "docs/b.txt");
    assert_eq!(right_export.manifest.key, "docs/b.txt");

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    rename_replication_subjects_use_each_heads_own_logical_path_impl,
    rename_replication_subjects_use_each_heads_own_logical_path,
    rename_replication_subjects_use_each_heads_own_logical_path_turso
);

async fn versioned_exports_preserve_historical_rename_tombstone_after_key_reuse_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend
        .init_store("versioned-export-historical-rename-tombstone")
        .await;

    store
        .put_object_versioned(
            "docs/a.txt",
            Bytes::from_static(b"before-rename"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let mutation = store
        .rename_object_path("docs/a.txt", "docs/b.txt", false)
        .await
        .unwrap();
    assert_eq!(mutation, PathMutationResult::Applied);

    let tombstone_subject = store
        .list_metadata_subjects()
        .await
        .unwrap()
        .into_iter()
        .find(|subject| subject.starts_with("docs/a.txt@rename-tomb-"))
        .expect("expected rename tombstone subject for original path");
    let (_, tombstone_version_id) = tombstone_subject
        .split_once('@')
        .expect("rename tombstone subject should include version id");
    let tombstone_version_id = tombstone_version_id.to_string();

    let tombstone_metadata_before_reuse = store
        .export_metadata_bundle(
            "docs/a.txt",
            Some(&tombstone_version_id),
            ObjectReadMode::Preferred,
        )
        .await
        .unwrap()
        .expect("expected metadata export bundle before key reuse");
    let tombstone_object_id = tombstone_metadata_before_reuse
        .object_id
        .clone()
        .expect("historical tombstone export should include object id");

    let tombstone_replication_before_reuse = store
        .export_replication_bundle(
            "docs/a.txt",
            Some(&tombstone_version_id),
            ObjectReadMode::Preferred,
        )
        .await
        .unwrap()
        .expect("expected replication export bundle before key reuse");
    assert_eq!(
        tombstone_replication_before_reuse.version_id.as_deref(),
        Some(tombstone_version_id.as_str())
    );
    assert_eq!(
        tombstone_replication_before_reuse.manifest_hash,
        TOMBSTONE_MANIFEST_HASH
    );

    store
        .put_object_versioned(
            "docs/a.txt",
            Bytes::from_static(b"after-recreate"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let current_versions = store
        .list_versions("docs/a.txt")
        .await
        .unwrap()
        .expect("recreated key should have versions");
    assert_ne!(current_versions.object_id, tombstone_object_id);

    let metadata_subjects = store.list_metadata_subjects().await.unwrap();
    assert!(
        metadata_subjects.contains(&tombstone_subject),
        "expected historical rename tombstone to stay advertised after key reuse, subjects={metadata_subjects:?}"
    );

    let tombstone_metadata_after_reuse = store
        .export_metadata_bundle(
            "docs/a.txt",
            Some(&tombstone_version_id),
            ObjectReadMode::Preferred,
        )
        .await
        .unwrap()
        .expect("expected metadata export bundle for advertised historical rename tombstone");
    assert_eq!(
        tombstone_metadata_after_reuse.object_id.as_deref(),
        Some(tombstone_object_id.as_str())
    );
    assert_eq!(tombstone_metadata_after_reuse.versions.len(), 1);
    assert_eq!(
        tombstone_metadata_after_reuse.versions[0].version_id,
        tombstone_version_id
    );

    let tombstone_replication_after_reuse = store
        .export_replication_bundle(
            "docs/a.txt",
            Some(&tombstone_version_id),
            ObjectReadMode::Preferred,
        )
        .await
        .unwrap()
        .expect("expected replication export bundle for advertised historical rename tombstone");
    assert_eq!(
        tombstone_replication_after_reuse.version_id.as_deref(),
        Some(tombstone_version_id.as_str())
    );
    assert_eq!(
        tombstone_replication_after_reuse.manifest_hash,
        TOMBSTONE_MANIFEST_HASH
    );
    assert!(tombstone_replication_after_reuse.manifest.chunks.is_empty());

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    versioned_exports_preserve_historical_rename_tombstone_after_key_reuse_impl,
    versioned_exports_preserve_historical_rename_tombstone_after_key_reuse,
    versioned_exports_preserve_historical_rename_tombstone_after_key_reuse_turso
);

async fn copy_creates_new_object_id_with_provenance_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("copy-provenance-object-id").await;

    let _ = store
        .put_object_versioned(
            "docs/source.txt",
            Bytes::from_static(b"source-v1"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let source_before = store
        .list_versions("docs/source.txt")
        .await
        .unwrap()
        .unwrap();
    let source_object_id = source_before.object_id.clone();
    let source_head_version_id = source_before
        .preferred_head_version_id
        .clone()
        .expect("source should have a preferred head");

    let mutation = store
        .copy_object_path("docs/source.txt", "docs/copy.txt", false)
        .await
        .unwrap();
    assert_eq!(mutation, PathMutationResult::Applied);

    let copy_versions = store.list_versions("docs/copy.txt").await.unwrap().unwrap();
    assert_ne!(copy_versions.object_id, source_object_id);
    assert_eq!(copy_versions.versions.len(), 1);
    let copy_root = &copy_versions.versions[0];
    assert_eq!(
        copy_root.copied_from_object_id.as_deref(),
        Some(source_object_id.as_str())
    );
    assert_eq!(
        copy_root.copied_from_version_id.as_deref(),
        Some(source_head_version_id.as_str())
    );
    assert_eq!(
        copy_root.copied_from_path.as_deref(),
        Some("docs/source.txt")
    );

    let copied_payload = store
        .get_object("docs/copy.txt", None, None, ObjectReadMode::Preferred)
        .await
        .unwrap();
    assert_eq!(copied_payload.as_ref(), b"source-v1");

    let _ = store
        .put_object_versioned(
            "docs/copy.txt",
            Bytes::from_static(b"copy-v2"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let source_after = store
        .get_object("docs/source.txt", None, None, ObjectReadMode::Preferred)
        .await
        .unwrap();
    assert_eq!(source_after.as_ref(), b"source-v1");

    let copy_after = store
        .get_object("docs/copy.txt", None, None, ObjectReadMode::Preferred)
        .await
        .unwrap();
    assert_eq!(copy_after.as_ref(), b"copy-v2");

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    copy_creates_new_object_id_with_provenance_impl,
    copy_creates_new_object_id_with_provenance,
    copy_creates_new_object_id_with_provenance_turso
);

async fn copy_overwrite_preserves_target_history_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("copy-overwrite-history").await;

    let source = store
        .put_object_versioned(
            "docs/source.txt",
            Bytes::from_static(b"source-v1"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let target = store
        .put_object_versioned(
            "docs/target.txt",
            Bytes::from_static(b"target-v1"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let target_before = store
        .list_versions("docs/target.txt")
        .await
        .unwrap()
        .unwrap();

    let copied = store
        .copy_object_path("docs/source.txt", "docs/target.txt", true)
        .await
        .unwrap();
    assert_eq!(copied, PathMutationResult::Applied);

    let payload = store
        .get_object("docs/target.txt", None, None, ObjectReadMode::Preferred)
        .await
        .unwrap();
    assert_eq!(payload.as_ref(), b"source-v1");

    let target_after = store
        .list_versions("docs/target.txt")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(target_after.object_id, target_before.object_id);
    assert_eq!(target_after.versions.len(), 2);
    let preferred_head_id = target_after
        .preferred_head_version_id
        .clone()
        .expect("overwritten target should have a preferred head");
    let preferred_head = target_after
        .versions
        .iter()
        .find(|record| record.version_id == preferred_head_id)
        .expect("preferred head should exist");
    assert_eq!(
        preferred_head.parent_version_ids,
        vec![target.version_id.clone()]
    );
    assert_eq!(
        preferred_head.copied_from_version_id.as_deref(),
        Some(source.version_id.as_str())
    );
    assert_eq!(
        preferred_head.copied_from_path.as_deref(),
        Some("docs/source.txt")
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    copy_overwrite_preserves_target_history_impl,
    copy_overwrite_preserves_target_history,
    copy_overwrite_preserves_target_history_turso
);

async fn restore_snapshot_same_path_creates_new_head_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("restore-snapshot-same-path").await;

    let first = store
        .put_object_versioned(
            "docs/readme.txt",
            Bytes::from_static(b"v1"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let _second = store
        .put_object_versioned(
            "docs/readme.txt",
            Bytes::from_static(b"v2"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let restored = store
        .restore_snapshot_path(
            &first.snapshot_id,
            "docs/readme.txt",
            "docs/readme.txt",
            false,
            false,
        )
        .await
        .unwrap();
    match restored {
        SnapshotRestoreMutationResult::Applied(report) => {
            assert_eq!(report.restored_count, 1);
            assert!(!report.recursive);
        }
        other => panic!("expected applied restore, got {other:?}"),
    }

    let payload = store
        .get_object("docs/readme.txt", None, None, ObjectReadMode::Preferred)
        .await
        .unwrap();
    assert_eq!(payload.as_ref(), b"v1");

    let versions = store
        .list_versions("docs/readme.txt")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(versions.versions.len(), 3);
    let preferred_head_id = versions
        .preferred_head_version_id
        .clone()
        .expect("restored path should have a preferred head");
    let restored_head = versions
        .versions
        .iter()
        .find(|record| record.version_id == preferred_head_id)
        .expect("preferred head should exist in versions");
    assert_eq!(restored_head.parent_version_ids.len(), 1);
    assert_eq!(
        restored_head.copied_from_version_id.as_deref(),
        Some(first.version_id.as_str())
    );
    assert_eq!(
        restored_head.copied_from_path.as_deref(),
        Some("docs/readme.txt")
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    restore_snapshot_same_path_creates_new_head_impl,
    restore_snapshot_same_path_creates_new_head,
    restore_snapshot_same_path_creates_new_head_turso
);

async fn restore_snapshot_to_custom_target_uses_metadata_copy_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("restore-snapshot-custom-target").await;

    let first = store
        .put_object_versioned(
            "docs/source.txt",
            Bytes::from_static(b"source-v1"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let source_versions = store
        .list_versions("docs/source.txt")
        .await
        .unwrap()
        .unwrap();
    let source_object_id = source_versions.object_id.clone();

    let restored = store
        .restore_snapshot_path(
            &first.snapshot_id,
            "docs/source.txt",
            "restored/copy.txt",
            false,
            false,
        )
        .await
        .unwrap();
    match restored {
        SnapshotRestoreMutationResult::Applied(report) => {
            assert_eq!(report.restored_count, 1);
            assert_eq!(report.target_path, "restored/copy.txt");
        }
        other => panic!("expected applied restore, got {other:?}"),
    }

    let copied_payload = store
        .get_object("restored/copy.txt", None, None, ObjectReadMode::Preferred)
        .await
        .unwrap();
    assert_eq!(copied_payload.as_ref(), b"source-v1");

    let copy_versions = store
        .list_versions("restored/copy.txt")
        .await
        .unwrap()
        .unwrap();
    assert_ne!(copy_versions.object_id, source_object_id);
    assert_eq!(copy_versions.versions.len(), 1);
    let copy_root = &copy_versions.versions[0];
    assert_eq!(
        copy_root.copied_from_object_id.as_deref(),
        Some(source_object_id.as_str())
    );
    assert_eq!(
        copy_root.copied_from_version_id.as_deref(),
        Some(first.version_id.as_str())
    );
    assert_eq!(
        copy_root.copied_from_path.as_deref(),
        Some("docs/source.txt")
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    restore_snapshot_to_custom_target_uses_metadata_copy_impl,
    restore_snapshot_to_custom_target_uses_metadata_copy,
    restore_snapshot_to_custom_target_uses_metadata_copy_turso
);

async fn restore_legacy_snapshot_drops_empty_object_id_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend
        .init_store("restore-legacy-snapshot-empty-object-id")
        .await;

    let first = store
        .put_object_versioned(
            "docs/source.txt",
            Bytes::from_static(b"source-v1"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let mut snapshot = store
        .metadata_store
        .load_snapshot_manifest(&first.snapshot_id)
        .await
        .unwrap()
        .unwrap();
    snapshot
        .object_ids
        .insert("docs/source.txt".to_string(), String::new());
    store
        .metadata_store
        .persist_snapshot_manifest(&snapshot)
        .await
        .unwrap();

    let normalized_snapshot = store
        .metadata_store
        .load_snapshot_manifest(&first.snapshot_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        !normalized_snapshot
            .object_ids
            .contains_key("docs/source.txt")
    );

    let restored = store
        .restore_snapshot_path(
            &first.snapshot_id,
            "docs/source.txt",
            "restored/copy.txt",
            false,
            false,
        )
        .await
        .unwrap();
    assert!(matches!(
        restored,
        SnapshotRestoreMutationResult::Applied(_)
    ));

    let copy_versions = store
        .list_versions("restored/copy.txt")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(copy_versions.versions.len(), 1);
    assert_eq!(copy_versions.versions[0].copied_from_object_id, None);

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    restore_legacy_snapshot_drops_empty_object_id_impl,
    restore_legacy_snapshot_drops_empty_object_id,
    restore_legacy_snapshot_drops_empty_object_id_turso
);

async fn restore_version_same_path_creates_new_head_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("restore-version-same-path").await;

    let first = store
        .put_object_versioned(
            "docs/readme.txt",
            Bytes::from_static(b"v1"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let second = store
        .put_object_versioned(
            "docs/readme.txt",
            Bytes::from_static(b"v2"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let restored = store
        .restore_version_path(
            "docs/readme.txt",
            &first.version_id,
            "docs/readme.txt",
            false,
        )
        .await
        .unwrap();
    assert_eq!(restored, PathMutationResult::Applied);

    let payload = store
        .get_object("docs/readme.txt", None, None, ObjectReadMode::Preferred)
        .await
        .unwrap();
    assert_eq!(payload.as_ref(), b"v1");

    let versions = store
        .list_versions("docs/readme.txt")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(versions.versions.len(), 3);
    let preferred_head_id = versions
        .preferred_head_version_id
        .clone()
        .expect("restored path should have a preferred head");
    let restored_head = versions
        .versions
        .iter()
        .find(|record| record.version_id == preferred_head_id)
        .expect("preferred head should exist in versions");
    assert_eq!(
        restored_head.parent_version_ids,
        vec![second.version_id.clone()]
    );
    assert_eq!(
        restored_head.copied_from_version_id.as_deref(),
        Some(first.version_id.as_str())
    );
    assert_eq!(
        restored_head.copied_from_path.as_deref(),
        Some("docs/readme.txt")
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    restore_version_same_path_creates_new_head_impl,
    restore_version_same_path_creates_new_head,
    restore_version_same_path_creates_new_head_turso
);

async fn restore_history_batch_preserves_recreated_target_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend
        .init_store("restore-history-batch-target-conflict")
        .await;

    let deleted = store
        .put_object_versioned(
            "docs/readme.txt",
            Bytes::from_static(b"old content"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let deleted_object_id = store
        .object_id_for_key("docs/readme.txt")
        .await
        .unwrap()
        .unwrap();
    store
        .tombstone_object("docs/readme.txt", PutOptions::default())
        .await
        .unwrap();
    store
        .put_object_versioned(
            "docs/readme.txt",
            Bytes::from_static(b"new content"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let restore_requests = [(
        "docs/readme.txt".to_string(),
        deleted.version_id,
        deleted_object_id,
        "docs/readme.txt".to_string(),
    )];
    let sources = store
        .store_history_inspector()
        .resolve_version_restore_sources(&restore_requests)
        .await
        .unwrap();
    let batch = store
        .restore_resolved_version_paths_batch(&restore_requests, &sources)
        .await
        .unwrap();
    assert!(batch.finalization_error.is_none());
    assert!(matches!(
        batch.results.as_slice(),
        [Ok(PathMutationResult::TargetExists)]
    ));
    assert_eq!(
        store
            .get_object("docs/readme.txt", None, None, ObjectReadMode::Preferred)
            .await
            .unwrap()
            .as_ref(),
        b"new content"
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    restore_history_batch_preserves_recreated_target_impl,
    restore_history_batch_preserves_recreated_target,
    restore_history_batch_preserves_recreated_target_turso
);

async fn restore_history_batch_keeps_partial_successes_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend
        .init_store("restore-history-batch-partial-success")
        .await;

    let restored = store
        .put_object_versioned(
            "docs/restored.txt",
            Bytes::from_static(b"restored content"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let restored_object_id = store
        .object_id_for_key("docs/restored.txt")
        .await
        .unwrap()
        .unwrap();
    store
        .tombstone_object("docs/restored.txt", PutOptions::default())
        .await
        .unwrap();
    let also_restored = store
        .put_object_versioned(
            "docs/also-restored.txt",
            Bytes::from_static(b"also restored content"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let also_restored_object_id = store
        .object_id_for_key("docs/also-restored.txt")
        .await
        .unwrap()
        .unwrap();
    store
        .tombstone_object("docs/also-restored.txt", PutOptions::default())
        .await
        .unwrap();
    let broken = store
        .put_object_versioned(
            "docs/broken.txt",
            Bytes::from_static(b"broken content"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let broken_object_id = store
        .object_id_for_key("docs/broken.txt")
        .await
        .unwrap()
        .unwrap();
    store
        .tombstone_object("docs/broken.txt", PutOptions::default())
        .await
        .unwrap();
    fs::remove_file(store.manifest_path_for_test(&broken.manifest_hash))
        .await
        .unwrap();

    let restore_requests = [
        (
            "docs/restored.txt".to_string(),
            restored.version_id,
            restored_object_id,
            "docs/restored.txt".to_string(),
        ),
        (
            "docs/also-restored.txt".to_string(),
            also_restored.version_id,
            also_restored_object_id,
            "docs/also-restored.txt".to_string(),
        ),
        (
            "docs/broken.txt".to_string(),
            broken.version_id,
            broken_object_id,
            "docs/broken.txt".to_string(),
        ),
    ];
    let sources = store
        .store_history_inspector()
        .resolve_version_restore_sources(&restore_requests)
        .await
        .unwrap();
    let batch = store
        .restore_resolved_version_paths_batch(&restore_requests, &sources)
        .await
        .unwrap();
    assert!(batch.finalization_error.is_none());
    let results = batch.results;
    assert!(matches!(
        results.first(),
        Some(Ok(PathMutationResult::Applied))
    ));
    assert!(matches!(
        results.get(1),
        Some(Ok(PathMutationResult::Applied))
    ));
    assert!(results.get(2).is_some_and(Result::is_err));
    assert_eq!(
        store
            .get_object("docs/restored.txt", None, None, ObjectReadMode::Preferred)
            .await
            .unwrap()
            .as_ref(),
        b"restored content"
    );
    assert_eq!(
        store
            .get_object(
                "docs/also-restored.txt",
                None,
                None,
                ObjectReadMode::Preferred,
            )
            .await
            .unwrap()
            .as_ref(),
        b"also restored content"
    );
    let snapshot_id = store
        .active_snapshot_batch_id_for_test()
        .expect("restored history batch should record one snapshot batch");
    let snapshot = store
        .load_snapshot_manifest(&snapshot_id)
        .await
        .unwrap()
        .expect("restored history batch snapshot should persist");
    assert!(snapshot.objects.contains_key("docs/restored.txt"));
    assert!(snapshot.objects.contains_key("docs/also-restored.txt"));

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    restore_history_batch_keeps_partial_successes_impl,
    restore_history_batch_keeps_partial_successes,
    restore_history_batch_keeps_partial_successes_turso
);

async fn recoverable_history_entries_include_deleted_and_moved_paths_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("recoverable-history-entries").await;

    let deleted = store
        .put_object_versioned(
            "deleted.txt",
            Bytes::from_static(b"deleted payload"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .tombstone_object("deleted.txt", PutOptions::default())
        .await
        .unwrap();

    store
        .put_object_versioned(
            "recreated.txt",
            Bytes::from_static(b"original payload"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .tombstone_object("recreated.txt", PutOptions::default())
        .await
        .unwrap();
    store
        .put_object_versioned(
            "recreated.txt",
            Bytes::from_static(b"replacement payload"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let moved = store
        .put_object_versioned(
            "moved/old-name.txt",
            Bytes::from_static(b"moved payload"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .rename_object_path("moved/old-name.txt", "moved/new-name.txt", false)
            .await
            .unwrap(),
        PathMutationResult::Applied
    );

    for path in ["rollup/deep/one.txt", "rollup/deep/two.txt"] {
        store
            .put_object_versioned(
                path,
                Bytes::from_static(b"rollup payload"),
                PutOptions::default(),
            )
            .await
            .unwrap();
        store
            .tombstone_object(path, PutOptions::default())
            .await
            .unwrap();
    }
    store
        .put_object_versioned(
            "a/b/c.txt",
            Bytes::from_static(b"multi-segment rollup payload"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .tombstone_object("a/b/c.txt", PutOptions::default())
        .await
        .unwrap();

    let rollup_listing = store
        .store_history_inspector()
        .list_recoverable_history_listing("rollup", 1, 1)
        .await
        .unwrap();
    assert!(
        !rollup_listing.truncated,
        "the visible prefix, not its descendants, must determine the listing limit"
    );
    assert_eq!(
        rollup_listing.entries,
        vec![RecoverableHistoryListingEntry::Prefix {
            path: "rollup/deep/".to_string(),
        }]
    );

    let multi_segment_rollup = store
        .store_history_inspector()
        .list_recoverable_history_listing("", 2, usize::MAX)
        .await
        .unwrap();
    assert!(
        multi_segment_rollup.entries.iter().any(|entry| {
            matches!(
                entry,
                RecoverableHistoryListingEntry::Prefix { path } if path == "a/b/"
            )
        }),
        "depth rollups must preserve the path segment order"
    );

    let history_listing = store
        .store_history_inspector()
        .list_recoverable_history_listing("", 64, usize::MAX)
        .await
        .unwrap();
    assert!(!history_listing.truncated);
    let history = history_listing
        .entries
        .iter()
        .filter_map(|entry| match entry {
            RecoverableHistoryListingEntry::Historical(entry) => Some(entry),
            RecoverableHistoryListingEntry::Prefix { .. } => None,
        })
        .collect::<Vec<_>>();
    let deleted_entry = history
        .iter()
        .find(|entry| entry.path == "deleted.txt")
        .expect("deleted path should remain recoverable");
    assert_eq!(deleted_entry.restore_source_path, "deleted.txt");
    assert_eq!(deleted_entry.restore_version_id, deleted.version_id);
    assert_eq!(deleted_entry.moved_to_path, None);
    let historical_descriptor = store
        .describe_history_object(
            &deleted_entry.restore_source_object_id,
            &deleted_entry.restore_source_path,
            &deleted_entry.restore_version_id,
        )
        .await
        .unwrap();
    assert_eq!(
        historical_descriptor.total_size_bytes,
        b"deleted payload".len()
    );
    assert!(
        history.iter().all(|entry| entry.path != "recreated.txt"),
        "current paths must not be exposed as recoverable history"
    );

    let moved_entry = history
        .iter()
        .find(|entry| entry.path == "moved/old-name.txt")
        .expect("old renamed path should remain recoverable");
    assert_eq!(moved_entry.restore_source_path, "moved/old-name.txt");
    assert_eq!(moved_entry.restore_version_id, moved.version_id);
    assert_eq!(
        moved_entry.moved_to_path.as_deref(),
        Some("moved/new-name.txt")
    );

    let moved_history_listing = store
        .store_history_inspector()
        .list_recoverable_history_listing("moved", 64, usize::MAX)
        .await
        .unwrap();
    assert!(!moved_history_listing.truncated);
    let moved_history = moved_history_listing
        .entries
        .iter()
        .filter_map(|entry| match entry {
            RecoverableHistoryListingEntry::Historical(entry) => Some(entry),
            RecoverableHistoryListingEntry::Prefix { .. } => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        moved_history
            .iter()
            .map(|entry| entry.path.as_str())
            .collect::<Vec<_>>(),
        vec!["moved/old-name.txt"],
        "history prefix scans must retain only their own subtree"
    );

    assert_eq!(
        store
            .restore_version_path(
                &deleted_entry.restore_source_path,
                &deleted_entry.restore_version_id,
                &deleted_entry.path,
                false,
            )
            .await
            .unwrap(),
        PathMutationResult::Applied
    );
    assert_eq!(
        store
            .restore_version_path(
                &moved_entry.restore_source_path,
                &moved_entry.restore_version_id,
                &moved_entry.path,
                false,
            )
            .await
            .unwrap(),
        PathMutationResult::Applied
    );
    assert_eq!(
        store
            .get_object("deleted.txt", None, None, ObjectReadMode::Preferred)
            .await
            .unwrap()
            .as_ref(),
        b"deleted payload"
    );
    assert_eq!(
        store
            .get_object("moved/old-name.txt", None, None, ObjectReadMode::Preferred)
            .await
            .unwrap()
            .as_ref(),
        b"moved payload"
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    recoverable_history_entries_include_deleted_and_moved_paths_impl,
    recoverable_history_entries_include_deleted_and_moved_paths,
    recoverable_history_entries_include_deleted_and_moved_paths_turso
);

async fn recoverable_history_head_projection_backfill_rebuilds_legacy_indexes_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend
        .init_store("recoverable-history-head-projection-backfill")
        .await;
    let original = store
        .put_object_versioned(
            "legacy/old-name.txt",
            Bytes::from_static(b"legacy payload"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .rename_object_path("legacy/old-name.txt", "legacy/new-name.txt", false)
            .await
            .unwrap(),
        PathMutationResult::Applied
    );

    drop(store);
    let metadata_db_path = backend.metadata_db_path(&root);
    match backend {
        StorageTestBackend::Sqlite => {
            let database = rusqlite::Connection::open(&metadata_db_path).unwrap();
            database
                .execute(
                    "INSERT INTO version_indexes(object_id, index_json) VALUES(?1, ?2)",
                    rusqlite::params!["malformed-history-index", b"not valid json"],
                )
                .unwrap();
        }
        #[cfg(feature = "turso-metadata")]
        StorageTestBackend::Turso => {
            let database = turso::Builder::new_local(&metadata_db_path.to_string_lossy())
                .build()
                .await
                .unwrap();
            database
                .connect()
                .unwrap()
                .execute(
                    "INSERT INTO version_indexes(object_id, index_json) VALUES(?1, ?2)",
                    ("malformed-history-index", b"not valid json".to_vec()),
                )
                .await
                .unwrap();
        }
    }
    let store = backend.open_store(root.clone()).await;
    store
        .metadata_store
        .clear_history_head_projections_for_test()
        .await
        .unwrap();
    let inspector = store.store_history_inspector();
    assert!(matches!(
        inspector
            .history_head_projection_backfill_state()
            .await
            .unwrap(),
        HistoryHeadProjectionBackfillState::Pending { .. }
    ));

    let mut processed_index_count = 0usize;
    loop {
        let progress = inspector
            .backfill_history_head_projection_batch()
            .await
            .unwrap();
        processed_index_count =
            processed_index_count.saturating_add(progress.processed_index_count);
        if progress.complete {
            break;
        }
    }
    assert!(processed_index_count > 0);
    assert_eq!(
        inspector
            .history_head_projection_backfill_state()
            .await
            .unwrap(),
        HistoryHeadProjectionBackfillState::Complete
    );

    let history = inspector
        .list_recoverable_history_listing("legacy", 64, usize::MAX)
        .await
        .unwrap();
    assert!(!history.truncated);
    let [RecoverableHistoryListingEntry::Historical(entry)] = history.entries.as_slice() else {
        panic!("legacy history should have exactly one direct historical entry");
    };
    assert_eq!(entry.path, "legacy/old-name.txt");
    assert_eq!(entry.restore_version_id, original.version_id);
    assert_eq!(entry.moved_to_path.as_deref(), Some("legacy/new-name.txt"));

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    recoverable_history_head_projection_backfill_rebuilds_legacy_indexes_impl,
    recoverable_history_head_projection_backfill_rebuilds_legacy_indexes,
    recoverable_history_head_projection_backfill_rebuilds_legacy_indexes_turso
);

async fn restore_version_to_custom_target_uses_metadata_copy_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("restore-version-custom-target").await;

    let first = store
        .put_object_versioned(
            "docs/source.txt",
            Bytes::from_static(b"source-v1"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let _second = store
        .put_object_versioned(
            "docs/source.txt",
            Bytes::from_static(b"source-v2"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let source_versions = store
        .list_versions("docs/source.txt")
        .await
        .unwrap()
        .unwrap();
    let source_object_id = source_versions.object_id.clone();

    let restored = store
        .restore_version_path(
            "docs/source.txt",
            &first.version_id,
            "restored/copy.txt",
            false,
        )
        .await
        .unwrap();
    assert_eq!(restored, PathMutationResult::Applied);

    let copied_payload = store
        .get_object("restored/copy.txt", None, None, ObjectReadMode::Preferred)
        .await
        .unwrap();
    assert_eq!(copied_payload.as_ref(), b"source-v1");

    let copy_versions = store
        .list_versions("restored/copy.txt")
        .await
        .unwrap()
        .unwrap();
    assert_ne!(copy_versions.object_id, source_object_id);
    assert_eq!(copy_versions.versions.len(), 1);
    let copy_root = &copy_versions.versions[0];
    assert_eq!(
        copy_root.copied_from_object_id.as_deref(),
        Some(source_object_id.as_str())
    );
    assert_eq!(
        copy_root.copied_from_version_id.as_deref(),
        Some(first.version_id.as_str())
    );
    assert_eq!(
        copy_root.copied_from_path.as_deref(),
        Some("docs/source.txt")
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    restore_version_to_custom_target_uses_metadata_copy_impl,
    restore_version_to_custom_target_uses_metadata_copy,
    restore_version_to_custom_target_uses_metadata_copy_turso
);

async fn restore_version_overwrite_preserves_target_history_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend
        .init_store("restore-version-overwrite-history")
        .await;

    let source_first = store
        .put_object_versioned(
            "docs/source.txt",
            Bytes::from_static(b"source-v1"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let _source_second = store
        .put_object_versioned(
            "docs/source.txt",
            Bytes::from_static(b"source-v2"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let target_first = store
        .put_object_versioned(
            "docs/target.txt",
            Bytes::from_static(b"target-v1"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let target_before = store
        .list_versions("docs/target.txt")
        .await
        .unwrap()
        .unwrap();

    let restored = store
        .restore_version_path(
            "docs/source.txt",
            &source_first.version_id,
            "docs/target.txt",
            true,
        )
        .await
        .unwrap();
    assert_eq!(restored, PathMutationResult::Applied);

    let payload = store
        .get_object("docs/target.txt", None, None, ObjectReadMode::Preferred)
        .await
        .unwrap();
    assert_eq!(payload.as_ref(), b"source-v1");

    let target_after = store
        .list_versions("docs/target.txt")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(target_after.object_id, target_before.object_id);
    assert_eq!(target_after.versions.len(), 2);
    let preferred_head_id = target_after
        .preferred_head_version_id
        .clone()
        .expect("overwritten target should have a preferred head");
    let preferred_head = target_after
        .versions
        .iter()
        .find(|record| record.version_id == preferred_head_id)
        .expect("preferred head should exist");
    assert_eq!(
        preferred_head.parent_version_ids,
        vec![target_first.version_id.clone()]
    );
    assert_eq!(
        preferred_head.copied_from_version_id.as_deref(),
        Some(source_first.version_id.as_str())
    );
    assert_eq!(
        preferred_head.copied_from_path.as_deref(),
        Some("docs/source.txt")
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    restore_version_overwrite_preserves_target_history_impl,
    restore_version_overwrite_preserves_target_history,
    restore_version_overwrite_preserves_target_history_turso
);

async fn load_cluster_replicas_returns_empty_when_file_missing_impl(backend: StorageTestBackend) {
    let (root, store) = backend.init_store("cluster-replicas-empty").await;

    let replicas = store.load_cluster_replicas().await.unwrap();
    assert!(replicas.is_empty());

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    load_cluster_replicas_returns_empty_when_file_missing_impl,
    load_cluster_replicas_returns_empty_when_file_missing,
    load_cluster_replicas_returns_empty_when_file_missing_turso
);

async fn load_cluster_nodes_returns_empty_when_file_missing_impl(backend: StorageTestBackend) {
    let (root, store) = backend.init_store("cluster-nodes-empty").await;

    let nodes = store.load_cluster_nodes().await.unwrap();
    assert!(nodes.is_empty());

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    load_cluster_nodes_returns_empty_when_file_missing_impl,
    load_cluster_nodes_returns_empty_when_file_missing,
    load_cluster_nodes_returns_empty_when_file_missing_turso
);

async fn explicit_version_id_is_idempotent_for_matching_manifest_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("explicit-version-id-idempotent").await;

    let first = store
        .put_object_versioned(
            "hello",
            Bytes::from_static(b"payload-a"),
            PutOptions {
                parent_version_ids: Vec::new(),
                state: VersionConsistencyState::Confirmed,
                inherit_preferred_parent: false,
                create_snapshot: false,
                explicit_version_id: Some("ver-fixed-1".to_string()),
            },
        )
        .await
        .unwrap();

    let second = store
        .put_object_versioned(
            "hello",
            Bytes::from_static(b"payload-a"),
            PutOptions {
                parent_version_ids: Vec::new(),
                state: VersionConsistencyState::Confirmed,
                inherit_preferred_parent: false,
                create_snapshot: false,
                explicit_version_id: Some("ver-fixed-1".to_string()),
            },
        )
        .await
        .unwrap();

    assert_eq!(first.version_id, "ver-fixed-1");
    assert_eq!(second.version_id, "ver-fixed-1");
    assert!(first.created_new_version);
    assert!(!second.created_new_version);

    let versions = store.list_versions("hello").await.unwrap().unwrap();
    assert_eq!(versions.versions.len(), 1);
    assert_eq!(versions.versions[0].version_id, "ver-fixed-1");

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    explicit_version_id_is_idempotent_for_matching_manifest_impl,
    explicit_version_id_is_idempotent_for_matching_manifest,
    explicit_version_id_is_idempotent_for_matching_manifest_turso
);

async fn unchanged_upload_reuses_preferred_head_version_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("unchanged-upload-reuses-version").await;

    let first = store
        .put_object_versioned(
            "hello",
            Bytes::from_static(b"payload-a"),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let second = store
        .put_object_versioned(
            "hello",
            Bytes::from_static(b"payload-a"),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    assert_eq!(first.version_id, second.version_id);
    assert!(first.created_new_version);
    assert!(!second.created_new_version);

    let versions = store.list_versions("hello").await.unwrap().unwrap();
    assert_eq!(versions.versions.len(), 1);

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    unchanged_upload_reuses_preferred_head_version_impl,
    unchanged_upload_reuses_preferred_head_version,
    unchanged_upload_reuses_preferred_head_version_turso
);

async fn persist_and_load_cluster_replicas_roundtrip_impl(backend: StorageTestBackend) {
    let (root, store) = backend.init_store("cluster-replicas-roundtrip").await;

    let mut replicas: HashMap<String, Vec<NodeId>> = HashMap::new();
    replicas.insert(
        "subject-a".to_string(),
        vec![NodeId::new_v4(), NodeId::new_v4()],
    );

    store.persist_cluster_replicas(&replicas).await.unwrap();
    let loaded = store.load_cluster_replicas().await.unwrap();

    assert_eq!(loaded.get("subject-a").map(Vec::len), Some(2));

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    persist_and_load_cluster_replicas_roundtrip_impl,
    persist_and_load_cluster_replicas_roundtrip,
    persist_and_load_cluster_replicas_roundtrip_turso
);

async fn persist_and_load_cluster_replica_views_roundtrip_impl(backend: StorageTestBackend) {
    let (root, store) = backend.init_store("cluster-replica-views-roundtrip").await;
    let node_id = NodeId::new_v4();
    let replicas = HashMap::from([
        ("subject-a".to_string(), vec![node_id]),
        ("subject-a@historical".to_string(), vec![node_id]),
    ]);
    let available = HashMap::from([("subject-a".to_string(), vec![node_id])]);

    store
        .persist_cluster_replica_views(&replicas, &available)
        .await
        .unwrap();

    let loaded = store.load_cluster_replica_views().await.unwrap();
    assert_eq!(loaded.replicas, replicas);
    assert_eq!(loaded.available, available);

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    persist_and_load_cluster_replica_views_roundtrip_impl,
    persist_and_load_cluster_replica_views_roundtrip,
    persist_and_load_cluster_replica_views_roundtrip_turso
);

async fn persist_cluster_replicas_rolls_back_on_duplicate_rows_impl(backend: StorageTestBackend) {
    let (root, store) = backend.init_store("cluster-replicas-rollback").await;
    let original = HashMap::from([("subject-original".to_string(), vec![NodeId::new_v4()])]);
    store.persist_cluster_replicas(&original).await.unwrap();

    let duplicate_node_id = NodeId::new_v4();
    let invalid = HashMap::from([(
        "subject-invalid".to_string(),
        vec![duplicate_node_id, duplicate_node_id],
    )]);
    store
        .persist_cluster_replicas(&invalid)
        .await
        .expect_err("duplicate replica rows should violate the primary key");

    assert_eq!(store.load_cluster_replicas().await.unwrap(), original);

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    persist_cluster_replicas_rolls_back_on_duplicate_rows_impl,
    persist_cluster_replicas_rolls_back_on_duplicate_rows,
    persist_cluster_replicas_rolls_back_on_duplicate_rows_turso
);

async fn persist_and_load_cluster_nodes_roundtrip_impl(backend: StorageTestBackend) {
    let (root, store) = backend.init_store("cluster-nodes-roundtrip").await;
    let remote_node_id = NodeId::new_v4();
    let nodes = vec![crate::cluster::NodeDescriptor {
        node_id: remote_node_id,
        hostname: None,
        software_version: None,
        reachability: crate::cluster::NodeReachability {
            public_api_url: Some("https://remote.example".to_string()),
            public_direct_urls: vec!["https://remote.example".to_string()],
            peer_api_url: Some("https://remote-internal.example".to_string()),
            peer_direct_urls: vec!["https://remote-internal.example".to_string()],
            peer_direct_candidates: vec![transport_sdk::ConnectionCandidate {
                kind: transport_sdk::CandidateKind::DirectHttps,
                endpoint: "https://remote-internal.example".to_string(),
                rtt_ms: None,
                transport_hints: None,
            }],
            relay_required: true,
        },
        capabilities: crate::cluster::NodeCapabilities {
            public_api: true,
            peer_api: true,
            relay_tunnel: true,
        },
        labels: HashMap::from([("dc".to_string(), "edge-a".to_string())]),
        capacity_bytes: 100,
        free_bytes: 40,
        storage_stats: None,
        last_heartbeat_unix: 123,
        status: crate::cluster::NodeStatus::Offline,
    }];

    store.persist_cluster_nodes(&nodes).await.unwrap();
    let loaded = store.load_cluster_nodes().await.unwrap();

    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].node_id, remote_node_id);
    assert_eq!(loaded[0].public_api_url(), Some("https://remote.example"));
    assert_eq!(
        loaded[0].peer_api_url(),
        Some("https://remote-internal.example")
    );
    assert!(loaded[0].relay_required());
    assert!(loaded[0].relay_capable());

    let _ = fs::remove_dir_all(root).await;
}

async fn membership_ledger_is_append_only_atomic_and_restart_safe_impl(
    backend: StorageTestBackend,
) {
    use crate::membership::{MembershipRecord, NodeRetirement};
    let (root, store) = backend.init_store("membership-ledger").await;
    let cluster_id = uuid::Uuid::new_v4();
    let event = MembershipRecord::Retirement(NodeRetirement {
        schema_version: 1,
        retirement_id: uuid::Uuid::new_v4(),
        cluster_id,
        target_node_id: uuid::Uuid::new_v4(),
        initiated_by_node_id: uuid::Uuid::new_v4(),
        request_id: uuid::Uuid::new_v4(),
        hostname: None,
        quic_endpoint_ids: Vec::new(),
        actor: "admin".into(),
        reason: "Host destroyed".into(),
        created_at_unix: 10,
    });
    assert!(store.load_membership_records().await.unwrap().is_empty());
    store
        .persist_membership_records(std::slice::from_ref(&event))
        .await
        .unwrap();
    store
        .persist_membership_records(std::slice::from_ref(&event))
        .await
        .unwrap();
    let extra = MembershipRecord::Supports {
        cluster_id,
        node_id: uuid::Uuid::new_v4(),
        protocol_version: 1,
    };
    let mut conflict = event.clone();
    let MembershipRecord::Retirement(record) = &mut conflict else {
        unreachable!()
    };
    record.reason = "Changed payload".into();
    assert!(
        store
            .persist_membership_records(&[extra, conflict])
            .await
            .is_err()
    );
    assert_eq!(
        store.load_membership_records().await.unwrap(),
        vec![event.clone()]
    );
    // Stale topology persistence is independent from the append-only decisions.
    store.persist_cluster_nodes(&[]).await.unwrap();
    drop(store);
    let reopened = backend.open_store(root.clone()).await;
    assert_eq!(
        reopened.load_membership_records().await.unwrap(),
        vec![event]
    );
    drop(reopened);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    membership_ledger_is_append_only_atomic_and_restart_safe_impl,
    membership_ledger_is_append_only_atomic_and_restart_safe,
    membership_ledger_is_append_only_atomic_and_restart_safe_turso
);

run_on_all_metadata_backends!(
    persist_and_load_cluster_nodes_roundtrip_impl,
    persist_and_load_cluster_nodes_roundtrip,
    persist_and_load_cluster_nodes_roundtrip_turso
);

async fn client_credential_state_roundtrip_impl(backend: StorageTestBackend) {
    let (root, store) = backend.init_store("client-credential-roundtrip").await;

    let state = ClientCredentialState {
        pairing_authorizations: vec![PairingAuthorizationRecord {
            token_id: "tok-1".to_string(),
            pairing_secret_hash: "hash-1".to_string(),
            label: Some("laptop".to_string()),
            created_at_unix: 11,
            expires_at_unix: 22,
            used_at_unix: None,
            consumed_by_device_id: None,
        }],
        credentials: vec![ClientCredentialRecord {
            device_id: "dev-1".to_string(),
            label: Some("Pixel".to_string()),
            public_key_pem: None,
            public_key_fingerprint: None,
            issued_credential_pem: None,
            credential_fingerprint: None,
            created_at_unix: 33,
            revocation_reason: Some("retired".to_string()),
            revoked_by_actor: Some("qa-operator".to_string()),
            revoked_by_source_node: Some("node-admin".to_string()),
            revoked_at_unix: Some(44),
        }],
        bootstrap_claims: vec![ClientBootstrapClaimRecord {
            claim_id: "claim-1".to_string(),
            claim_secret_hash: "claim-hash-1".to_string(),
            label: Some("tablet".to_string()),
            target_node_id: NodeId::new_v4(),
            rendezvous_urls: vec!["https://rendezvous.example/".to_string()],
            created_at_unix: 55,
            expires_at_unix: 66,
            used_at_unix: Some(60),
            consumed_by_device_id: Some("dev-1".to_string()),
        }],
    };

    store.persist_client_credential_state(&state).await.unwrap();
    let loaded = store.load_client_credential_state().await.unwrap();

    assert_eq!(loaded.pairing_authorizations.len(), 1);
    assert_eq!(loaded.pairing_authorizations[0].token_id, "tok-1");
    assert_eq!(
        loaded.pairing_authorizations[0].label.as_deref(),
        Some("laptop")
    );
    assert_eq!(loaded.credentials.len(), 1);
    assert_eq!(loaded.credentials[0].device_id, "dev-1");
    assert_eq!(loaded.credentials[0].label.as_deref(), Some("Pixel"));
    assert_eq!(
        loaded.credentials[0].revocation_reason.as_deref(),
        Some("retired")
    );
    assert_eq!(
        loaded.credentials[0].revoked_by_actor.as_deref(),
        Some("qa-operator")
    );
    assert_eq!(
        loaded.credentials[0].revoked_by_source_node.as_deref(),
        Some("node-admin")
    );
    assert_eq!(loaded.credentials[0].revoked_at_unix, Some(44));
    assert_eq!(loaded.bootstrap_claims.len(), 1);
    assert_eq!(loaded.bootstrap_claims[0].claim_id, "claim-1");
    assert_eq!(
        loaded.bootstrap_claims[0].rendezvous_urls,
        vec!["https://rendezvous.example/"]
    );
    assert_eq!(
        loaded.bootstrap_claims[0].consumed_by_device_id.as_deref(),
        Some("dev-1")
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    client_credential_state_roundtrip_impl,
    client_credential_state_roundtrip,
    client_credential_state_roundtrip_turso
);

async fn ensure_media_cache_generates_thumbnail_and_dimensions_for_png_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("media-cache-png").await;

    let put = store
        .put_object_versioned(
            "photos/cat.png",
            Bytes::from(sample_png_bytes()),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let metadata = store
        .ensure_media_cache(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(metadata.status, MediaCacheStatus::Ready);
    assert_eq!(metadata.media_type.as_deref(), Some("image"));
    assert_eq!(metadata.mime_type.as_deref(), Some("image/png"));
    assert_eq!(metadata.width, Some(4));
    assert_eq!(metadata.height, Some(3));
    assert!(metadata.thumbnail.is_some());

    let thumb = metadata.thumbnail.as_ref().unwrap();
    let thumb_path = store.media_thumbnail_path(&metadata.content_fingerprint, &thumb.profile);
    assert!(fs::try_exists(&thumb_path).await.unwrap());

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    ensure_media_cache_generates_thumbnail_and_dimensions_for_png_impl,
    ensure_media_cache_generates_thumbnail_and_dimensions_for_png,
    ensure_media_cache_generates_thumbnail_and_dimensions_for_png_turso
);

async fn ensure_media_cache_generates_thumbnail_and_dimensions_for_heic_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("media-cache-heic").await;

    let put = store
        .put_object_versioned(
            "photos/iphone.heic",
            Bytes::from(sample_heic_bytes()),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let metadata = store
        .ensure_media_cache(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(metadata.status, MediaCacheStatus::Ready);
    assert_eq!(metadata.media_type.as_deref(), Some("image"));
    assert_eq!(metadata.mime_type.as_deref(), Some("image/heic"));
    assert_eq!((metadata.width, metadata.height), (Some(100), Some(50)));
    assert_eq!(metadata.orientation, Some(6));
    let thumbnail = metadata.thumbnail.as_ref().expect("expected thumbnail");
    assert_eq!((thumbnail.width, thumbnail.height), (128, 256));
    let thumbnail_path =
        store.media_thumbnail_path(&metadata.content_fingerprint, &thumbnail.profile);
    assert!(fs::try_exists(thumbnail_path).await.unwrap());

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    ensure_media_cache_generates_thumbnail_and_dimensions_for_heic_impl,
    ensure_media_cache_generates_thumbnail_and_dimensions_for_heic,
    ensure_media_cache_generates_thumbnail_and_dimensions_for_heic_turso
);

async fn ensure_mobile_viewer_thumbnail_profile_can_be_generated_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("media-cache-mobile-viewer-jpeg").await;

    let put = store
        .put_object_versioned(
            "photos/portrait.jpg",
            Bytes::from(sample_oriented_jpeg_bytes(6)),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let metadata = store
        .ensure_media_metadata(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();
    let worker = store.media_cache_worker();
    let payload = worker
        .ensure_image_thumbnail_profile_payload(
            &put.manifest_hash,
            crate::storage::mobile_viewer_thumbnail_profile(),
        )
        .await
        .unwrap()
        .expect("expected mobile viewer thumbnail payload");

    let thumb_path = store.media_thumbnail_path(
        &metadata.content_fingerprint,
        crate::storage::mobile_viewer_thumbnail_profile().name,
    );
    assert!(fs::try_exists(&thumb_path).await.unwrap());
    assert_eq!(fs::read(&thumb_path).await.unwrap(), payload);

    let rendered = image::load_from_memory(&payload).unwrap().to_rgb8();
    assert_eq!(rendered.dimensions(), (1152, 1536));

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    ensure_mobile_viewer_thumbnail_profile_can_be_generated_impl,
    ensure_mobile_viewer_thumbnail_profile_can_be_generated,
    ensure_mobile_viewer_thumbnail_profile_can_be_generated_turso
);

async fn ensure_media_cache_rotates_exif_oriented_jpeg_thumbnail_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("media-cache-oriented-jpeg").await;

    let put = store
        .put_object_versioned(
            "photos/portrait.jpg",
            Bytes::from(sample_oriented_jpeg_bytes(6)),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let metadata = store
        .ensure_media_cache(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(metadata.status, MediaCacheStatus::Ready);
    assert_eq!(metadata.mime_type.as_deref(), Some("image/jpeg"));
    assert_eq!(metadata.width, Some(40));
    assert_eq!(metadata.height, Some(30));
    assert_eq!(metadata.orientation, Some(6));

    let thumb = metadata.thumbnail.as_ref().expect("expected thumbnail");
    assert_eq!((thumb.width, thumb.height), (192, 256));

    let thumb_path = store.media_thumbnail_path(&metadata.content_fingerprint, &thumb.profile);
    let rendered = image::load_from_memory(&fs::read(&thumb_path).await.unwrap())
        .unwrap()
        .to_rgb8();
    assert_eq!(rendered.dimensions(), (192, 256));
    assert_dominant_color(rendered.get_pixel(0, 0), [0, 0, 255]);
    assert_dominant_color(rendered.get_pixel(191, 0), [255, 0, 0]);
    assert_dominant_color(rendered.get_pixel(0, 255), [255, 255, 0]);
    assert_dominant_color(rendered.get_pixel(191, 255), [0, 255, 0]);

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    ensure_media_cache_rotates_exif_oriented_jpeg_thumbnail_impl,
    ensure_media_cache_rotates_exif_oriented_jpeg_thumbnail,
    ensure_media_cache_rotates_exif_oriented_jpeg_thumbnail_turso
);

async fn ensure_media_metadata_persists_without_thumbnail_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("media-metadata-only").await;

    let put = store
        .put_object_versioned(
            "photos/portrait.jpg",
            Bytes::from(sample_oriented_jpeg_bytes(6)),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let metadata = store
        .ensure_media_metadata(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(metadata.status, MediaCacheStatus::Ready);
    assert_eq!(metadata.media_type.as_deref(), Some("image"));
    assert_eq!(metadata.orientation, Some(6));
    assert!(metadata.thumbnail.is_none());

    let lookup = store
        .lookup_media_cache(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();
    let cached = lookup.metadata.expect("expected cached metadata");
    assert!(cached.thumbnail.is_none());

    let full = store
        .ensure_media_cache(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();
    assert!(full.thumbnail.is_some());

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    ensure_media_metadata_persists_without_thumbnail_impl,
    ensure_media_metadata_persists_without_thumbnail,
    ensure_media_metadata_persists_without_thumbnail_turso
);

async fn ensure_media_metadata_extracts_standard_photo_properties_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("media-photo-properties").await;

    let put = store
        .put_object_versioned(
            "photos/camera.jpg",
            Bytes::from(sample_media_jpeg_with_photo_metadata_bytes()),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let metadata = store
        .ensure_media_metadata(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();
    let photo = metadata.photo.expect("expected EXIF photo metadata");

    assert_eq!(photo.camera_manufacturer.as_deref(), Some("Contoso"));
    assert_eq!(photo.camera_model.as_deref(), Some("Camera One"));
    assert_eq!(photo.lens_manufacturer.as_deref(), Some("LensCo"));
    assert_eq!(photo.lens_model.as_deref(), Some("Prime 35"));
    assert_eq!(photo.iso_speed, Some(200));
    assert_eq!(photo.exposure_time_seconds, Some(1.0 / 125.0));
    assert_eq!(photo.f_number, Some(2.8));
    assert_eq!(photo.focal_length_mm, Some(35.0));
    assert_eq!(photo.flash, Some(1));
    assert_eq!(photo.white_balance, Some(1));

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    ensure_media_metadata_extracts_standard_photo_properties_impl,
    ensure_media_metadata_extracts_standard_photo_properties,
    ensure_media_metadata_extracts_standard_photo_properties_turso
);

async fn ensure_media_cache_rejects_thumbnail_builds_that_exceed_image_limits_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("media-cache-image-limits").await;
    store.set_media_cache_image_limits_for_test(3, 1_000, 1024 * 1024);

    let put = store
        .put_object_versioned(
            "photos/oversized-thumb.png",
            Bytes::from(sample_png_bytes()),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let metadata_only = store
        .ensure_media_metadata(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(metadata_only.status, MediaCacheStatus::Ready);
    assert_eq!(metadata_only.width, Some(4));
    assert_eq!(metadata_only.height, Some(3));
    assert!(metadata_only.thumbnail.is_none());

    let full = store
        .ensure_media_cache(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(full.status, MediaCacheStatus::Unsupported);
    assert_eq!(full.media_type.as_deref(), Some("image"));
    assert_eq!(full.mime_type.as_deref(), Some("image/png"));
    assert_eq!(full.width, Some(4));
    assert_eq!(full.height, Some(3));
    assert!(full.thumbnail.is_none());
    assert!(
        full.error
            .as_deref()
            .unwrap_or_default()
            .contains("dimensions 4x3 exceed limit 3px")
    );

    let thumb_path = store.media_thumbnail_path(&full.content_fingerprint, "grid");
    assert!(!fs::try_exists(&thumb_path).await.unwrap());

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    ensure_media_cache_rejects_thumbnail_builds_that_exceed_image_limits_impl,
    ensure_media_cache_rejects_thumbnail_builds_that_exceed_image_limits,
    ensure_media_cache_rejects_thumbnail_builds_that_exceed_image_limits_turso
);

#[cfg(unix)]
async fn ensure_media_cache_generates_thumbnail_for_mp4_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("media-cache-mp4").await;
    let tools_dir = root.join("test-video-tools");
    let (ffprobe_path, ffmpeg_path, poster_bytes) = install_fake_video_tools(&tools_dir);
    store.set_media_tool_paths_for_test(ffprobe_path, ffmpeg_path);

    let put = store
        .put_object_versioned(
            "movies/clip.mp4",
            Bytes::from(sample_large_chunked_payload()),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let metadata = store
        .ensure_media_cache(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(metadata.status, MediaCacheStatus::Ready);
    assert_eq!(metadata.media_type.as_deref(), Some("video"));
    assert_eq!(metadata.mime_type.as_deref(), Some("video/mp4"));
    assert_eq!(metadata.width, Some(1920));
    assert_eq!(metadata.height, Some(1080));
    assert_eq!(metadata.taken_at_unix, None);
    assert_eq!(metadata.taken_at_timezone_known, None);
    assert_eq!(metadata.date_encoded_unix, Some(1_709_528_767));
    assert_eq!(metadata.date_encoded_timezone_known, Some(true));
    assert_eq!(metadata.duration_millis, Some(42_125));
    assert_eq!(metadata.frame_rate_millihertz, Some(29_970));
    assert_eq!(metadata.total_bitrate_bps, Some(4_500_000));
    assert_eq!(metadata.codec_name.as_deref(), Some("h264"));
    assert_eq!(metadata.codec_fourcc.as_deref(), Some("avc1"));

    let thumb = metadata.thumbnail.as_ref().expect("expected thumbnail");
    assert_eq!((thumb.width, thumb.height), (256, 144));
    let thumb_path = store.media_thumbnail_path(&metadata.content_fingerprint, &thumb.profile);
    let written = fs::read(&thumb_path).await.unwrap();
    assert_eq!(written, poster_bytes);

    let _ = fs::remove_dir_all(root).await;
}

#[cfg(unix)]
run_on_all_metadata_backends!(
    ensure_media_cache_generates_thumbnail_for_mp4_impl,
    ensure_media_cache_generates_thumbnail_for_mp4,
    ensure_media_cache_generates_thumbnail_for_mp4_turso
);

#[cfg(unix)]
async fn ensure_video_thumbnail_failures_preserve_metadata_and_error_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("media-metadata-video-preserve").await;
    let tools_dir = root.join("test-video-tools");
    let (ffprobe_path, _, _) = install_fake_video_tools(&tools_dir);
    store.set_media_tool_paths_for_test(ffprobe_path, root.join("missing-ffmpeg"));

    let put = store
        .put_object_versioned(
            "movies/clip.mp4",
            Bytes::from(sample_large_chunked_payload()),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let metadata = store
        .ensure_media_metadata(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(metadata.status, MediaCacheStatus::Ready);
    assert!(metadata.thumbnail.is_none());

    let full = store
        .ensure_media_cache(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(full.status, MediaCacheStatus::Failed);
    assert_eq!(full.media_type.as_deref(), Some("video"));
    assert_eq!(full.mime_type.as_deref(), Some("video/mp4"));
    assert_eq!(full.width, Some(1920));
    assert_eq!(full.height, Some(1080));
    assert!(full.thumbnail.is_none());
    assert!(
        full.error
            .as_deref()
            .unwrap_or_default()
            .contains("failed to spawn ffmpeg")
    );

    let _ = fs::remove_dir_all(root).await;
}

#[cfg(unix)]
run_on_all_metadata_backends!(
    ensure_video_thumbnail_failures_preserve_metadata_and_error_impl,
    ensure_video_thumbnail_failures_preserve_metadata_and_error,
    ensure_video_thumbnail_failures_preserve_metadata_and_error_turso
);

async fn ensure_media_metadata_marks_missing_local_chunks_incomplete_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("media-cache-incomplete").await;

    let put = store
        .put_object_versioned(
            "photos/incomplete.png",
            Bytes::from(sample_png_bytes()),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let manifest = store
        .load_manifest_by_hash(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();
    let first_chunk = manifest
        .chunks
        .first()
        .cloned()
        .expect("expected at least one chunk for media cache test");
    fs::remove_file(store.chunk_path_for_test(&first_chunk.hash))
        .await
        .unwrap();

    let metadata = store
        .ensure_media_metadata(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(metadata.status, MediaCacheStatus::Incomplete);
    assert!(metadata.thumbnail.is_none());
    assert!(
        metadata
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("incomplete locally")
    );

    let retry_after = metadata
        .retry_after_unix
        .expect("incomplete media cache should set a retry timestamp");
    assert_eq!(
        retry_after,
        metadata.generated_at_unix + MEDIA_CACHE_INCOMPLETE_RETRY_SECS
    );
    assert!(!media_cache_retry_due(
        &metadata,
        retry_after.saturating_sub(1)
    ));
    assert!(media_cache_retry_due(&metadata, retry_after));

    let cached = store
        .lookup_media_cache(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap()
        .metadata
        .expect("expected cached incomplete metadata");
    assert_eq!(cached.status, MediaCacheStatus::Incomplete);
    assert_eq!(cached.retry_after_unix, Some(retry_after));

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    ensure_media_metadata_marks_missing_local_chunks_incomplete_impl,
    ensure_media_metadata_marks_missing_local_chunks_incomplete,
    ensure_media_metadata_marks_missing_local_chunks_incomplete_turso
);

async fn clear_media_cache_removes_metadata_and_thumbnails_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("media-cache-clear").await;

    let put = store
        .put_object_versioned(
            "photos/portrait.jpg",
            Bytes::from(sample_oriented_jpeg_bytes(6)),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let metadata = store
        .ensure_media_cache(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();
    let thumb = metadata.thumbnail.as_ref().expect("expected thumbnail");
    let thumb_path = store.media_thumbnail_path(&metadata.content_fingerprint, &thumb.profile);
    assert!(fs::try_exists(&thumb_path).await.unwrap());

    let orphan_dir = root
        .join("state")
        .join("media_cache")
        .join("thumbnails")
        .join("orphan");
    fs::create_dir_all(&orphan_dir).await.unwrap();
    let orphan_path = orphan_dir.join("stale.jpg");
    fs::write(&orphan_path, sample_video_thumbnail_bytes())
        .await
        .unwrap();

    let report = store.clear_media_cache().await.unwrap();
    assert_eq!(report.deleted_metadata_records, 1);
    assert_eq!(report.deleted_thumbnail_files, 2);
    assert!(report.deleted_thumbnail_bytes > 0);

    let lookup = store
        .lookup_media_cache(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();
    assert!(lookup.metadata.is_none());
    assert!(!fs::try_exists(&thumb_path).await.unwrap());
    assert!(!fs::try_exists(&orphan_path).await.unwrap());

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    clear_media_cache_removes_metadata_and_thumbnails_impl,
    clear_media_cache_removes_metadata_and_thumbnails,
    clear_media_cache_removes_metadata_and_thumbnails_turso
);

async fn ensure_media_cache_rebuilds_stale_schema_records_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("media-cache-schema-refresh").await;

    let put = store
        .put_object_versioned(
            "photos/portrait.jpg",
            Bytes::from(sample_oriented_jpeg_bytes(6)),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let metadata = store
        .ensure_media_cache(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();
    let mut stale = metadata.clone();
    stale.schema_version = MEDIA_CACHE_SCHEMA_VERSION.saturating_sub(1);
    let stale_thumb = stale.thumbnail.as_mut().expect("expected thumbnail");
    stale_thumb.width = 256;
    stale_thumb.height = 256;
    store.persist_media_cache_record(&stale).await.unwrap();

    let lookup = store
        .lookup_media_cache(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();
    assert!(lookup.metadata.is_none());

    let rebuilt = store
        .ensure_media_cache(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();
    let rebuilt_thumb = rebuilt.thumbnail.as_ref().expect("expected thumbnail");
    assert_eq!(rebuilt.schema_version, MEDIA_CACHE_SCHEMA_VERSION);
    assert_eq!((rebuilt_thumb.width, rebuilt_thumb.height), (192, 256));

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    ensure_media_cache_rebuilds_stale_schema_records_impl,
    ensure_media_cache_rebuilds_stale_schema_records,
    ensure_media_cache_rebuilds_stale_schema_records_turso
);

async fn lookup_media_cache_deletes_invalid_metadata_records_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("media-cache-invalid-row-cleanup").await;

    let put = store
        .put_object_versioned(
            "photos/portrait.jpg",
            Bytes::from(sample_oriented_jpeg_bytes(6)),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let metadata = store
        .ensure_media_cache(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();

    let invalid_payload = serde_json::to_vec_pretty(&serde_json::json!({
        "schema_version": MEDIA_CACHE_SCHEMA_VERSION,
        "content_fingerprint": metadata.content_fingerprint,
        "source_manifest_hash": metadata.source_manifest_hash,
        "status": "ready",
        "media_type": "image",
        "mime_type": "image/jpeg",
        "width": metadata.width,
        "height": metadata.height,
        "orientation": metadata.orientation,
        "taken_at_unix": metadata.taken_at_unix,
        "gps": {
            "latitude": serde_json::Value::Null,
            "longitude": serde_json::Value::Null,
        },
        "thumbnail": serde_json::Value::Null,
        "source_size_bytes": metadata.source_size_bytes,
        "generated_at_unix": metadata.generated_at_unix,
        "error": metadata.error,
    }))
    .unwrap();
    persist_raw_media_cache_record(
        backend,
        &store.metadata_db_path,
        &metadata.content_fingerprint,
        &invalid_payload,
    )
    .await;

    let lookup = store
        .lookup_media_cache(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();
    assert!(lookup.metadata.is_none());
    assert!(
        !store
            .metadata_store
            .has_media_cache_record(&metadata.content_fingerprint)
            .await
            .unwrap()
    );

    let rebuilt = store
        .ensure_media_cache(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rebuilt.content_fingerprint, metadata.content_fingerprint);
    assert!(rebuilt.gps.is_none());

    let lookup = store
        .lookup_media_cache(&put.manifest_hash)
        .await
        .unwrap()
        .unwrap();
    assert!(lookup.metadata.is_some());

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    lookup_media_cache_deletes_invalid_metadata_records_impl,
    lookup_media_cache_deletes_invalid_metadata_records,
    lookup_media_cache_deletes_invalid_metadata_records_turso
);

async fn lookup_media_cache_many_preserves_valid_entries_and_cleans_invalid_rows_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend
        .init_store("media-cache-batch-invalid-row-cleanup")
        .await;

    let first_put = store
        .put_object_versioned(
            "photos/first.jpg",
            Bytes::from(sample_oriented_jpeg_bytes(6)),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    let second_put = store
        .put_object_versioned(
            "photos/second.jpg",
            Bytes::from(sample_media_jpeg_bytes()),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let first_metadata = store
        .ensure_media_cache(&first_put.manifest_hash)
        .await
        .unwrap()
        .expect("expected first media metadata");
    let second_metadata = store
        .ensure_media_cache(&second_put.manifest_hash)
        .await
        .unwrap()
        .expect("expected second media metadata");

    let invalid_payload = serde_json::to_vec_pretty(&serde_json::json!({
        "schema_version": MEDIA_CACHE_SCHEMA_VERSION,
        "content_fingerprint": first_metadata.content_fingerprint,
        "source_manifest_hash": first_metadata.source_manifest_hash,
        "status": "ready",
        "media_type": "image",
        "mime_type": "image/jpeg",
        "width": first_metadata.width,
        "height": first_metadata.height,
        "orientation": first_metadata.orientation,
        "taken_at_unix": first_metadata.taken_at_unix,
        "gps": {
            "latitude": serde_json::Value::Null,
            "longitude": serde_json::Value::Null,
        },
        "thumbnail": serde_json::Value::Null,
        "source_size_bytes": first_metadata.source_size_bytes,
        "generated_at_unix": first_metadata.generated_at_unix,
        "error": first_metadata.error,
    }))
    .unwrap();
    persist_raw_media_cache_record(
        backend,
        &store.metadata_db_path,
        &first_metadata.content_fingerprint,
        &invalid_payload,
    )
    .await;

    let inspector = store.store_index_inspector().await.unwrap();
    let lookups = inspector
        .lookup_media_cache_many_by_content_fingerprint(&[
            first_metadata.content_fingerprint.clone(),
            second_metadata.content_fingerprint.clone(),
            first_metadata.content_fingerprint.clone(),
            "   ".to_string(),
        ])
        .await
        .unwrap();

    assert_eq!(lookups.len(), 2);
    assert!(
        lookups
            .get(&first_metadata.content_fingerprint)
            .expect("expected invalid lookup entry")
            .metadata
            .is_none()
    );
    assert!(
        lookups
            .get(&second_metadata.content_fingerprint)
            .expect("expected valid lookup entry")
            .metadata
            .is_some()
    );
    assert!(
        !store
            .metadata_store
            .has_media_cache_record(&first_metadata.content_fingerprint)
            .await
            .unwrap()
    );
    assert!(
        store
            .metadata_store
            .has_media_cache_record(&second_metadata.content_fingerprint)
            .await
            .unwrap()
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    lookup_media_cache_many_preserves_valid_entries_and_cleans_invalid_rows_impl,
    lookup_media_cache_many_preserves_valid_entries_and_cleans_invalid_rows,
    lookup_media_cache_many_preserves_valid_entries_and_cleans_invalid_rows_turso
);

async fn ensure_media_metadata_refreshes_gps_after_overwrite_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("media-cache-overwrite-gps").await;

    let initial_put = store
        .put_object_versioned(
            "photos/gps-overwrite.jpg",
            Bytes::from(sample_media_jpeg_bytes()),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    let initial_metadata = store
        .ensure_media_metadata(&initial_put.manifest_hash)
        .await
        .unwrap()
        .expect("expected initial media metadata");
    assert!(initial_metadata.gps.is_none());

    let updated_put = store
        .put_object_versioned(
            "photos/gps-overwrite.jpg",
            Bytes::from(sample_media_jpeg_with_gps_bytes()),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    assert_ne!(initial_put.manifest_hash, updated_put.manifest_hash);

    let updated_metadata = store
        .ensure_media_metadata(&updated_put.manifest_hash)
        .await
        .unwrap()
        .expect("expected updated media metadata");
    assert_ne!(
        initial_metadata.content_fingerprint,
        updated_metadata.content_fingerprint
    );

    let gps = updated_metadata
        .gps
        .expect("expected GPS metadata after overwrite");
    assert!(updated_metadata.has_embedded_gps_properties);
    assert!((gps.latitude - 37.808_333_333_333_33).abs() < 0.000_001);
    assert!((gps.longitude - (-122.404_166_666_666_67)).abs() < 0.000_001);

    let lookup = store
        .lookup_media_cache(&updated_put.manifest_hash)
        .await
        .unwrap()
        .expect("expected media cache lookup after overwrite");
    let lookup_metadata = lookup
        .metadata
        .expect("expected cached media metadata after overwrite");
    let lookup_gps = lookup_metadata
        .gps
        .expect("expected cached GPS metadata after overwrite");
    assert!((lookup_gps.latitude - gps.latitude).abs() < 0.000_001);
    assert!((lookup_gps.longitude - gps.longitude).abs() < 0.000_001);

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    ensure_media_metadata_refreshes_gps_after_overwrite_impl,
    ensure_media_metadata_refreshes_gps_after_overwrite,
    ensure_media_metadata_refreshes_gps_after_overwrite_turso
);

async fn ensure_media_metadata_marks_unparseable_gps_as_present_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("media-cache-unparseable-gps").await;
    let put = store
        .put_object_versioned(
            "photos/unparseable-gps.jpg",
            Bytes::from(sample_media_jpeg_with_unparseable_gps_bytes()),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let metadata = store
        .ensure_media_metadata(&put.manifest_hash)
        .await
        .unwrap()
        .expect("expected media metadata");
    assert_eq!(metadata.status, MediaCacheStatus::Ready);
    assert!(metadata.gps.is_none());
    assert!(metadata.has_embedded_gps_properties);

    let lookup = store
        .lookup_media_cache(&put.manifest_hash)
        .await
        .unwrap()
        .expect("expected media cache lookup");
    assert!(
        lookup
            .metadata
            .expect("expected cached media metadata")
            .has_embedded_gps_properties
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    ensure_media_metadata_marks_unparseable_gps_as_present_impl,
    ensure_media_metadata_marks_unparseable_gps_as_present,
    ensure_media_metadata_marks_unparseable_gps_as_present_turso
);

async fn content_fingerprint_is_stable_across_distinct_keys_with_same_bytes_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("media-cache-fingerprint").await;
    let payload = sample_png_bytes();

    let first = store
        .put_object_versioned(
            "photos/a.png",
            Bytes::from(payload.clone()),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let second = store
        .put_object_versioned(
            "archive/b.png",
            Bytes::from(payload),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let first_lookup = store
        .lookup_media_cache(&first.manifest_hash)
        .await
        .unwrap()
        .unwrap();
    let second_lookup = store
        .lookup_media_cache(&second.manifest_hash)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(
        first_lookup.content_fingerprint,
        second_lookup.content_fingerprint
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    content_fingerprint_is_stable_across_distinct_keys_with_same_bytes_impl,
    content_fingerprint_is_stable_across_distinct_keys_with_same_bytes,
    content_fingerprint_is_stable_across_distinct_keys_with_same_bytes_turso
);

async fn metadata_roundtrips_current_state_version_indexes_and_snapshots_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("metadata-roundtrip").await;

    store
        .put_object_versioned(
            "docs/hello.txt",
            Bytes::from_static(b"v1"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .put_object_versioned(
            "docs/hello.txt",
            Bytes::from_static(b"v2"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let snapshots_before = store.list_snapshots().await.unwrap();
    assert!(snapshots_before.len() >= 2);

    let before = store
        .list_versions("docs/hello.txt")
        .await
        .unwrap()
        .expect("expected version history");
    assert_eq!(before.versions.len(), 2);

    drop(store);

    let reopened = backend.open_store(root.clone()).await;
    assert_eq!(reopened.object_count().await.unwrap(), 1);
    assert_eq!(
        reopened.current_keys().await.unwrap(),
        vec!["docs/hello.txt".to_string()]
    );

    let payload = reopened
        .get_object("docs/hello.txt", None, None, ObjectReadMode::Preferred)
        .await
        .unwrap();
    assert_eq!(payload.as_ref(), b"v2");

    let after = reopened
        .list_versions("docs/hello.txt")
        .await
        .unwrap()
        .expect("expected version history after reopen");
    assert_eq!(after.object_id, before.object_id);
    assert_eq!(after.versions.len(), 2);
    assert_eq!(
        reopened.list_snapshots().await.unwrap().len(),
        snapshots_before.len()
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    metadata_roundtrips_current_state_version_indexes_and_snapshots_impl,
    metadata_roundtrips_current_state_version_indexes_and_snapshots,
    metadata_roundtrips_current_state_version_indexes_and_snapshots_turso
);

async fn current_objects_cache_stays_bounded_while_lookups_stay_correct_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("current-objects-cache-bound").await;
    store.set_current_objects_cache_capacity_for_test(2);

    let keys: Vec<String> = (0..5).map(|i| format!("docs/file-{i}.txt")).collect();
    for key in &keys {
        store
            .put_object_versioned(key, Bytes::from_static(b"payload"), PutOptions::default())
            .await
            .unwrap();
    }

    // The cache can only hold 2 entries, so most of these lookups must fall back
    // to sqlite rather than being served from the resident cache.
    for key in &keys {
        assert!(
            store.object_id_for_key(key).await.unwrap().is_some(),
            "expected {key} to resolve even though it was evicted from the bounded cache"
        );
    }

    assert_eq!(store.object_count().await.unwrap(), keys.len());
    let mut current_keys = store.current_keys().await.unwrap();
    current_keys.sort();
    let mut expected_keys = keys.clone();
    expected_keys.sort();
    assert_eq!(current_keys, expected_keys);

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    current_objects_cache_stays_bounded_while_lookups_stay_correct_impl,
    current_objects_cache_stays_bounded_while_lookups_stay_correct,
    current_objects_cache_stays_bounded_while_lookups_stay_correct_turso
);

async fn metadata_roundtrips_media_cache_metadata_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("metadata-media-cache").await;

    let put = store
        .put_object_versioned(
            "photos/cat.png",
            Bytes::from(sample_png_bytes()),
            PutOptions {
                create_snapshot: false,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let generated = store
        .ensure_media_cache(&put.manifest_hash)
        .await
        .unwrap()
        .expect("expected media metadata");
    assert_eq!(generated.status, MediaCacheStatus::Ready);

    drop(store);

    let reopened = backend.open_store(root.clone()).await;
    let lookup = reopened
        .lookup_media_cache(&put.manifest_hash)
        .await
        .unwrap()
        .expect("expected cached media lookup after reopen");

    assert_eq!(lookup.content_fingerprint, generated.content_fingerprint);
    let metadata = lookup.metadata.expect("expected metadata payload");
    assert_eq!(metadata.status, MediaCacheStatus::Ready);
    assert_eq!(metadata.width, Some(4));
    assert_eq!(metadata.height, Some(3));
    assert!(metadata.thumbnail.is_some());

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    metadata_roundtrips_media_cache_metadata_impl,
    metadata_roundtrips_media_cache_metadata,
    metadata_roundtrips_media_cache_metadata_turso
);

async fn storage_stats_collect_and_persist_latest_snapshot_metrics_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("storage-stats").await;
    let payload = sample_png_bytes();

    let first_put = store
        .put_object_versioned(
            "photos/a.png",
            Bytes::from(payload.clone()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .put_object_versioned(
            "photos/b.png",
            Bytes::from(payload.clone()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .ensure_media_cache(&first_put.manifest_hash)
        .await
        .unwrap()
        .expect("expected media cache metadata");

    let sample = store.collect_storage_stats_sample().await.unwrap();
    assert!(sample.latest_snapshot_id.is_some());
    assert_eq!(sample.latest_snapshot_object_count, 2);
    assert_eq!(
        sample.latest_snapshot_logical_bytes,
        (payload.len() * 2) as u64
    );
    assert_eq!(
        sample.latest_snapshot_unique_chunk_bytes,
        payload.len() as u64
    );
    assert!(sample.chunk_store_bytes >= payload.len() as u64);
    assert!(sample.manifest_store_bytes > 0);
    assert!(sample.metadata_db_bytes > 0);
    assert!(sample.media_cache_bytes > 0);

    store.persist_storage_stats_sample(&sample).await.unwrap();

    let current = store
        .load_current_storage_stats()
        .await
        .unwrap()
        .expect("expected current storage stats");
    assert_eq!(current.latest_snapshot_id, sample.latest_snapshot_id);
    assert_eq!(
        current.latest_snapshot_unique_chunk_bytes,
        sample.latest_snapshot_unique_chunk_bytes
    );

    let history = store
        .list_storage_stats_history(Some(8), None)
        .await
        .unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].collected_at_unix, sample.collected_at_unix);
    assert_eq!(
        history[0].latest_snapshot_logical_bytes,
        sample.latest_snapshot_logical_bytes
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    storage_stats_collect_and_persist_latest_snapshot_metrics_impl,
    storage_stats_collect_and_persist_latest_snapshot_metrics,
    storage_stats_collect_and_persist_latest_snapshot_metrics_turso
);

async fn metadata_db_logical_distribution_reports_table_content_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("metadata-db-logical-distribution").await;
    let payload = Bytes::from_static(b"metadata-db-distribution-payload");

    store
        .put_object_versioned("docs/readme.txt", payload.clone(), PutOptions::default())
        .await
        .unwrap();
    store
        .append_admin_audit_event(&AdminAuditEvent {
            event_id: "audit-1".to_string(),
            action: "metadata-db-distribution-check".to_string(),
            actor: Some("tester".to_string()),
            source_node: Some("node-alpha".to_string()),
            authorized: true,
            dry_run: false,
            approved: true,
            outcome: "success".to_string(),
            details_json: "{\"source\":\"storage-tests\"}".to_string(),
            created_at_unix: 1_700_000_000,
        })
        .await
        .unwrap();

    let sample = store.collect_storage_stats_sample().await.unwrap();
    store.persist_storage_stats_sample(&sample).await.unwrap();

    let distribution = store.load_metadata_db_logical_distribution().await.unwrap();
    assert_eq!(
        distribution.backend,
        match backend {
            StorageTestBackend::Sqlite => MetadataBackendKind::Sqlite,
            #[cfg(feature = "turso-metadata")]
            StorageTestBackend::Turso => MetadataBackendKind::Turso,
        }
    );
    assert!(distribution.generated_at_unix > 0);
    assert!(distribution.total_row_count > 0);
    assert!(distribution.total_tracked_value_bytes > 0);

    let current_objects = distribution
        .tables
        .iter()
        .find(|table| table.table == "current_objects")
        .expect("missing current_objects breakdown");
    assert!(current_objects.row_count > 0);
    assert!(current_objects.tracked_value_bytes > 0);
    assert!(
        current_objects
            .tracked_columns
            .iter()
            .any(|column| column == "key")
    );

    let gallery_objects = distribution
        .tables
        .iter()
        .find(|table| table.table == "gallery_objects")
        .expect("missing gallery_objects breakdown");
    assert!(gallery_objects.row_count > 0);
    assert!(gallery_objects.tracked_value_bytes > 0);

    let gallery_changes = distribution
        .tables
        .iter()
        .find(|table| table.table == "gallery_changes")
        .expect("missing gallery_changes breakdown");
    assert!(gallery_changes.row_count > 0);
    assert!(gallery_changes.tracked_value_bytes > 0);

    let version_indexes = distribution
        .tables
        .iter()
        .find(|table| table.table == "version_indexes")
        .expect("missing version_indexes breakdown");
    assert!(version_indexes.row_count > 0);
    assert!(version_indexes.tracked_value_bytes > 0);

    let version_index_heads = distribution
        .tables
        .iter()
        .find(|table| table.table == "version_index_heads")
        .expect("missing version_index_heads breakdown");
    assert!(version_index_heads.row_count > 0);
    assert!(version_index_heads.tracked_value_bytes > 0);

    let snapshots = distribution
        .tables
        .iter()
        .find(|table| table.table == "snapshots")
        .expect("missing snapshots breakdown");
    assert!(snapshots.row_count > 0);
    assert!(snapshots.tracked_value_bytes > 0);

    let storage_stats_history = distribution
        .tables
        .iter()
        .find(|table| table.table == "storage_stats_history")
        .expect("missing storage_stats_history breakdown");
    assert_eq!(storage_stats_history.row_count, 1);
    assert!(storage_stats_history.tracked_value_bytes > 0);

    let admin_audit_events = distribution
        .tables
        .iter()
        .find(|table| table.table == "admin_audit_events")
        .expect("missing admin_audit_events breakdown");
    assert_eq!(admin_audit_events.row_count, 1);
    assert!(admin_audit_events.tracked_value_bytes > 0);

    assert!(
        distribution
            .tables
            .iter()
            .any(|table| table.average_tracked_value_bytes.is_some())
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    metadata_db_logical_distribution_reports_table_content_impl,
    metadata_db_logical_distribution_reports_table_content,
    metadata_db_logical_distribution_reports_table_content_turso
);

async fn chunk_store_bytes_state_tracks_ingest_and_cleanup_impl(backend: StorageTestBackend) {
    let (root, store) = backend.init_store("chunk-store-state").await;
    let payload = Bytes::from_static(b"orphaned-chunk-payload");

    let (_, stored) = store.ingest_chunk_auto(&payload).await.unwrap();
    assert!(stored);
    assert_eq!(
        store.current_chunk_store_bytes(None).await.unwrap(),
        payload.len() as u64
    );

    let (_, stored_again) = store.ingest_chunk_auto(&payload).await.unwrap();
    assert!(!stored_again);
    assert_eq!(
        store.current_chunk_store_bytes(None).await.unwrap(),
        payload.len() as u64
    );

    let report = store.cleanup_unreferenced(0, false).await.unwrap();
    assert!(report.deleted_chunks >= 1);
    assert_eq!(store.current_chunk_store_bytes(None).await.unwrap(), 0);

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    chunk_store_bytes_state_tracks_ingest_and_cleanup_impl,
    chunk_store_bytes_state_tracks_ingest_and_cleanup,
    chunk_store_bytes_state_tracks_ingest_and_cleanup_turso
);

async fn metadata_only_cached_chunks_are_evicted_by_cleanup_impl(backend: StorageTestBackend) {
    let (source_root, mut source) = backend
        .init_store("metadata-only-cached-chunks-source")
        .await;
    let (target_root, mut target) = backend
        .init_store("metadata-only-cached-chunks-target")
        .await;

    source
        .put_object_versioned(
            "docs/cached-range.bin",
            Bytes::from(sample_large_chunked_payload()),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let bundle = source
        .export_metadata_bundle("docs/cached-range.bin", None, ObjectReadMode::Preferred)
        .await
        .unwrap()
        .unwrap();
    target.import_metadata_bundle(&bundle).await.unwrap();

    let manifest =
        serde_json::from_slice::<ObjectManifest>(&bundle.manifests[0].manifest_bytes).unwrap();
    let first_chunk = manifest.chunks.first().cloned().unwrap();
    let first_chunk_payload = source
        .read_chunk_payload(&first_chunk.hash)
        .await
        .unwrap()
        .unwrap();
    target
        .ingest_chunk(&first_chunk.hash, first_chunk_payload.as_ref())
        .await
        .unwrap();
    target
        .note_cached_chunk_fetch(
            &first_chunk.hash,
            first_chunk.size_bytes,
            Some("source-node"),
        )
        .await
        .unwrap();

    assert_eq!(
        target
            .list_cached_chunk_records_for_test()
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        target
            .list_locally_owned_manifests_for_test()
            .await
            .unwrap()
            .is_empty()
    );

    // A cache-only integrity repair must pin its bytes without promoting them
    // out of cache tracking. Once the task finishes, ordinary cache eviction
    // may reclaim both the file and its record.
    let reference = target
        .retained_content()
        .await
        .unwrap()
        .reference_for_subject("docs/cached-range.bin")
        .unwrap()
        .clone();
    let mut task = content_recovery::ContentRepairTask::new(reference, false);
    task.chunks.push(ReplicationChunkInfo {
        hash: first_chunk.hash.clone(),
        size_bytes: first_chunk.size_bytes,
    });
    target.persist_content_repair_task(&task).await.unwrap();

    let pinned_report = target.cleanup_unreferenced(0, false).await.unwrap();
    assert_eq!(pinned_report.deleted_cached_chunks, 0);
    assert_eq!(
        target
            .list_cached_chunk_records_for_test()
            .await
            .unwrap()
            .len(),
        1,
        "a repair pin must preserve cache tracking until ownership changes"
    );
    let first_chunk_path = target.chunk_path_for_test(&first_chunk.hash);
    assert!(fs::try_exists(&first_chunk_path).await.unwrap());
    target
        .discard_content_repair_task(&task.reference.manifest_hash)
        .await
        .unwrap();

    let report = target.cleanup_unreferenced(0, false).await.unwrap();
    assert_eq!(report.deleted_cached_chunks, 1);
    assert!(report.deleted_cached_chunk_records >= 1);
    assert!(
        target
            .list_cached_chunk_records_for_test()
            .await
            .unwrap()
            .is_empty()
    );

    assert!(!fs::try_exists(&first_chunk_path).await.unwrap());

    let metadata_subjects = target.list_metadata_subjects().await.unwrap();
    assert!(metadata_subjects.contains(&"docs/cached-range.bin".to_string()));

    let replica_subjects = target.list_replication_subjects().await.unwrap();
    assert!(!replica_subjects.contains(&"docs/cached-range.bin".to_string()));

    let _ = fs::remove_dir_all(source_root).await;
    let _ = fs::remove_dir_all(target_root).await;
}

run_on_all_metadata_backends!(
    metadata_only_cached_chunks_are_evicted_by_cleanup_impl,
    metadata_only_cached_chunks_are_evicted_by_cleanup,
    metadata_only_cached_chunks_are_evicted_by_cleanup_turso
);

async fn metadata_import_advances_local_snapshot_state_impl(backend: StorageTestBackend) {
    let (source_root, mut source) = backend.init_store("metadata-import-snapshot-source").await;
    let (target_root, mut target) = backend.init_store("metadata-import-snapshot-target").await;

    let payload = sample_large_chunked_payload();
    source
        .put_object_versioned(
            "docs/replicated.bin",
            Bytes::from(payload.clone()),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let bundle = source
        .export_metadata_bundle("docs/replicated.bin", None, ObjectReadMode::Preferred)
        .await
        .unwrap()
        .unwrap();

    assert!(target.list_snapshots().await.unwrap().is_empty());

    let changed = target.import_metadata_bundle(&bundle).await.unwrap();
    assert!(changed);

    let snapshots = target.list_snapshots().await.unwrap();
    assert_eq!(snapshots.len(), 1);

    let sample = target.collect_storage_stats_sample().await.unwrap();
    assert_eq!(sample.latest_snapshot_object_count, 1);
    assert_eq!(sample.latest_snapshot_logical_bytes, payload.len() as u64);
    assert_eq!(
        sample.latest_snapshot_unique_chunk_bytes,
        payload.len() as u64
    );

    let changed_again = target.import_metadata_bundle(&bundle).await.unwrap();
    assert!(!changed_again);
    assert_eq!(target.list_snapshots().await.unwrap().len(), 1);

    let _ = fs::remove_dir_all(source_root).await;
    let _ = fs::remove_dir_all(target_root).await;
}

run_on_all_metadata_backends!(
    metadata_import_advances_local_snapshot_state_impl,
    metadata_import_advances_local_snapshot_state,
    metadata_import_advances_local_snapshot_state_turso
);

async fn put_object_from_chunks_rejects_corrupt_chunk_payload_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("put-object-from-corrupt-chunks").await;

    let payload = sample_large_chunked_payload();
    let mut chunk_refs = Vec::new();
    for chunk in payload.chunks(CHUNK_SIZE) {
        let hash = hash_hex(chunk);
        store.ingest_chunk(&hash, chunk).await.unwrap();
        chunk_refs.push(UploadChunkRef {
            hash,
            size_bytes: chunk.len(),
        });
    }

    let corrupt_chunk = chunk_refs
        .first()
        .cloned()
        .expect("sample payload should produce at least one chunk");
    let corrupt_path = store.chunk_path_for_test(&corrupt_chunk.hash);
    let mut corrupt_payload = fs::read(&corrupt_path).await.unwrap();
    corrupt_payload[0] ^= 0xff;
    fs::write(&corrupt_path, &corrupt_payload).await.unwrap();

    let err = store
        .put_object_from_chunks(
            "docs/uploaded.bin",
            payload.len(),
            &chunk_refs,
            PutOptions::default(),
        )
        .await
        .unwrap_err();

    assert!(
        err.to_string().contains("upload chunk hash mismatch hash="),
        "unexpected error: {err:?}"
    );
    assert!(
        store
            .list_versions("docs/uploaded.bin")
            .await
            .unwrap()
            .is_none()
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    put_object_from_chunks_rejects_corrupt_chunk_payload_impl,
    put_object_from_chunks_rejects_corrupt_chunk_payload,
    put_object_from_chunks_rejects_corrupt_chunk_payload_turso
);

async fn data_scrub_only_requires_assigned_or_owned_chunks_impl(backend: StorageTestBackend) {
    let (source_root, mut source) = backend
        .init_store("scrub-metadata-only-incomplete-source")
        .await;
    let (target_root, mut target) = backend
        .init_store("scrub-metadata-only-incomplete-target")
        .await;

    source
        .put_object_versioned(
            "docs/incomplete-replica.bin",
            Bytes::from(sample_large_chunked_payload()),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let bundle = source
        .export_metadata_bundle(
            "docs/incomplete-replica.bin",
            None,
            ObjectReadMode::Preferred,
        )
        .await
        .unwrap()
        .unwrap();
    target.import_metadata_bundle(&bundle).await.unwrap();

    assert!(
        target
            .list_locally_owned_manifests_for_test()
            .await
            .unwrap()
            .is_empty()
    );

    let report = target.run_data_scrub().await.unwrap();
    assert_eq!(
        report.issue_count, 0,
        "unassigned cache misses are expected"
    );
    assert!(report.chunks_not_required_locally > 0);
    let required = bundle
        .manifests
        .iter()
        .map(|m| m.manifest_hash.clone())
        .collect();
    let assigned = target
        .data_scrubber()
        .await
        .unwrap()
        .with_required_manifests(required)
        .run_with_repair_manifests()
        .await
        .unwrap();
    assert!(
        assigned
            .report
            .issues
            .iter()
            .any(|issue| issue.kind == super::DataScrubIssueKind::ChunkMissing)
    );
    assert!(
        !assigned.repair_manifest_hashes.is_empty(),
        "an assigned but never hydrated replica must be repaired"
    );

    let _ = fs::remove_dir_all(source_root).await;
    let _ = fs::remove_dir_all(target_root).await;
}

run_on_all_metadata_backends!(
    data_scrub_only_requires_assigned_or_owned_chunks_impl,
    data_scrub_only_requires_assigned_or_owned_chunks,
    data_scrub_only_requires_assigned_or_owned_chunks_turso
);

async fn data_scrub_ignores_unassigned_missing_and_unreadable_manifests_impl(
    backend: StorageTestBackend,
) {
    let (source_root, mut source) = backend
        .init_store("scrub-metadata-only-manifest-source")
        .await;
    source
        .put_object_versioned(
            "docs/missing-manifest-replica.bin",
            Bytes::from(sample_large_chunked_payload()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let bundle = source
        .export_metadata_bundle(
            "docs/missing-manifest-replica.bin",
            None,
            ObjectReadMode::Preferred,
        )
        .await
        .unwrap()
        .unwrap();
    let required = bundle
        .manifests
        .iter()
        .map(|manifest| manifest.manifest_hash.clone())
        .collect::<HashSet<_>>();
    let manifest_hash = bundle.manifests[0].manifest_hash.clone();

    for (suffix, expected_kind) in [
        ("missing", DataScrubIssueKind::ManifestMissing),
        ("unreadable", DataScrubIssueKind::ManifestUnreadable),
    ] {
        let (target_root, mut target) = backend
            .init_store(&format!("scrub-metadata-only-manifest-{suffix}"))
            .await;
        target.import_metadata_bundle(&bundle).await.unwrap();
        let manifest_path = target.manifest_path_for_test(&manifest_hash);
        fs::remove_file(&manifest_path).await.unwrap();
        if expected_kind == DataScrubIssueKind::ManifestUnreadable {
            fs::create_dir(&manifest_path).await.unwrap();
        }

        let unassigned = target.run_data_scrub().await.unwrap();
        assert_eq!(
            unassigned.issue_count, 0,
            "unassigned {suffix} manifests must not degrade the local scrub"
        );
        assert_eq!(
            unassigned.manifests_not_required_locally, 1,
            "the skipped {suffix} manifest must remain observable"
        );

        let assigned = target
            .data_scrubber()
            .await
            .unwrap()
            .with_required_manifests(required.clone())
            .run_with_repair_manifests()
            .await
            .unwrap();
        assert!(
            assigned
                .report
                .issues
                .iter()
                .any(|issue| issue.kind == expected_kind),
            "an assigned {suffix} manifest must be reported: {assigned:?}"
        );
        assert!(
            !assigned.repair_manifest_hashes.is_empty(),
            "an assigned {suffix} manifest must queue repair"
        );

        let _ = fs::remove_dir_all(target_root).await;
    }

    let _ = fs::remove_dir_all(source_root).await;
}

run_on_all_metadata_backends!(
    data_scrub_ignores_unassigned_missing_and_unreadable_manifests_impl,
    data_scrub_ignores_unassigned_missing_and_unreadable_manifests,
    data_scrub_ignores_unassigned_missing_and_unreadable_manifests_turso
);

async fn content_repair_source_change_caps_backoff_at_rate_limit_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend
        .init_store("content-repair-source-change-minimum-retry")
        .await;
    for key in [
        "docs/retry-interval-eligible.bin",
        "docs/retry-interval-recent.bin",
    ] {
        store
            .put_object_versioned(
                key,
                Bytes::from_static(b"retry grace payload"),
                PutOptions::default(),
            )
            .await
            .unwrap();
    }
    let retained = store.retained_content().await.unwrap();
    let now = 1_000;
    let mut eligible = content_recovery::ContentRepairTask::new(
        retained
            .reference_for_subject("docs/retry-interval-eligible.bin")
            .unwrap()
            .clone(),
        true,
    );
    eligible.next_attempt_unix = now + 3_600;
    eligible.last_attempt_unix = now - CONTENT_REPAIR_SOURCE_CHANGE_MIN_RETRY_INTERVAL_SECS;
    eligible.source_fingerprint = "old-source-view".to_string();
    let mut recent = content_recovery::ContentRepairTask::new(
        retained
            .reference_for_subject("docs/retry-interval-recent.bin")
            .unwrap()
            .clone(),
        true,
    );
    recent.next_attempt_unix = now + 3_600;
    recent.last_attempt_unix = eligible.last_attempt_unix + 1;
    recent.source_fingerprint = "old-source-view".to_string();
    store.persist_content_repair_task(&eligible).await.unwrap();
    store.persist_content_repair_task(&recent).await.unwrap();

    assert_eq!(
        store
            .due_content_repair_task_hashes(now, "new-source-view", 8)
            .await
            .unwrap(),
        vec![eligible.reference.manifest_hash],
        "a source change must cap backoff at, but not bypass, its rate-limit interval"
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    content_repair_source_change_caps_backoff_at_rate_limit_impl,
    content_repair_source_change_caps_backoff_at_rate_limit,
    content_repair_source_change_caps_backoff_at_rate_limit_turso
);

async fn importing_replica_manifest_marks_manifest_owned_and_clears_cached_records_impl(
    backend: StorageTestBackend,
) {
    let (source_root, mut source) = backend.init_store("replica-manifest-owned-source").await;
    let (target_root, mut target) = backend.init_store("replica-manifest-owned-target").await;

    source
        .put_object_versioned(
            "docs/owned.bin",
            Bytes::from_static(b"owned-manifest-payload"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let metadata_bundle = source
        .export_metadata_bundle("docs/owned.bin", None, ObjectReadMode::Preferred)
        .await
        .unwrap()
        .unwrap();
    target
        .import_metadata_bundle(&metadata_bundle)
        .await
        .unwrap();

    let replication_bundle = source
        .export_replication_bundle("docs/owned.bin", None, ObjectReadMode::Preferred)
        .await
        .unwrap()
        .unwrap();
    for chunk in &replication_bundle.manifest.chunks {
        let payload = source
            .read_chunk_payload(&chunk.hash)
            .await
            .unwrap()
            .unwrap();
        target
            .ingest_chunk(&chunk.hash, payload.as_ref())
            .await
            .unwrap();
        target
            .note_cached_chunk_fetch(&chunk.hash, chunk.size_bytes, Some("source-node"))
            .await
            .unwrap();
    }
    assert_eq!(
        target
            .list_cached_chunk_records_for_test()
            .await
            .unwrap()
            .len(),
        replication_bundle.manifest.chunks.len()
    );

    target
        .import_replica_manifest(
            &replication_bundle.key,
            replication_bundle.version_id.as_deref(),
            &replication_bundle.parent_version_ids,
            replication_bundle.state.clone(),
            &replication_bundle.manifest_hash,
            &replication_bundle.manifest_bytes,
        )
        .await
        .unwrap();

    let owned_manifests = target
        .list_locally_owned_manifests_for_test()
        .await
        .unwrap();
    assert!(owned_manifests.contains(&replication_bundle.manifest_hash));
    assert!(
        target
            .list_cached_chunk_records_for_test()
            .await
            .unwrap()
            .is_empty()
    );

    let _ = fs::remove_dir_all(source_root).await;
    let _ = fs::remove_dir_all(target_root).await;
}

run_on_all_metadata_backends!(
    importing_replica_manifest_marks_manifest_owned_and_clears_cached_records_impl,
    importing_replica_manifest_marks_manifest_owned_and_clears_cached_records,
    importing_replica_manifest_marks_manifest_owned_and_clears_cached_records_turso
);

async fn locally_owned_manifest_delete_roundtrip_impl(backend: StorageTestBackend) {
    let (root, store) = backend.init_store("locally-owned-manifest-delete").await;
    let manifest_hash = "locally-owned-manifest";
    store
        .metadata_store
        .mark_manifest_locally_owned(manifest_hash, 123)
        .await
        .unwrap();
    assert_eq!(
        store
            .metadata_store
            .list_locally_owned_manifests()
            .await
            .unwrap(),
        vec![manifest_hash.to_string()]
    );

    store
        .metadata_store
        .delete_locally_owned_manifest(manifest_hash)
        .await
        .unwrap();
    assert!(
        store
            .metadata_store
            .list_locally_owned_manifests()
            .await
            .unwrap()
            .is_empty()
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    locally_owned_manifest_delete_roundtrip_impl,
    locally_owned_manifest_delete_roundtrip,
    locally_owned_manifest_delete_roundtrip_turso
);

async fn store_index_uses_persisted_manifest_summary_when_manifest_file_is_missing_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("store-index-manifest-summary").await;

    let payload = Bytes::from_static(b"summary-backed-manifest-payload");
    let expected_size_bytes = payload.len() as u64;
    let put = store
        .put_object_versioned("docs/summary.txt", payload, PutOptions::default())
        .await
        .unwrap();

    let manifest = store
        .load_manifest_by_hash(&put.manifest_hash)
        .await
        .unwrap()
        .expect("manifest should exist after put");
    let expected_content_fingerprint = content_fingerprint_from_manifest(&manifest);

    let persisted_summaries = store
        .metadata_store
        .load_manifest_summaries(std::slice::from_ref(&put.manifest_hash))
        .await
        .unwrap();
    let persisted_summary = persisted_summaries
        .get(&put.manifest_hash)
        .expect("manifest summary should persist during put");
    assert_eq!(persisted_summary.total_size_bytes, expected_size_bytes);
    assert_eq!(
        persisted_summary.content_fingerprint,
        expected_content_fingerprint
    );

    fs::remove_file(store.manifest_path_for_test(&put.manifest_hash))
        .await
        .unwrap();

    let object_hashes = [("docs/summary.txt".to_string(), put.manifest_hash.clone())]
        .into_iter()
        .collect::<std::collections::HashMap<_, _>>();
    let (sizes, content_fingerprints) = store
        .store_index_inspector()
        .await
        .unwrap()
        .object_sizes_and_content_fingerprints_by_key(&object_hashes)
        .await
        .unwrap();

    assert_eq!(sizes.get("docs/summary.txt"), Some(&expected_size_bytes));
    assert_eq!(
        content_fingerprints.get("docs/summary.txt"),
        Some(&expected_content_fingerprint)
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    store_index_uses_persisted_manifest_summary_when_manifest_file_is_missing_impl,
    store_index_uses_persisted_manifest_summary_when_manifest_file_is_missing,
    store_index_uses_persisted_manifest_summary_when_manifest_file_is_missing_turso
);

async fn storage_stats_history_prune_drops_older_samples_impl(backend: StorageTestBackend) {
    let (root, store) = backend.init_store("storage-stats-prune").await;

    let older = StorageStatsSample {
        collected_at_unix: 1_000,
        latest_snapshot_id: Some("snap-old".to_string()),
        latest_snapshot_created_at_unix: Some(990),
        latest_snapshot_object_count: 1,
        chunk_store_bytes: 10,
        manifest_store_bytes: 20,
        metadata_db_bytes: 30,
        media_cache_bytes: 40,
        latest_snapshot_logical_bytes: 50,
        latest_snapshot_unique_chunk_bytes: 60,
        storage_paths: Vec::new(),
    };
    let newer = StorageStatsSample {
        collected_at_unix: 2_000,
        latest_snapshot_id: Some("snap-new".to_string()),
        latest_snapshot_created_at_unix: Some(1_990),
        latest_snapshot_object_count: 2,
        chunk_store_bytes: 11,
        manifest_store_bytes: 21,
        metadata_db_bytes: 31,
        media_cache_bytes: 41,
        latest_snapshot_logical_bytes: 51,
        latest_snapshot_unique_chunk_bytes: 61,
        storage_paths: Vec::new(),
    };

    store.persist_storage_stats_sample(&older).await.unwrap();
    store.persist_storage_stats_sample(&newer).await.unwrap();
    store
        .prune_storage_stats_history_before(1_500)
        .await
        .unwrap();

    let history = store
        .list_storage_stats_history(Some(8), None)
        .await
        .unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].collected_at_unix, newer.collected_at_unix);
    assert_eq!(
        history[0].latest_snapshot_unique_chunk_bytes,
        newer.latest_snapshot_unique_chunk_bytes
    );

    let current = store
        .load_current_storage_stats()
        .await
        .unwrap()
        .expect("expected current sample to remain available");
    assert_eq!(current.collected_at_unix, newer.collected_at_unix);

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    storage_stats_history_prune_drops_older_samples_impl,
    storage_stats_history_prune_drops_older_samples,
    storage_stats_history_prune_drops_older_samples_turso
);

async fn storage_stats_history_since_filters_samples_impl(backend: StorageTestBackend) {
    let (root, store) = backend.init_store("storage-stats-since").await;

    let oldest = StorageStatsSample {
        collected_at_unix: 1_000,
        latest_snapshot_id: Some("snap-oldest".to_string()),
        latest_snapshot_created_at_unix: Some(990),
        latest_snapshot_object_count: 1,
        chunk_store_bytes: 10,
        manifest_store_bytes: 20,
        metadata_db_bytes: 30,
        media_cache_bytes: 40,
        latest_snapshot_logical_bytes: 50,
        latest_snapshot_unique_chunk_bytes: 60,
        storage_paths: Vec::new(),
    };
    let middle = StorageStatsSample {
        collected_at_unix: 2_000,
        latest_snapshot_id: Some("snap-middle".to_string()),
        latest_snapshot_created_at_unix: Some(1_990),
        latest_snapshot_object_count: 2,
        chunk_store_bytes: 11,
        manifest_store_bytes: 21,
        metadata_db_bytes: 31,
        media_cache_bytes: 41,
        latest_snapshot_logical_bytes: 51,
        latest_snapshot_unique_chunk_bytes: 61,
        storage_paths: Vec::new(),
    };
    let newest = StorageStatsSample {
        collected_at_unix: 3_000,
        latest_snapshot_id: Some("snap-newest".to_string()),
        latest_snapshot_created_at_unix: Some(2_990),
        latest_snapshot_object_count: 3,
        chunk_store_bytes: 12,
        manifest_store_bytes: 22,
        metadata_db_bytes: 32,
        media_cache_bytes: 42,
        latest_snapshot_logical_bytes: 52,
        latest_snapshot_unique_chunk_bytes: 62,
        storage_paths: Vec::new(),
    };

    store.persist_storage_stats_sample(&oldest).await.unwrap();
    store.persist_storage_stats_sample(&middle).await.unwrap();
    store.persist_storage_stats_sample(&newest).await.unwrap();

    let history = store
        .list_storage_stats_history(None, Some(1_500))
        .await
        .unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].collected_at_unix, newest.collected_at_unix);
    assert_eq!(history[1].collected_at_unix, middle.collected_at_unix);

    let limited_history = store
        .list_storage_stats_history(Some(1), Some(1_500))
        .await
        .unwrap();
    assert_eq!(limited_history.len(), 1);
    assert_eq!(
        limited_history[0].collected_at_unix,
        newest.collected_at_unix
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    storage_stats_history_since_filters_samples_impl,
    storage_stats_history_since_filters_samples,
    storage_stats_history_since_filters_samples_turso
);

async fn repair_run_history_roundtrip_and_prune_impl(backend: StorageTestBackend) {
    let (root, store) = backend.init_store("repair-run-history-roundtrip").await;

    let older = super::super::RepairRunRecord {
        run_id: "repair-run-older".to_string(),
        reporting_node_id: NodeId::nil(),
        scope: super::super::replication::ReplicationRepairScope::Local,
        trigger: super::super::RepairRunTrigger::ManualRequest,
        status: super::super::RepairRunStatus::Completed,
        started_at_unix: 900,
        finished_at_unix: 1_000,
        duration_ms: 100,
        plan_summary: super::super::RepairPlanSummary {
            generated_at_unix: 900,
            under_replicated: 1,
            over_replicated: 0,
            cleanup_deferred_items: 0,
            cleanup_deferred_extra_nodes: 0,
            item_count: 1,
        },
        summary: Some(super::super::RepairRunSummary {
            attempted_transfers: 1,
            successful_transfers: 1,
            failed_transfers: 0,
            skipped_items: 0,
            skipped_backoff: 0,
            skipped_max_retries: 0,
            skipped_detail_count: 0,
            last_error: None,
            nodes_contacted: None,
            failed_nodes: None,
        }),
        report: Some(serde_json::json!({ "status": "older" })),
    };
    let newer = super::super::RepairRunRecord {
        run_id: "repair-run-newer".to_string(),
        reporting_node_id: NodeId::nil(),
        scope: super::super::replication::ReplicationRepairScope::Cluster,
        trigger: super::super::RepairRunTrigger::BackgroundAudit,
        status: super::super::RepairRunStatus::Completed,
        started_at_unix: 1_900,
        finished_at_unix: 2_000,
        duration_ms: 200,
        plan_summary: super::super::RepairPlanSummary {
            generated_at_unix: 1_900,
            under_replicated: 2,
            over_replicated: 1,
            cleanup_deferred_items: 1,
            cleanup_deferred_extra_nodes: 2,
            item_count: 3,
        },
        summary: Some(super::super::RepairRunSummary {
            attempted_transfers: 3,
            successful_transfers: 2,
            failed_transfers: 1,
            skipped_items: 4,
            skipped_backoff: 1,
            skipped_max_retries: 1,
            skipped_detail_count: 4,
            last_error: Some("latest error".to_string()),
            nodes_contacted: Some(2),
            failed_nodes: Some(1),
        }),
        report: Some(serde_json::json!({ "status": "newer" })),
    };

    store
        .persist_repair_run_record_for_test(&older)
        .await
        .unwrap();
    store
        .persist_repair_run_record_for_test(&newer)
        .await
        .unwrap();

    let history = store.list_repair_run_history(Some(8), None).await.unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].run_id, newer.run_id);
    assert_eq!(history[1].run_id, older.run_id);

    let filtered = store
        .list_repair_run_history(None, Some(1_500))
        .await
        .unwrap();
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].run_id, newer.run_id);

    store
        .prune_repair_run_history_before_for_test(1_500)
        .await
        .unwrap();

    let remaining = store.list_repair_run_history(Some(8), None).await.unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].run_id, newer.run_id);
    assert_eq!(
        remaining[0]
            .summary
            .as_ref()
            .and_then(|summary| summary.failed_nodes),
        Some(1)
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    repair_run_history_roundtrip_and_prune_impl,
    repair_run_history_roundtrip_and_prune,
    repair_run_history_roundtrip_and_prune_turso
);

async fn manual_repair_action_history_roundtrip_and_prune_impl(backend: StorageTestBackend) {
    let (root, store) = backend
        .init_store("manual-repair-action-history-roundtrip")
        .await;

    let older = super::super::ManualRepairActionRunRecord {
        run_id: "manual-repair-run-older".to_string(),
        action_id: super::super::LEGACY_RENAME_LOGICAL_PATHS_REPAIR_ACTION_ID.to_string(),
        dry_run: true,
        status: super::super::ManualRepairActionRunStatus::Completed,
        started_at_unix: 900,
        finished_at_unix: 1_000,
        duration_ms: 100,
        changed: false,
        summary: "older manual repair dry run".to_string(),
        report: Some(serde_json::json!({ "status": "older" })),
        last_error: None,
    };
    let newer = super::super::ManualRepairActionRunRecord {
        run_id: "manual-repair-run-newer".to_string(),
        action_id: super::super::COMPACT_SNAPSHOT_HISTORY_REPAIR_ACTION_ID.to_string(),
        dry_run: false,
        status: super::super::ManualRepairActionRunStatus::Failed,
        started_at_unix: 1_900,
        finished_at_unix: 2_000,
        duration_ms: 200,
        changed: false,
        summary: "manual repair action failed before completion".to_string(),
        report: None,
        last_error: Some("latest manual repair error".to_string()),
    };

    store
        .persist_manual_repair_action_run_record_for_test(&older)
        .await
        .unwrap();
    store
        .persist_manual_repair_action_run_record_for_test(&newer)
        .await
        .unwrap();

    let history = store
        .list_manual_repair_action_run_history(Some(8), None)
        .await
        .unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].run_id, newer.run_id);
    assert_eq!(history[1].run_id, older.run_id);

    let filtered = store
        .list_manual_repair_action_run_history(None, Some(1_500))
        .await
        .unwrap();
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].run_id, newer.run_id);

    store
        .prune_manual_repair_action_run_history_before_for_test(1_500)
        .await
        .unwrap();

    let remaining = store
        .list_manual_repair_action_run_history(Some(8), None)
        .await
        .unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].run_id, newer.run_id);
    assert_eq!(
        remaining[0].last_error.as_deref(),
        Some("latest manual repair error")
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    manual_repair_action_history_roundtrip_and_prune_impl,
    manual_repair_action_history_roundtrip_and_prune,
    manual_repair_action_history_roundtrip_and_prune_turso
);

async fn data_scrub_history_roundtrip_and_prune_impl(backend: StorageTestBackend) {
    let (root, store) = backend.init_store("data-scrub-history-roundtrip").await;

    let older = super::super::DataScrubRunRecord {
        run_id: "scrub-run-older".to_string(),
        reporting_node_id: NodeId::nil(),
        trigger: super::super::DataScrubRunTrigger::ManualRequest,
        status: super::super::DataScrubRunStatus::IssuesDetected,
        started_at_unix: 900,
        finished_at_unix: 1_000,
        duration_ms: 100,
        summary: super::DataScrubReport {
            chunks_not_required_locally: 0,
            manifests_not_required_locally: 0,
            current_keys_scanned: 1,
            version_indexes_scanned: 1,
            version_records_scanned: 1,
            manifests_scanned: 1,
            chunks_scanned: 2,
            bytes_scanned: 256,
            issue_count: 1,
            sampled_issue_count: 1,
            issue_sample_truncated: false,
            issues: vec![super::DataScrubIssue {
                kind: super::DataScrubIssueKind::ChunkMissing,
                key: Some("docs/a.bin".to_string()),
                object_id: Some("obj-a".to_string()),
                version_id: Some("ver-a".to_string()),
                manifest_hash: Some("manifest-a".to_string()),
                chunk_hash: Some("chunk-a".to_string()),
                detail: "chunk is missing".to_string(),
            }],
        },
        last_error: None,
    };
    let newer = super::super::DataScrubRunRecord {
        run_id: "scrub-run-newer".to_string(),
        reporting_node_id: NodeId::nil(),
        trigger: super::super::DataScrubRunTrigger::Scheduled,
        status: super::super::DataScrubRunStatus::Clean,
        started_at_unix: 1_900,
        finished_at_unix: 2_000,
        duration_ms: 200,
        summary: super::DataScrubReport {
            chunks_not_required_locally: 0,
            manifests_not_required_locally: 0,
            current_keys_scanned: 2,
            version_indexes_scanned: 2,
            version_records_scanned: 2,
            manifests_scanned: 2,
            chunks_scanned: 4,
            bytes_scanned: 4_096,
            issue_count: 0,
            sampled_issue_count: 0,
            issue_sample_truncated: false,
            issues: Vec::new(),
        },
        last_error: None,
    };

    store
        .persist_data_scrub_run_record_for_test(&older)
        .await
        .unwrap();
    store
        .persist_data_scrub_run_record_for_test(&newer)
        .await
        .unwrap();

    let history = store
        .list_data_scrub_run_history(Some(8), None)
        .await
        .unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].run_id, newer.run_id);
    assert_eq!(history[1].run_id, older.run_id);

    let filtered = store
        .list_data_scrub_run_history(None, Some(1_500))
        .await
        .unwrap();
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].run_id, newer.run_id);

    store
        .prune_data_scrub_run_history_before_for_test(1_500)
        .await
        .unwrap();

    let remaining = store
        .list_data_scrub_run_history(Some(8), None)
        .await
        .unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].run_id, newer.run_id);
    assert_eq!(remaining[0].summary.issue_count, 0);

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    data_scrub_history_roundtrip_and_prune_impl,
    data_scrub_history_roundtrip_and_prune,
    data_scrub_history_roundtrip_and_prune_turso
);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DataScrubCorruptionKind {
    ManifestMissing,
    ManifestUnreadable,
    ManifestInvalid,
    ManifestHashMismatch,
    ManifestKeyMismatch,
    ManifestSizeMismatch,
    ChunkMissing,
    ChunkUnreadable,
    ChunkSizeMismatch,
    ChunkHashMismatch,
}

impl DataScrubCorruptionKind {
    const ALL: [Self; 10] = [
        Self::ManifestMissing,
        Self::ManifestUnreadable,
        Self::ManifestInvalid,
        Self::ManifestHashMismatch,
        Self::ManifestKeyMismatch,
        Self::ManifestSizeMismatch,
        Self::ChunkMissing,
        Self::ChunkUnreadable,
        Self::ChunkSizeMismatch,
        Self::ChunkHashMismatch,
    ];

    fn slug(self) -> &'static str {
        match self {
            Self::ManifestMissing => "manifest-missing",
            Self::ManifestUnreadable => "manifest-unreadable",
            Self::ManifestInvalid => "manifest-invalid",
            Self::ManifestHashMismatch => "manifest-hash-mismatch",
            Self::ManifestKeyMismatch => "manifest-key-mismatch",
            Self::ManifestSizeMismatch => "manifest-size-mismatch",
            Self::ChunkMissing => "chunk-missing",
            Self::ChunkUnreadable => "chunk-unreadable",
            Self::ChunkSizeMismatch => "chunk-size-mismatch",
            Self::ChunkHashMismatch => "chunk-hash-mismatch",
        }
    }

    fn issue_kind(self) -> super::DataScrubIssueKind {
        match self {
            Self::ManifestMissing => super::DataScrubIssueKind::ManifestMissing,
            Self::ManifestUnreadable => super::DataScrubIssueKind::ManifestUnreadable,
            Self::ManifestInvalid => super::DataScrubIssueKind::ManifestInvalid,
            Self::ManifestHashMismatch => super::DataScrubIssueKind::ManifestHashMismatch,
            Self::ManifestKeyMismatch => super::DataScrubIssueKind::ManifestKeyMismatch,
            Self::ManifestSizeMismatch => super::DataScrubIssueKind::ManifestSizeMismatch,
            Self::ChunkMissing => super::DataScrubIssueKind::ChunkMissing,
            Self::ChunkUnreadable => super::DataScrubIssueKind::ChunkUnreadable,
            Self::ChunkSizeMismatch => super::DataScrubIssueKind::ChunkSizeMismatch,
            Self::ChunkHashMismatch => super::DataScrubIssueKind::ChunkHashMismatch,
        }
    }
}

async fn apply_data_scrub_corruption(
    store: &mut PersistentStore,
    key: &str,
    kind: DataScrubCorruptionKind,
) {
    let manifest_hash = store
        .resolve_manifest_hash_for_key(key, None, None, ObjectReadMode::Preferred)
        .await
        .unwrap();
    let manifest = store
        .load_manifest_by_hash(&manifest_hash)
        .await
        .unwrap()
        .unwrap();
    assert!(
        !manifest.chunks.is_empty(),
        "expected at least one chunk for scrub corruption test"
    );
    let first_chunk = manifest.chunks[0].clone();
    let manifest_path = store.manifest_path_for_test(&manifest_hash);
    let chunk_path = store.chunk_path_for_test(&first_chunk.hash);

    match kind {
        DataScrubCorruptionKind::ManifestMissing => {
            fs::remove_file(&manifest_path).await.unwrap();
        }
        DataScrubCorruptionKind::ManifestUnreadable => {
            fs::remove_file(&manifest_path).await.unwrap();
            fs::create_dir(&manifest_path).await.unwrap();
        }
        DataScrubCorruptionKind::ManifestInvalid => {
            store
                .replace_manifest_bytes_for_subject_for_test(key, None, br#"{not-valid-json"#)
                .await
                .unwrap();
        }
        DataScrubCorruptionKind::ManifestHashMismatch => {
            let mut payload = fs::read(&manifest_path).await.unwrap();
            payload.push(b'\n');
            fs::write(&manifest_path, payload).await.unwrap();
        }
        DataScrubCorruptionKind::ManifestKeyMismatch => {
            let mut mutated = manifest.clone();
            mutated.key = format!("mismatch/{key}");
            let payload = serde_json::to_vec(&mutated).unwrap();
            store
                .replace_manifest_bytes_for_subject_for_test(key, None, &payload)
                .await
                .unwrap();
        }
        DataScrubCorruptionKind::ManifestSizeMismatch => {
            let mut mutated = manifest.clone();
            mutated.total_size_bytes = mutated.total_size_bytes.saturating_add(7);
            let payload = serde_json::to_vec(&mutated).unwrap();
            store
                .replace_manifest_bytes_for_subject_for_test(key, None, &payload)
                .await
                .unwrap();
        }
        DataScrubCorruptionKind::ChunkMissing => {
            fs::remove_file(&chunk_path).await.unwrap();
        }
        DataScrubCorruptionKind::ChunkUnreadable => {
            fs::remove_file(&chunk_path).await.unwrap();
            fs::create_dir(&chunk_path).await.unwrap();
        }
        DataScrubCorruptionKind::ChunkSizeMismatch => {
            fs::write(
                &chunk_path,
                vec![0x5a; first_chunk.size_bytes.saturating_add(1)],
            )
            .await
            .unwrap();
        }
        DataScrubCorruptionKind::ChunkHashMismatch => {
            fs::write(&chunk_path, vec![0x5a; first_chunk.size_bytes])
                .await
                .unwrap();
        }
    }
}

async fn data_scrub_detects_each_corruption_kind_impl(backend: StorageTestBackend) {
    for kind in DataScrubCorruptionKind::ALL {
        let (root, mut store) = backend
            .init_store(&format!("data-scrub-detect-{}", kind.slug()))
            .await;
        let key = format!("docs/{}.bin", kind.slug());

        store
            .put_object_versioned(
                &key,
                Bytes::from(sample_large_chunked_payload()),
                PutOptions::default(),
            )
            .await
            .unwrap();

        apply_data_scrub_corruption(&mut store, &key, kind).await;

        let report = store.run_data_scrub().await.unwrap();
        assert!(
            report
                .issues
                .iter()
                .any(|issue| issue.kind == kind.issue_kind()),
            "expected scrub to detect {:?}, issues={:?}",
            kind,
            report.issues
        );

        if matches!(
            kind,
            DataScrubCorruptionKind::ManifestInvalid
                | DataScrubCorruptionKind::ManifestKeyMismatch
                | DataScrubCorruptionKind::ManifestSizeMismatch
        ) {
            assert!(
                !report
                    .issues
                    .iter()
                    .any(|issue| issue.kind == super::DataScrubIssueKind::ManifestHashMismatch),
                "fixture for {:?} should not depend on manifest hash mismatch, issues={:?}",
                kind,
                report.issues
            );
        }

        let _ = fs::remove_dir_all(root).await;
    }
}

run_on_all_metadata_backends!(
    data_scrub_detects_each_corruption_kind_impl,
    data_scrub_detects_each_corruption_kind,
    data_scrub_detects_each_corruption_kind_turso
);

async fn data_scrub_detects_missing_and_corrupt_chunks_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("data-scrub-detects-issues").await;
    let payload = sample_large_chunked_payload();

    store
        .put_object_versioned("docs/demo.bin", Bytes::from(payload), PutOptions::default())
        .await
        .unwrap();

    let manifest_hash = store
        .resolve_manifest_hash_for_key("docs/demo.bin", None, None, ObjectReadMode::Preferred)
        .await
        .unwrap();
    let manifest = store
        .load_manifest_by_hash(&manifest_hash)
        .await
        .unwrap()
        .unwrap();
    assert!(manifest.chunks.len() >= 3);

    let corrupt_chunk = &manifest.chunks[0];
    let missing_chunk = &manifest.chunks[1];
    let corrupt_path = store.chunk_path_for_test(&corrupt_chunk.hash);
    let missing_path = store.chunk_path_for_test(&missing_chunk.hash);

    fs::write(&corrupt_path, vec![0u8; corrupt_chunk.size_bytes])
        .await
        .unwrap();
    fs::remove_file(&missing_path).await.unwrap();

    let report = store.run_data_scrub().await.unwrap();
    assert_eq!(report.current_keys_scanned, 1);
    assert_eq!(report.manifests_scanned, 1);
    assert!(report.chunks_scanned >= 3);
    assert!(report.issue_count >= 2);
    assert!(report.issues.iter().any(|issue| {
        issue.kind == super::DataScrubIssueKind::ChunkHashMismatch
            && issue.chunk_hash.as_deref() == Some(corrupt_chunk.hash.as_str())
    }));
    assert!(report.issues.iter().any(|issue| {
        issue.kind == super::DataScrubIssueKind::ChunkMissing
            && issue.chunk_hash.as_deref() == Some(missing_chunk.hash.as_str())
    }));

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    data_scrub_detects_missing_and_corrupt_chunks_impl,
    data_scrub_detects_missing_and_corrupt_chunks,
    data_scrub_detects_missing_and_corrupt_chunks_turso
);

async fn data_scrub_reports_chunk_size_mismatch_per_manifest_reference_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend
        .init_store("data-scrub-cached-chunk-size-mismatch")
        .await;
    let payload = Bytes::from_static(b"shared-data-scrub-payload");

    store
        .put_object_versioned("docs/valid.bin", payload.clone(), PutOptions::default())
        .await
        .unwrap();
    store
        .put_object_versioned("docs/invalid.bin", payload, PutOptions::default())
        .await
        .unwrap();

    let valid_manifest_hash = store
        .resolve_manifest_hash_for_key("docs/valid.bin", None, None, ObjectReadMode::Preferred)
        .await
        .unwrap();
    let invalid_manifest_hash = store
        .resolve_manifest_hash_for_key("docs/invalid.bin", None, None, ObjectReadMode::Preferred)
        .await
        .unwrap();
    let valid_manifest = store
        .load_manifest_by_hash(&valid_manifest_hash)
        .await
        .unwrap()
        .unwrap();
    let mut invalid_manifest = store
        .load_manifest_by_hash(&invalid_manifest_hash)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(valid_manifest.chunks.len(), 1);
    assert_eq!(invalid_manifest.chunks.len(), 1);
    assert_eq!(
        valid_manifest.chunks[0].hash,
        invalid_manifest.chunks[0].hash
    );

    invalid_manifest.chunks[0].size_bytes = invalid_manifest.chunks[0].size_bytes.saturating_add(1);
    invalid_manifest.total_size_bytes = invalid_manifest.total_size_bytes.saturating_add(1);
    let invalid_chunk_hash = invalid_manifest.chunks[0].hash.clone();
    let invalid_manifest_bytes = serde_json::to_vec(&invalid_manifest).unwrap();
    let mutated_manifest_hash = store
        .replace_manifest_bytes_for_subject_for_test(
            "docs/invalid.bin",
            None,
            &invalid_manifest_bytes,
        )
        .await
        .unwrap();

    let report = store.run_data_scrub().await.unwrap();
    let size_mismatches = report
        .issues
        .iter()
        .filter(|issue| issue.kind == DataScrubIssueKind::ChunkSizeMismatch)
        .collect::<Vec<_>>();

    assert_eq!(report.issue_count, 1, "issues={:?}", report.issues);
    assert_eq!(size_mismatches.len(), 1, "issues={:?}", report.issues);
    assert_eq!(
        size_mismatches[0].manifest_hash.as_deref(),
        Some(mutated_manifest_hash.as_str())
    );
    assert_eq!(
        size_mismatches[0].chunk_hash.as_deref(),
        Some(invalid_chunk_hash.as_str())
    );
    assert!(
        !report.issues.iter().any(|issue| {
            issue.kind == DataScrubIssueKind::ChunkSizeMismatch
                && issue.manifest_hash.as_deref() == Some(valid_manifest_hash.as_str())
        }),
        "issues={:?}",
        report.issues
    );

    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    data_scrub_reports_chunk_size_mismatch_per_manifest_reference_impl,
    data_scrub_reports_chunk_size_mismatch_per_manifest_reference,
    data_scrub_reports_chunk_size_mismatch_per_manifest_reference_turso
);

/// Builds an XMP sidecar packet carrying the given `dc:subject` keywords.
fn sample_xmp_sidecar_bytes(keywords: &[&str]) -> Bytes {
    let mut sidecar = XmpSidecar::new_empty();
    sidecar.set_keywords(
        keywords
            .iter()
            .map(|keyword| (*keyword).to_string())
            .collect(),
    );
    Bytes::from(sidecar.to_bytes().unwrap())
}

/// Reads the labels the gallery projection currently holds for `key`.
async fn gallery_labels_for_key(store: &PersistentStore, key: &str) -> Vec<String> {
    let page = store
        .query_gallery_index(&GalleryIndexQuery {
            prefix: String::new(),
            depth: 8,
            media_filter: GalleryIndexMediaFilter::All,
            captured_sort: GalleryIndexCapturedSort::Desc,
            captured_from_unix: None,
            captured_until_unix: None,
            offset: 0,
            limit: 64,
            viewport: None,
            label_filter: Default::default(),
        })
        .await
        .unwrap()
        .expect("the gallery projection should serve an index page");

    page.entries
        .into_iter()
        .find(|entry| entry.key == key)
        .unwrap_or_else(|| panic!("missing gallery entry for {key}"))
        .labels
}

async fn gallery_gps_for_key(store: &PersistentStore, key: &str) -> Option<MediaGpsCoordinates> {
    let page = store
        .query_gallery_index(&GalleryIndexQuery {
            prefix: String::new(),
            depth: 8,
            media_filter: GalleryIndexMediaFilter::All,
            captured_sort: GalleryIndexCapturedSort::Desc,
            captured_from_unix: None,
            captured_until_unix: None,
            offset: 0,
            limit: 64,
            viewport: None,
            label_filter: Default::default(),
        })
        .await
        .unwrap()
        .expect("the gallery projection should serve an index page");

    page.entries
        .into_iter()
        .find(|entry| entry.key == key)
        .and_then(|entry| {
            entry
                .media_metadata
                .and_then(|metadata| metadata.gps)
                .or(entry.gps_override)
        })
}

/// Lists the gallery keys that survive `label_filter`, sorted for comparison.
async fn gallery_keys_matching_labels(
    store: &PersistentStore,
    label_filter: GalleryLabelFilter,
) -> Vec<String> {
    let page = store
        .query_gallery_index(&GalleryIndexQuery {
            prefix: String::new(),
            depth: 8,
            media_filter: GalleryIndexMediaFilter::All,
            captured_sort: GalleryIndexCapturedSort::Desc,
            captured_from_unix: None,
            captured_until_unix: None,
            offset: 0,
            limit: 64,
            viewport: None,
            label_filter,
        })
        .await
        .unwrap()
        .expect("the gallery projection should serve an index page");

    let mut keys = page
        .entries
        .into_iter()
        .map(|entry| entry.key)
        .collect::<Vec<_>>();
    keys.sort();
    keys
}

/// Stores `key` as an image carrying `labels`, so a filter has something to act on.
async fn put_labelled_image(store: &mut PersistentStore, key: &str, labels: &[&str]) {
    store
        .put_object_versioned(
            key,
            Bytes::from(sample_media_jpeg_bytes()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let labels = labels.iter().map(|label| label.to_string()).collect();
    store.set_media_labels(key, labels).await.unwrap();
}

/// Hiding media labelled `private` is the motivating case for the filter, and
/// asking for exactly those entries is its mirror image.
async fn gallery_label_filter_selects_entries_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("gallery-label-filter").await;

    put_labelled_image(&mut store, "album/plain.jpg", &[]).await;
    put_labelled_image(&mut store, "album/secret.jpg", &["private"]).await;
    put_labelled_image(&mut store, "album/both.jpg", &["private", "beach"]).await;

    assert_eq!(
        gallery_keys_matching_labels(&store, GalleryLabelFilter::default()).await,
        vec![
            "album/both.jpg".to_string(),
            "album/plain.jpg".to_string(),
            "album/secret.jpg".to_string(),
        ],
        "an empty filter must not hide anything"
    );

    assert_eq!(
        gallery_keys_matching_labels(
            &store,
            GalleryLabelFilter {
                excluded: vec!["private".to_string()],
                ..Default::default()
            }
        )
        .await,
        vec!["album/plain.jpg".to_string()],
        "excluding a label must hide every entry carrying it"
    );

    assert_eq!(
        gallery_keys_matching_labels(
            &store,
            GalleryLabelFilter {
                required: vec!["private".to_string()],
                ..Default::default()
            }
        )
        .await,
        vec!["album/both.jpg".to_string(), "album/secret.jpg".to_string()],
        "requiring a label must keep exactly the entries carrying it"
    );

    assert_eq!(
        gallery_keys_matching_labels(
            &store,
            GalleryLabelFilter {
                required: vec!["private".to_string(), "beach".to_string()],
                ..Default::default()
            }
        )
        .await,
        vec!["album/both.jpg".to_string()],
        "every required label has to be present"
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    gallery_label_filter_selects_entries_impl,
    gallery_label_filter_selects_entries,
    gallery_label_filter_selects_entries_turso
);

/// The filter matches a JSON array, so it has to match whole labels. Were it a
/// plain substring match, hiding `private` would also hide `not-private` and
/// `private-beach`.
async fn gallery_label_filter_matches_whole_labels_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("gallery-label-substrings").await;

    put_labelled_image(&mut store, "album/exact.jpg", &["private"]).await;
    put_labelled_image(&mut store, "album/prefixed.jpg", &["not-private"]).await;
    put_labelled_image(&mut store, "album/suffixed.jpg", &["private-beach"]).await;

    assert_eq!(
        gallery_keys_matching_labels(
            &store,
            GalleryLabelFilter {
                excluded: vec!["private".to_string()],
                ..Default::default()
            }
        )
        .await,
        vec![
            "album/prefixed.jpg".to_string(),
            "album/suffixed.jpg".to_string(),
        ],
        "only the exact label may be excluded"
    );

    assert_eq!(
        gallery_keys_matching_labels(
            &store,
            GalleryLabelFilter {
                required: vec!["private".to_string()],
                ..Default::default()
            }
        )
        .await,
        vec!["album/exact.jpg".to_string()],
        "only the exact label may satisfy the requirement"
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    gallery_label_filter_matches_whole_labels_impl,
    gallery_label_filter_matches_whole_labels,
    gallery_label_filter_matches_whole_labels_turso
);

/// `encode_gallery_labels` treats case as significant -- `"private"` and
/// `"Private"` are distinct labels that can coexist. The filter has to agree,
/// or a client hiding `private` media would silently also hide (or fail to
/// hide) media labelled with a different case.
async fn gallery_label_filter_is_case_sensitive_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("gallery-label-case").await;

    put_labelled_image(&mut store, "album/lower.jpg", &["private"]).await;
    put_labelled_image(&mut store, "album/upper.jpg", &["Private"]).await;

    assert_eq!(
        gallery_keys_matching_labels(
            &store,
            GalleryLabelFilter {
                excluded: vec!["private".to_string()],
                ..Default::default()
            }
        )
        .await,
        vec!["album/upper.jpg".to_string()],
        "excluding \"private\" must not affect \"Private\""
    );

    assert_eq!(
        gallery_keys_matching_labels(
            &store,
            GalleryLabelFilter {
                required: vec!["private".to_string()],
                ..Default::default()
            }
        )
        .await,
        vec!["album/lower.jpg".to_string()],
        "requiring \"private\" must not match \"Private\""
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    gallery_label_filter_is_case_sensitive_impl,
    gallery_label_filter_is_case_sensitive,
    gallery_label_filter_is_case_sensitive_turso
);

/// JSON string escaping must not turn a quote inside one label into the
/// delimiter of a different label while filtering the projection.
async fn gallery_label_filter_does_not_match_inside_quoted_labels_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("gallery-label-quoted").await;

    put_labelled_image(&mut store, "album/exact.jpg", &["private"]).await;
    put_labelled_image(&mut store, "album/embedded.jpg", &["a\"private"]).await;
    put_labelled_image(&mut store, "album/leading.jpg", &["\"private"]).await;

    assert_eq!(
        gallery_keys_matching_labels(
            &store,
            GalleryLabelFilter {
                excluded: vec!["private".to_string()],
                ..Default::default()
            }
        )
        .await,
        vec![
            "album/embedded.jpg".to_string(),
            "album/leading.jpg".to_string(),
        ],
        "excluding a label must not match within another JSON string"
    );

    assert_eq!(
        gallery_keys_matching_labels(
            &store,
            GalleryLabelFilter {
                required: vec!["private".to_string()],
                ..Default::default()
            }
        )
        .await,
        vec!["album/exact.jpg".to_string()],
        "requiring a label must not match within another JSON string"
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    gallery_label_filter_does_not_match_inside_quoted_labels_impl,
    gallery_label_filter_does_not_match_inside_quoted_labels,
    gallery_label_filter_does_not_match_inside_quoted_labels_turso
);

/// A sidecar uploaded by a third-party tool next to an existing image has to
/// reach the projection, because that is where the gallery reads labels from.
async fn gallery_labels_follow_a_sidecar_upload_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("gallery-sidecar-upload").await;

    store
        .put_object_versioned(
            "album/photo.jpg",
            Bytes::from(sample_media_jpeg_bytes()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    assert!(
        gallery_labels_for_key(&store, "album/photo.jpg")
            .await
            .is_empty(),
        "an image without a sidecar must not carry labels"
    );

    store
        .put_object_versioned(
            "album/photo.jpg.xmp",
            sample_xmp_sidecar_bytes(&["beach", "vacation"]),
            PutOptions::default(),
        )
        .await
        .unwrap();

    assert_eq!(
        gallery_labels_for_key(&store, "album/photo.jpg").await,
        vec!["beach".to_string(), "vacation".to_string()]
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    gallery_labels_follow_a_sidecar_upload_impl,
    gallery_labels_follow_a_sidecar_upload,
    gallery_labels_follow_a_sidecar_upload_turso
);

async fn gallery_gps_follows_a_geolocation_sidecar_write_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend
        .init_store("gallery-geolocation-sidecar-write")
        .await;
    let media_key = "album/photo.jpg";
    let put = store
        .put_object_versioned(
            media_key,
            Bytes::from(sample_media_jpeg_bytes()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .ensure_media_metadata(&put.manifest_hash)
        .await
        .unwrap()
        .expect("the source media needs a cached metadata record");
    assert!(gallery_gps_for_key(&store, media_key).await.is_none());

    let write = store
        .set_media_geolocation(
            media_key,
            common::xmp::XmpGeoInference {
                latitude: 47.3769,
                longitude: 8.5417,
                method: "nearest-anchor".to_string(),
                run_id: "analysis-run".to_string(),
                confidence: "reference_distance=180s".to_string(),
                reference_distance_seconds: Some(180),
                previous_anchor_distance_seconds: None,
                next_anchor_distance_seconds: None,
                estimated_speed_kmh: None,
                approved_capture_time: None,
            },
        )
        .await
        .expect("the XMP sidecar write should succeed");
    assert!(matches!(write, MediaGeolocationWrite::Applied(_)));

    let sidecar_location = store
        .media_sidecar_metadata_overlay(media_key)
        .await
        .unwrap()
        .location
        .expect("the written sidecar should expose GPS");
    assert!((sidecar_location.latitude - 47.3769).abs() < 0.000_001);
    assert!((sidecar_location.longitude - 8.5417).abs() < 0.000_001);
    let gallery_location = gallery_gps_for_key(&store, media_key)
        .await
        .expect("sidecar GPS must refresh the gallery projection");
    assert!((gallery_location.latitude - 47.3769).abs() < 0.000_001);
    assert!((gallery_location.longitude - 8.5417).abs() < 0.000_001);

    let second_write = store
        .set_media_geolocation(
            media_key,
            common::xmp::XmpGeoInference {
                latitude: 47.4,
                longitude: 8.6,
                method: "nearest-anchor".to_string(),
                run_id: "later-analysis-run".to_string(),
                confidence: "reference_distance=60s".to_string(),
                reference_distance_seconds: Some(60),
                previous_anchor_distance_seconds: None,
                next_anchor_distance_seconds: None,
                estimated_speed_kmh: None,
                approved_capture_time: None,
            },
        )
        .await
        .expect("existing GPS check should not fail the sidecar mutation");
    assert!(matches!(second_write, MediaGeolocationWrite::AlreadyHasGps));

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    gallery_gps_follows_a_geolocation_sidecar_write_impl,
    gallery_gps_follows_a_geolocation_sidecar_write,
    gallery_gps_follows_a_geolocation_sidecar_write_turso
);

async fn conditional_geolocation_write_skips_replaced_media_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend
        .init_store("gallery-geolocation-conditional-write")
        .await;
    let media_key = "album/photo.jpg";
    let reviewed = store
        .put_object_versioned(
            media_key,
            Bytes::from(sample_media_jpeg_bytes()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .put_object_versioned(
            media_key,
            Bytes::from_static(b"replacement media object"),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let write = store
        .set_media_geolocation_if_current(
            media_key,
            &reviewed.manifest_hash,
            &reviewed.object_id,
            common::xmp::XmpGeoInference {
                latitude: 47.3769,
                longitude: 8.5417,
                method: "nearest-anchor".to_string(),
                run_id: "analysis-run".to_string(),
                confidence: "reference_distance=180s".to_string(),
                reference_distance_seconds: Some(180),
                previous_anchor_distance_seconds: None,
                next_anchor_distance_seconds: None,
                estimated_speed_kmh: None,
                approved_capture_time: None,
            },
        )
        .await
        .expect("a stale media guard must not turn into a storage error");
    assert!(matches!(write, MediaGeolocationWrite::MediaChanged));
    assert!(
        !store
            .media_sidecar_metadata_overlay(media_key)
            .await
            .expect("sidecar state should load")
            .has_geo_location_properties,
        "the conditional write must not create a sidecar for replacement media"
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    conditional_geolocation_write_skips_replaced_media_impl,
    conditional_geolocation_write_skips_replaced_media,
    conditional_geolocation_write_skips_replaced_media_turso
);

async fn gallery_gps_is_visible_before_media_cache_derivation_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend
        .init_store("gallery-geolocation-without-media-cache")
        .await;
    let media_key = "album/photo.jpg";
    store
        .put_object_versioned(
            media_key,
            Bytes::from(sample_media_jpeg_bytes()),
            PutOptions::default(),
        )
        .await
        .unwrap();

    store
        .set_media_geolocation(
            media_key,
            common::xmp::XmpGeoInference {
                latitude: 47.3769,
                longitude: 8.5417,
                method: "nearest-anchor".to_string(),
                run_id: "analysis-run".to_string(),
                confidence: "reference_distance=180s".to_string(),
                reference_distance_seconds: Some(180),
                previous_anchor_distance_seconds: None,
                next_anchor_distance_seconds: None,
                estimated_speed_kmh: None,
                approved_capture_time: None,
            },
        )
        .await
        .expect("sidecar GPS should persist before cache derivation");

    let location = gallery_gps_for_key(&store, media_key)
        .await
        .expect("sidecar GPS must be returned while the media cache is absent");
    assert!((location.latitude - 47.3769).abs() < 0.000_001);
    assert!((location.longitude - 8.5417).abs() < 0.000_001);

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    gallery_gps_is_visible_before_media_cache_derivation_impl,
    gallery_gps_is_visible_before_media_cache_derivation,
    gallery_gps_is_visible_before_media_cache_derivation_turso
);

async fn gallery_gps_backfill_replays_existing_sidecars_after_label_backfill_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("gallery-sidecar-gps-backfill").await;
    let media_key = "album/photo.jpg";
    let media = store
        .put_object_versioned(
            media_key,
            Bytes::from(sample_media_jpeg_bytes()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .ensure_media_metadata(&media.manifest_hash)
        .await
        .unwrap()
        .expect("the source media needs a cached metadata record");
    store
        .set_media_geolocation(
            media_key,
            common::xmp::XmpGeoInference {
                latitude: 47.3769,
                longitude: 8.5417,
                method: "nearest-anchor".to_string(),
                run_id: "analysis-run".to_string(),
                confidence: "reference_distance=180s".to_string(),
                reference_distance_seconds: Some(180),
                previous_anchor_distance_seconds: None,
                next_anchor_distance_seconds: None,
                estimated_speed_kmh: None,
                approved_capture_time: None,
            },
        )
        .await
        .expect("sidecar GPS should persist");
    assert!(gallery_gps_for_key(&store, media_key).await.is_some());
    drop(store);

    backend.reset_gallery_sidecar_gps_backfill(&root).await;
    let store = backend.open_store(root.clone()).await;

    let location = gallery_gps_for_key(&store, media_key)
        .await
        .expect("the dedicated GPS marker must replay existing sidecars");
    assert!((location.latitude - 47.3769).abs() < 0.000_001);
    assert!((location.longitude - 8.5417).abs() < 0.000_001);

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    gallery_gps_backfill_replays_existing_sidecars_after_label_backfill_impl,
    gallery_gps_backfill_replays_existing_sidecars_after_label_backfill,
    gallery_gps_backfill_replays_existing_sidecars_after_label_backfill_turso
);

async fn unparseable_sidecar_gps_blocks_inferred_overwrite_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend
        .init_store("gallery-geolocation-unparseable-sidecar")
        .await;
    let media_key = "album/photo.jpg";
    store
        .put_object_versioned(
            media_key,
            Bytes::from(sample_media_jpeg_bytes()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let original = concat!(
        "<x:xmpmeta xmlns:x=\"adobe:ns:meta/\">",
        "<rdf:RDF xmlns:rdf=\"http://www.w3.org/1999/02/22-rdf-syntax-ns#\">",
        "<rdf:Description xmlns:exif=\"http://ns.adobe.com/exif/1.0/\" ",
        "exif:GPSLatitude=\"47.3769\" exif:GPSLongitude=\"8.5417\"/>",
        "</rdf:RDF></x:xmpmeta>"
    );
    store
        .put_object_versioned(
            "album/photo.jpg.xmp",
            Bytes::from(original),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let write = store
        .set_media_geolocation(
            media_key,
            common::xmp::XmpGeoInference {
                latitude: 47.4,
                longitude: 8.6,
                method: "nearest-anchor".to_string(),
                run_id: "analysis-run".to_string(),
                confidence: "reference_distance=60s".to_string(),
                reference_distance_seconds: Some(60),
                previous_anchor_distance_seconds: None,
                next_anchor_distance_seconds: None,
                estimated_speed_kmh: None,
                approved_capture_time: None,
            },
        )
        .await
        .expect("existing malformed GPS must be a non-error skip");
    assert!(matches!(write, MediaGeolocationWrite::AlreadyHasGps));
    assert_eq!(
        stored_sidecar_text(&store, media_key).await,
        original,
        "an inferred sidecar must never be appended next to unparseable user GPS"
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    unparseable_sidecar_gps_blocks_inferred_overwrite_impl,
    unparseable_sidecar_gps_blocks_inferred_overwrite,
    unparseable_sidecar_gps_blocks_inferred_overwrite_turso
);

async fn existing_sidecar_capture_time_is_not_overwritten_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend
        .init_store("gallery-geolocation-existing-capture-time")
        .await;
    let media_key = "album/photo.jpg";
    store
        .put_object_versioned(
            media_key,
            Bytes::from(sample_media_jpeg_bytes()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let original = concat!(
        "<x:xmpmeta xmlns:x=\"adobe:ns:meta/\">",
        "<rdf:RDF xmlns:rdf=\"http://www.w3.org/1999/02/22-rdf-syntax-ns#\">",
        "<rdf:Description xmlns:xmp=\"http://ns.adobe.com/xap/1.0/\" ",
        "xmp:CreateDate=\"2024-01-02T03:04:05\"/>",
        "</rdf:RDF></x:xmpmeta>"
    );
    store
        .put_object_versioned(
            "album/photo.jpg.xmp",
            Bytes::from(original),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let write = store
        .set_media_geolocation(
            media_key,
            common::xmp::XmpGeoInference {
                latitude: 47.3769,
                longitude: 8.5417,
                method: "nearest-anchor".to_string(),
                run_id: "analysis-run".to_string(),
                confidence: "reference_distance=180s".to_string(),
                reference_distance_seconds: Some(180),
                previous_anchor_distance_seconds: None,
                next_anchor_distance_seconds: None,
                estimated_speed_kmh: None,
                approved_capture_time: Some(common::xmp::XmpApprovedCaptureTime {
                    value: "2024-01-02T03:04:05".to_string(),
                    source: "filename".to_string(),
                    basis: "floating_local".to_string(),
                }),
            },
        )
        .await
        .expect("existing capture time should be a documented skip, not an error");
    assert!(matches!(
        write,
        MediaGeolocationWrite::AlreadyHasCaptureTime
    ));
    assert_eq!(stored_sidecar_text(&store, media_key).await, original);
    assert!(
        store
            .media_sidecar_metadata_overlay(media_key)
            .await
            .expect("sidecar state should load")
            .has_capture_time_properties
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    existing_sidecar_capture_time_is_not_overwritten_impl,
    existing_sidecar_capture_time_is_not_overwritten,
    existing_sidecar_capture_time_is_not_overwritten_turso
);

async fn sidecar_gps_does_not_leak_to_same_content_at_other_paths_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend
        .init_store("gallery-geolocation-sidecar-duplicate-content")
        .await;
    let primary_key = "trip/photo.jpg";
    let duplicate_key = "backup/photo.jpg";
    let media = Bytes::from(sample_media_jpeg_bytes());
    let primary = store
        .put_object_versioned(primary_key, media.clone(), PutOptions::default())
        .await
        .unwrap();
    let duplicate = store
        .put_object_versioned(duplicate_key, media, PutOptions::default())
        .await
        .unwrap();
    store
        .ensure_media_metadata(&primary.manifest_hash)
        .await
        .unwrap()
        .expect("the source media needs cached metadata");
    store
        .ensure_media_metadata(&duplicate.manifest_hash)
        .await
        .unwrap()
        .expect("the duplicate media needs cached metadata");

    let write = store
        .set_media_geolocation(
            primary_key,
            common::xmp::XmpGeoInference {
                latitude: 47.3769,
                longitude: 8.5417,
                method: "nearest-anchor".to_string(),
                run_id: "analysis-run".to_string(),
                confidence: "reference_distance=180s".to_string(),
                reference_distance_seconds: Some(180),
                previous_anchor_distance_seconds: None,
                next_anchor_distance_seconds: None,
                estimated_speed_kmh: None,
                approved_capture_time: None,
            },
        )
        .await
        .expect("the XMP sidecar write should succeed");
    assert!(matches!(write, MediaGeolocationWrite::Applied(_)));

    assert!(
        store
            .media_sidecar_metadata_overlay(primary_key)
            .await
            .unwrap()
            .location
            .is_some(),
        "the primary media must receive the inferred XMP location"
    );
    assert!(gallery_gps_for_key(&store, primary_key).await.is_some());
    assert!(
        gallery_gps_for_key(&store, duplicate_key).await.is_none(),
        "a path-scoped XMP sidecar must not alter a byte-identical copy"
    );
    assert!(
        store
            .media_sidecar_metadata_overlay(duplicate_key)
            .await
            .unwrap()
            .location
            .is_none(),
        "only the reviewed media key receives an XMP sidecar"
    );
    let gps_by_key = store
        .gallery_object_gps_by_key(&[primary_key.to_string(), duplicate_key.to_string()])
        .await
        .expect("the current path-scoped GPS projection should be queryable in a batch");
    let primary_gps = gps_by_key
        .get(primary_key)
        .expect("the reviewed media must expose its current projected GPS");
    assert!((primary_gps.latitude - 47.3769).abs() < 0.000_001);
    assert!((primary_gps.longitude - 8.5417).abs() < 0.000_001);
    assert!(
        !gps_by_key.contains_key(duplicate_key),
        "the batch GPS projection must preserve the sidecar's path scope"
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    sidecar_gps_does_not_leak_to_same_content_at_other_paths_impl,
    sidecar_gps_does_not_leak_to_same_content_at_other_paths,
    sidecar_gps_does_not_leak_to_same_content_at_other_paths_turso
);

/// Existing XMP sidecars must populate the new projection column on upgrade;
/// otherwise `exclude_labels=private` would disclose media until it was
/// re-uploaded.
async fn gallery_label_backfill_replays_existing_sidecars_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("gallery-sidecar-label-backfill").await;
    let media_key = "album/photo.jpg";

    store
        .put_object_versioned(
            media_key,
            Bytes::from(sample_media_jpeg_bytes()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .put_object_versioned(
            "album/photo.jpg.xmp",
            sample_xmp_sidecar_bytes(&["private"]),
            PutOptions::default(),
        )
        .await
        .unwrap();
    drop(store);

    backend.reset_gallery_sidecar_label_backfill(&root).await;
    let store = backend.open_store(root.clone()).await;

    assert_eq!(
        gallery_labels_for_key(&store, media_key).await,
        vec!["private".to_string()],
        "the one-time backfill must recover labels from a sidecar that predates the projection"
    );
    assert!(
        gallery_keys_matching_labels(
            &store,
            GalleryLabelFilter {
                excluded: vec!["private".to_string()],
                ..Default::default()
            }
        )
        .await
        .is_empty(),
        "backfilled private media must be excluded immediately after upgrade"
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    gallery_label_backfill_replays_existing_sidecars_impl,
    gallery_label_backfill_replays_existing_sidecars,
    gallery_label_backfill_replays_existing_sidecars_turso
);

/// A delta only removes an entry when the caller could have held it before the
/// change. In particular, a scope that excludes `private` must not disclose a
/// private key merely because another label on it changes.
async fn gallery_delta_does_not_disclose_previously_filtered_labelled_paths_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("gallery-delta-label-privacy").await;
    let media_key = "family/private-scan.jpg";
    put_labelled_image(&mut store, media_key, &["private"]).await;

    let label_filter = GalleryLabelFilter {
        excluded: vec!["private".to_string()],
        ..Default::default()
    };
    let index = store
        .query_gallery_index(&GalleryIndexQuery {
            prefix: String::new(),
            depth: 8,
            media_filter: GalleryIndexMediaFilter::All,
            captured_sort: GalleryIndexCapturedSort::Desc,
            captured_from_unix: None,
            captured_until_unix: None,
            offset: 0,
            limit: 64,
            viewport: None,
            label_filter: label_filter.clone(),
        })
        .await
        .unwrap()
        .expect("the gallery projection should serve an index page");
    assert!(
        index.entries.is_empty(),
        "the private image must stay unseen"
    );

    store
        .set_media_labels(
            media_key,
            vec!["private".to_string(), "refreshed".to_string()],
        )
        .await
        .unwrap()
        .expect("the changed sidecar must create a gallery change");

    let delta = store
        .query_gallery_delta(
            &index.history_id,
            index.revision,
            64,
            &GalleryDeltaScope {
                prefix: String::new(),
                depth: 8,
                media_filter: GalleryIndexMediaFilter::All,
                captured_sort: GalleryIndexCapturedSort::Desc,
                viewport: None,
                label_filter,
            },
        )
        .await
        .unwrap()
        .expect("the gallery projection should serve deltas")
        .expect("the delta cursor should remain valid");
    assert!(
        delta.changes.iter().all(|change| change.key != media_key),
        "a private key absent from the original index must not be disclosed as a removal"
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    gallery_delta_does_not_disclose_previously_filtered_labelled_paths_impl,
    gallery_delta_does_not_disclose_previously_filtered_labelled_paths,
    gallery_delta_does_not_disclose_previously_filtered_labelled_paths_turso
);

/// Sidecars are relevant only to gallery media. A non-media `.xmp` upload must
/// not also update the row of its derived non-media key. The sidecar's own
/// projection insertion and metadata refresh consume two revisions.
async fn non_media_sidecars_do_not_mutate_derived_gallery_labels_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("gallery-non-media-sidecar").await;
    let query = GalleryIndexQuery {
        prefix: String::new(),
        depth: 8,
        media_filter: GalleryIndexMediaFilter::All,
        captured_sort: GalleryIndexCapturedSort::Desc,
        captured_from_unix: None,
        captured_until_unix: None,
        offset: 0,
        limit: 64,
        viewport: None,
        label_filter: Default::default(),
    };

    store
        .put_object_versioned(
            "notes/report.txt",
            Bytes::from_static(b"not gallery media"),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let revision_before_sidecar = store
        .query_gallery_index(&query)
        .await
        .unwrap()
        .expect("the gallery projection should serve an index page")
        .revision;

    store
        .put_object_versioned(
            "notes/report.txt.xmp",
            sample_xmp_sidecar_bytes(&["private"]),
            PutOptions::default(),
        )
        .await
        .unwrap();
    let revision_after_sidecar = store
        .query_gallery_index(&query)
        .await
        .unwrap()
        .expect("the gallery projection should serve an index page")
        .revision;
    assert_eq!(
        revision_after_sidecar,
        revision_before_sidecar + 2,
        "the sidecar must not also update the non-media derived key"
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    non_media_sidecars_do_not_mutate_derived_gallery_labels_impl,
    non_media_sidecars_do_not_mutate_derived_gallery_labels,
    non_media_sidecars_do_not_mutate_derived_gallery_labels_turso
);

/// A sidecar synced ahead of its image cannot update a projection row that does
/// not exist yet, so the image ingest has to pick the stored sidecar up.
async fn gallery_labels_apply_when_the_sidecar_precedes_the_image_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("gallery-sidecar-first").await;

    store
        .put_object_versioned(
            "album/photo.jpg.xmp",
            sample_xmp_sidecar_bytes(&["private"]),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .put_object_versioned(
            "album/photo.jpg",
            Bytes::from(sample_media_jpeg_bytes()),
            PutOptions::default(),
        )
        .await
        .unwrap();

    assert_eq!(
        gallery_labels_for_key(&store, "album/photo.jpg").await,
        vec!["private".to_string()]
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    gallery_labels_apply_when_the_sidecar_precedes_the_image_impl,
    gallery_labels_apply_when_the_sidecar_precedes_the_image,
    gallery_labels_apply_when_the_sidecar_precedes_the_image_turso
);

/// Deleting the sidecar deletes the labels: the sidecar object is the source of
/// truth, the projection column only caches it.
async fn gallery_labels_are_cleared_when_the_sidecar_is_deleted_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("gallery-sidecar-delete").await;

    store
        .put_object_versioned(
            "album/photo.jpg",
            Bytes::from(sample_media_jpeg_bytes()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .put_object_versioned(
            "album/photo.jpg.xmp",
            sample_xmp_sidecar_bytes(&["private"]),
            PutOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        gallery_labels_for_key(&store, "album/photo.jpg").await,
        vec!["private".to_string()]
    );

    store
        .tombstone_object("album/photo.jpg.xmp", PutOptions::default())
        .await
        .unwrap();

    assert!(
        gallery_labels_for_key(&store, "album/photo.jpg")
            .await
            .is_empty(),
        "removing the sidecar must clear the labels it contributed"
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    gallery_labels_are_cleared_when_the_sidecar_is_deleted_impl,
    gallery_labels_are_cleared_when_the_sidecar_is_deleted,
    gallery_labels_are_cleared_when_the_sidecar_is_deleted_turso
);

/// Deleting media must delete its path-keyed sidecar too. Otherwise that stale
/// metadata survives as an orphan and labels an unrelated future upload at the
/// same path.
async fn deleting_media_removes_its_sidecar_and_cannot_leak_labels_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("gallery-media-delete-sidecar").await;

    put_labelled_image(&mut store, "album/photo.jpg", &["private"]).await;
    let deleted = store
        .tombstone_object_with_companions("album/photo.jpg", PutOptions::default())
        .await
        .unwrap();
    assert_eq!(
        deleted
            .into_iter()
            .map(|entry| entry.path)
            .collect::<Vec<_>>(),
        vec![
            "album/photo.jpg".to_string(),
            "album/photo.jpg.xmp".to_string()
        ],
        "callers must receive both paths so they can publish the complete delete"
    );

    assert!(
        store
            .get_object("album/photo.jpg.xmp", None, None, ObjectReadMode::Preferred,)
            .await
            .is_err(),
        "deleting media must also remove its sidecar"
    );

    store
        .put_object_versioned(
            "album/photo.jpg",
            Bytes::from(sample_media_jpeg_bytes()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    assert!(
        gallery_labels_for_key(&store, "album/photo.jpg")
            .await
            .is_empty(),
        "a later upload must not inherit labels from deleted media"
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    deleting_media_removes_its_sidecar_and_cannot_leak_labels_impl,
    deleting_media_removes_its_sidecar_and_cannot_leak_labels,
    deleting_media_removes_its_sidecar_and_cannot_leak_labels_turso
);

/// The single-object primitive intentionally keeps companions out of its
/// result. Protocol frontends with separate sidecar version records (such as
/// S3) use it to keep their own delete bookkeeping in sync.
async fn single_object_tombstone_does_not_implicitly_delete_a_sidecar_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("single-object-tombstone-sidecar").await;

    put_labelled_image(&mut store, "album/photo.jpg", &["private"]).await;
    store
        .tombstone_object("album/photo.jpg", PutOptions::default())
        .await
        .unwrap();

    store
        .get_object("album/photo.jpg.xmp", None, None, ObjectReadMode::Preferred)
        .await
        .expect("the single-object primitive must leave companion handling to its caller");

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    single_object_tombstone_does_not_implicitly_delete_a_sidecar_impl,
    single_object_tombstone_does_not_implicitly_delete_a_sidecar,
    single_object_tombstone_does_not_implicitly_delete_a_sidecar_turso
);

/// Sidecars come from foreign tools, so a broken packet is an expected input.
/// It must neither fail the upload nor corrupt the labels already projected.
async fn gallery_labels_survive_a_malformed_sidecar_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("gallery-sidecar-malformed").await;
    let malformed = Bytes::from_static(b"<rdf:RDF><unclosed>");

    store
        .put_object_versioned(
            "album/photo.jpg",
            Bytes::from(sample_media_jpeg_bytes()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .put_object_versioned(
            "album/photo.jpg.xmp",
            sample_xmp_sidecar_bytes(&["private"]),
            PutOptions::default(),
        )
        .await
        .unwrap();

    store
        .put_object_versioned(
            "album/photo.jpg.xmp",
            malformed.clone(),
            PutOptions::default(),
        )
        .await
        .expect("a malformed sidecar must not fail the upload");
    assert_eq!(
        store
            .get_object("album/photo.jpg.xmp", None, None, ObjectReadMode::Preferred)
            .await
            .unwrap(),
        malformed,
        "the malformed sidecar must still be stored verbatim"
    );
    assert_eq!(
        gallery_labels_for_key(&store, "album/photo.jpg").await,
        vec!["private".to_string()],
        "a malformed sidecar must leave the projection untouched"
    );

    store
        .put_object_versioned(
            "album/other.jpg",
            Bytes::from(sample_media_jpeg_bytes()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .put_object_versioned("album/other.jpg.xmp", malformed, PutOptions::default())
        .await
        .expect("a malformed sidecar must not fail the upload");
    assert!(
        gallery_labels_for_key(&store, "album/other.jpg")
            .await
            .is_empty()
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    gallery_labels_survive_a_malformed_sidecar_impl,
    gallery_labels_survive_a_malformed_sidecar,
    gallery_labels_survive_a_malformed_sidecar_turso
);

/// A sidecar as an external editor writes it: keywords next to camera raw and
/// Photoshop properties that BerryKeep neither models nor could reconstruct.
const THIRD_PARTY_SIDECAR: &str = concat!(
    "<?xpacket begin=\"\u{feff}\" id=\"W5M0MpCehiHzreSzNTczkc9d\"?>\n",
    "<x:xmpmeta xmlns:x=\"adobe:ns:meta/\" x:xmptk=\"Adobe XMP Core\">\n",
    " <rdf:RDF xmlns:rdf=\"http://www.w3.org/1999/02/22-rdf-syntax-ns#\">\n",
    "  <rdf:Description rdf:about=\"\"\n",
    "    xmlns:dc=\"http://purl.org/dc/elements/1.1/\"\n",
    "    xmlns:crs=\"http://ns.adobe.com/camera-raw-settings/1.0/\"\n",
    "    xmlns:photoshop=\"http://ns.adobe.com/photoshop/1.0/\"\n",
    "   crs:Exposure2012=\"+0.35\"\n",
    "   photoshop:City=\"Zurich\">\n",
    "   <dc:subject>\n",
    "    <rdf:Bag>\n",
    "     <rdf:li>lightroom</rdf:li>\n",
    "    </rdf:Bag>\n",
    "   </dc:subject>\n",
    "  </rdf:Description>\n",
    " </rdf:RDF>\n",
    "</x:xmpmeta>\n",
    "<?xpacket end=\"w\"?>\n",
);

/// Reads the raw sidecar object stored next to `media_key`.
async fn stored_sidecar_text(store: &PersistentStore, media_key: &str) -> String {
    let sidecar_key = sidecar_key_for_media(media_key);
    let bytes = store
        .get_object(&sidecar_key, None, None, ObjectReadMode::Preferred)
        .await
        .unwrap_or_else(|err| panic!("missing sidecar object for {media_key}: {err}"));
    String::from_utf8(bytes.to_vec()).expect("a sidecar must be valid UTF-8")
}

/// Labelling media that has no sidecar yet has to create one, and that sidecar
/// has to reach the gallery projection like any externally uploaded one.
async fn media_labels_create_a_missing_sidecar_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("media-labels-create").await;

    store
        .put_object_versioned(
            "album/photo.jpg",
            Bytes::from(sample_media_jpeg_bytes()),
            PutOptions::default(),
        )
        .await
        .unwrap();

    store
        .set_media_labels("album/photo.jpg", vec!["beach".to_string()])
        .await
        .unwrap()
        .expect("creating the first sidecar must write an object version");

    let stored = stored_sidecar_text(&store, "album/photo.jpg").await;
    let sidecar = XmpSidecar::parse(stored.as_bytes())
        .expect("the generated sidecar must be a valid XMP packet");
    assert_eq!(sidecar.keywords(), ["beach".to_string()]);
    assert_eq!(
        gallery_labels_for_key(&store, "album/photo.jpg").await,
        vec!["beach".to_string()],
        "the sidecar write must reach the gallery projection"
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    media_labels_create_a_missing_sidecar_impl,
    media_labels_create_a_missing_sidecar,
    media_labels_create_a_missing_sidecar_turso
);

/// Labelling must edit an existing sidecar instead of replacing it: a rewritten
/// packet would silently drop the develop settings and IPTC fields that the
/// authoring tool owns.
async fn media_labels_preserve_third_party_properties_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("media-labels-third-party").await;

    store
        .put_object_versioned(
            "album/photo.jpg",
            Bytes::from(sample_media_jpeg_bytes()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .put_object_versioned(
            "album/photo.jpg.xmp",
            Bytes::from_static(THIRD_PARTY_SIDECAR.as_bytes()),
            PutOptions::default(),
        )
        .await
        .unwrap();

    store
        .set_media_labels(
            "album/photo.jpg",
            vec!["beach".to_string(), "vacation".to_string()],
        )
        .await
        .unwrap()
        .expect("changed labels must write an object version");

    let stored = stored_sidecar_text(&store, "album/photo.jpg").await;
    assert!(
        stored.contains("crs:Exposure2012=\"+0.35\""),
        "camera raw settings must survive a label write: {stored}"
    );
    assert!(
        stored.contains("photoshop:City=\"Zurich\""),
        "Photoshop properties must survive a label write: {stored}"
    );

    let sidecar = XmpSidecar::parse(stored.as_bytes()).expect("the sidecar must stay parsable");
    assert_eq!(
        sidecar.keywords(),
        ["beach".to_string(), "vacation".to_string()],
        "the requested labels replace the previous keywords"
    );
    assert_eq!(
        gallery_labels_for_key(&store, "album/photo.jpg").await,
        vec!["beach".to_string(), "vacation".to_string()]
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    media_labels_preserve_third_party_properties_impl,
    media_labels_preserve_third_party_properties,
    media_labels_preserve_third_party_properties_turso
);

/// A packet that cannot be parsed cannot be edited without losing its content,
/// so the write is refused. Ingest deliberately tolerates such packets; refusing
/// to write over them is the complementary half of that decision.
async fn media_labels_refuse_to_overwrite_a_malformed_sidecar_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("media-labels-malformed").await;
    let malformed = Bytes::from_static(b"<rdf:RDF><unclosed>");

    store
        .put_object_versioned(
            "album/photo.jpg",
            Bytes::from(sample_media_jpeg_bytes()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .put_object_versioned(
            "album/photo.jpg.xmp",
            malformed.clone(),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let error = store
        .set_media_labels("album/photo.jpg", vec!["beach".to_string()])
        .await
        .expect_err("a malformed sidecar must not be overwritten");
    assert!(
        error.to_string().contains("malformed XMP sidecar"),
        "the error has to name the refused sidecar: {error:#}"
    );
    assert_eq!(
        store
            .get_object("album/photo.jpg.xmp", None, None, ObjectReadMode::Preferred)
            .await
            .unwrap(),
        malformed,
        "the refused write must leave the stored bytes untouched"
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    media_labels_refuse_to_overwrite_a_malformed_sidecar_impl,
    media_labels_refuse_to_overwrite_a_malformed_sidecar,
    media_labels_refuse_to_overwrite_a_malformed_sidecar_turso
);

/// A label update must never create a sidecar that later label reads reject.
async fn media_labels_refuse_sidecars_larger_than_the_ingest_limit_impl(
    backend: StorageTestBackend,
) {
    let (root, mut store) = backend.init_store("media-labels-size-limit").await;
    let media_key = "album/photo.jpg";

    store
        .put_object_versioned(
            media_key,
            Bytes::from(sample_media_jpeg_bytes()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .set_media_labels(media_key, vec!["kept".to_string()])
        .await
        .unwrap()
        .expect("the initial sidecar must be stored");
    let before = stored_sidecar_text(&store, media_key).await;

    let error = store
        .set_media_labels(media_key, vec!["x".repeat(MAX_SIDECAR_INGEST_BYTES)])
        .await
        .expect_err("an oversized serialized sidecar must be rejected");
    assert!(
        error.downcast_ref::<SidecarWriteSizeLimitError>().is_some(),
        "the caller needs a distinct error to map this request to 400: {error:#}"
    );
    assert_eq!(
        stored_sidecar_text(&store, media_key).await,
        before,
        "a rejected update must preserve the readable sidecar that was already stored"
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    media_labels_refuse_sidecars_larger_than_the_ingest_limit_impl,
    media_labels_refuse_sidecars_larger_than_the_ingest_limit,
    media_labels_refuse_sidecars_larger_than_the_ingest_limit_turso
);

/// Storing the labels a media object already has must not spend an object
/// version, and media without labels must not gain an empty sidecar object.
async fn media_labels_skip_writes_that_change_nothing_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("media-labels-noop").await;

    store
        .put_object_versioned(
            "album/photo.jpg",
            Bytes::from(sample_media_jpeg_bytes()),
            PutOptions::default(),
        )
        .await
        .unwrap();

    assert!(
        store
            .set_media_labels("album/photo.jpg", Vec::new())
            .await
            .unwrap()
            .is_none(),
        "clearing labels of unlabelled media must not create a sidecar"
    );
    assert!(
        store
            .get_object("album/photo.jpg.xmp", None, None, ObjectReadMode::Preferred)
            .await
            .is_err(),
        "no sidecar object may exist after a no-op label write"
    );

    let created = store
        .set_media_labels("album/photo.jpg", vec!["beach".to_string()])
        .await
        .unwrap()
        .expect("the first label write must create a sidecar");
    let repeated = store
        .set_media_labels("album/photo.jpg", vec!["beach".to_string()])
        .await
        .unwrap();
    assert!(
        repeated.is_none(),
        "re-storing identical labels must not create a version"
    );
    assert_eq!(
        store
            .list_versions("album/photo.jpg.xmp")
            .await
            .unwrap()
            .unwrap()
            .preferred_head_version_id,
        Some(created.version_id),
        "the sidecar must still point at the version of the only real write"
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    media_labels_skip_writes_that_change_nothing_impl,
    media_labels_skip_writes_that_change_nothing,
    media_labels_skip_writes_that_change_nothing_turso
);

/// Sidecars describe media objects, so addressing one directly is a caller bug
/// rather than a request to create `photo.jpg.xmp.xmp`.
async fn media_labels_reject_a_sidecar_key_impl(backend: StorageTestBackend) {
    let (root, mut store) = backend.init_store("media-labels-sidecar-key").await;

    let error = store
        .set_media_labels("album/photo.jpg.xmp", vec!["beach".to_string()])
        .await
        .expect_err("a sidecar key must be rejected");
    assert!(
        error.to_string().contains("album/photo.jpg.xmp"),
        "the error has to name the rejected key: {error:#}"
    );

    drop(store);
    let _ = fs::remove_dir_all(root).await;
}

run_on_all_metadata_backends!(
    media_labels_reject_a_sidecar_key_impl,
    media_labels_reject_a_sidecar_key,
    media_labels_reject_a_sidecar_key_turso
);

#[path = "retained_content_tests.rs"]
mod retained_content_tests;
