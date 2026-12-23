//! Decoder contracts independent of guest handles. Matrix tests use the
//! published PNG and independent lossless encodings of the same raster.
use super::*;

const PNG: &[u8] = include_bytes!("../../cases/images/clockwise.png");
const WEBP: &[u8] = include_bytes!("fixtures/clockwise.webp");
const BMP: &[u8] = include_bytes!("fixtures/clockwise.bmp");
fn decode(bytes: &[u8], ty: &str) -> Result<Image> {
    image(bytes.to_vec(), ty, &Limits::default())
}
fn encode(bytes: &[u8], w: u32, h: u32) -> Vec<u8> {
    let mut encoded = Vec::new();
    let mut encoder = png::Encoder::new(&mut encoded, w, h);
    encoder.set_color(png::ColorType::Rgba);
    encoder
        .write_header()
        .unwrap()
        .write_image_data(bytes)
        .unwrap();
    encoded
}

#[test]
fn equality_is_independent_of_encoding_and_sensitive_to_every_channel() {
    let reference = decode(PNG, TYPES[0]).unwrap();
    for (i, encoded) in [PNG, WEBP, BMP].iter().enumerate() {
        for (j, ty) in TYPES.iter().enumerate() {
            if i == j {
                assert!(decode(encoded, ty).unwrap() == reference);
            } else {
                assert!(decode(encoded, ty).is_err());
            }
        }
        assert!(decode(&encoded[..encoded.len() - 2], TYPES[i]).is_err());
    }
    let encoded = encode(&reference.rgba, reference.w, reference.h);
    assert_ne!(encoded, PNG);
    assert!(decode(&encoded, TYPES[0]).unwrap() == reference);
    for i in 0..4 {
        let mut pixels = reference.rgba.clone();
        pixels[i] ^= 1;
        assert!(decode(&encode(&pixels, reference.w, reference.h), TYPES[0]).unwrap() != reference);
    }
    assert!(
        decode(&encode(&reference.rgba, reference.h, reference.w), TYPES[0]).unwrap() != reference
    );
}

#[test]
fn reject_unsupported_images_before_scoring() {
    let mut bmp = BMP.to_vec();
    bmp[28] = 32;
    assert!(decode(&bmp, TYPES[2]).is_err());
    bmp[28] = 24;
    bmp[30] = 1;
    assert!(decode(&bmp, TYPES[2]).is_err());
    let mut webp = WEBP.to_vec();
    webp[12..16].copy_from_slice(b"VP8 ");
    assert!(decode(&webp, TYPES[1]).is_err());
    for ty in [
        "image/jpeg",
        "image/gif",
        "image/tiff",
        "image/avif",
        "image/svg+xml",
    ] {
        assert!(decode(PNG, ty).is_err());
    }
    for animated in [true, false] {
        let mut encoded = vec![];
        let mut enc = png::Encoder::new(&mut encoded, 1, 1);
        enc.set_depth(if animated {
            png::BitDepth::Eight
        } else {
            png::BitDepth::Sixteen
        });
        if animated {
            enc.set_animated(1, 0).unwrap();
        }
        enc.write_header()
            .unwrap()
            .write_image_data(if animated { &[1] } else { &[0, 1] })
            .unwrap();
        assert!(decode(&encoded, TYPES[0]).is_err());
    }
}
#[test]
fn limits_cover_dimensions_pixels_and_decoded_size() {
    for raw in [
        r#"{"max_pixels":"10"}"#,
        r#"{"max_dimension":8193}"#,
        r#"{"max_pixels":16777217}"#,
        r#"{"max_pixels":0}"#,
        r#"{"unexpected":5}"#,
    ] {
        assert!(Limits::parse(raw).is_err());
    }
    let limits = Limits::default();
    assert_eq!(limits.pixels(4096, 1024).unwrap(), 4194304);
    assert!(limits.pixels(4096, 1025).is_err());
    assert!(limits.pixels(u32::MAX, u32::MAX).is_err());
    for (bytes, ty) in [PNG, WEBP, BMP].into_iter().zip(TYPES) {
        assert!(
            image(
                bytes.to_vec(),
                ty,
                &Limits::parse(r#"{"max_dimension":63}"#).unwrap()
            )
            .is_err()
        );
        assert!(
            image(
                bytes.to_vec(),
                ty,
                &Limits::parse(r#"{"max_pixels":3071}"#).unwrap()
            )
            .is_err()
        );
    }
}

#[test]
fn lossless_webp_uses_pixel_alpha_even_when_the_hint_is_clear() {
    let mut data = vec![];
    let pixels = [14, 72, 205, 137, 0, 0, 0, 255];
    image_webp::WebPEncoder::new(&mut data)
        .encode(&pixels, 2, 1, image_webp::ColorType::Rgba8)
        .unwrap();
    assert_eq!(&data[12..16], b"VP8L");
    assert_eq!(decode(&data, TYPES[1]).unwrap().rgba, pixels);
    data[24] &= !0x10;
    assert_eq!(decode(&data, TYPES[1]).unwrap().rgba, pixels);
}

#[test]
fn png_rejects_bytes_after_the_end_of_the_image() {
    assert!(decode(&[PNG, b"extra"].concat(), TYPES[0]).is_err());
}
