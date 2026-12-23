//! Synthetic still images use the same opaque RGB channels in all three
//! containers. A standard MP4 free box grows the existing four-frame clip
//! without changing its presentation. No external codecs or files are needed.

use anyhow::Result;
pub(super) const SEED: &[u8] = include_bytes!("../../../../tests/fixtures/media/pattern.mp4");

pub(super) fn clip(size: usize) -> Vec<u8> {
    let mut data = SEED.to_vec();
    let free = size - SEED.len();
    assert!(free >= 8);
    data.extend_from_slice(&(free as u32).to_be_bytes());
    data.extend_from_slice(b"free");
    data.resize(size, 0);
    data
}

pub(super) fn image(media: &str, w: u32, h: u32, solid: bool, edit: bool) -> Result<Vec<u8>> {
    let mut pixels = vec![255; w as usize * h as usize * 4];
    if !solid {
        for (i, pixel) in pixels.as_chunks_mut::<4>().0.iter_mut().enumerate() {
            let x = (i % w as usize) as u8;
            let y = (i / w as usize) as u8;
            pixel[..3].copy_from_slice(&[x, y, x ^ y]);
        }
    }
    if edit {
        pixels[0] ^= 1;
    }
    let mut bytes = Vec::new();
    match media {
        "image/png" => {
            let mut encoder = png::Encoder::new(&mut bytes, w, h);
            encoder.set_color(png::ColorType::Rgba);
            encoder.set_depth(png::BitDepth::Eight);
            encoder.set_compression(if solid || w > 4096 {
                png::Compression::Balanced
            } else {
                png::Compression::Fast
            });
            encoder.set_filter(if solid {
                png::Filter::NoFilter
            } else {
                png::Filter::Sub
            });
            let mut writer = encoder.write_header()?;
            writer.write_image_data(&pixels)?;
            writer.finish()?;
        }
        "image/webp" => image_webp::WebPEncoder::new(&mut bytes).encode(
            &pixels,
            w,
            h,
            image_webp::ColorType::Rgba8,
        )?,
        "image/bmp" => {
            let stride = (w * 3).next_multiple_of(4);
            let size = 54 + stride * h;
            bytes.resize(size as usize, 0);
            bytes[..2].copy_from_slice(b"BM");
            for (pos, n) in [
                (2, size),
                (10, 54),
                (14, 40),
                (18, w),
                (22, h),
                (26, 0x180001),
                (34, stride * h),
            ] {
                bytes[pos..pos + 4].copy_from_slice(&n.to_le_bytes());
            }
            for (row, target) in pixels
                .chunks_exact(w as usize * 4)
                .rev()
                .zip(bytes[54..].chunks_exact_mut(stride as usize))
            {
                for (p, bgr) in row
                    .as_chunks::<4>()
                    .0
                    .iter()
                    .zip(target.as_chunks_mut::<3>().0)
                {
                    bgr.copy_from_slice(&[p[2], p[1], p[0]]);
                }
            }
        }
        _ => unreachable!(),
    }
    Ok(bytes)
}

/// Add an ancillary chunk before IEND to vary encoded reply size while
/// keeping the reference, pixel count and decoded content unchanged.
pub(super) fn pad_png(bytes: &mut Vec<u8>, target: usize) {
    let end = bytes.split_off(bytes.len() - 12);
    let payload = target - bytes.len() - 24;
    bytes.extend_from_slice(&(payload as u32).to_be_bytes());
    let pos = bytes.len();
    bytes.extend_from_slice(b"vpAg");
    bytes.resize(bytes.len() + payload, 0);
    let mut crc = flate2::Crc::new();
    crc.update(&bytes[pos..]);
    bytes.extend_from_slice(&crc.sum().to_be_bytes());
    bytes.extend_from_slice(&end);
    assert_eq!(bytes.len(), target);
}
