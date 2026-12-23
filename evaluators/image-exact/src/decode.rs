//! Validate container, dimensions and precision before allocating pixel buffers.
//! Decode one still at a time in stored orientation, with unassociated RGBA8.
//! Color profiles and other display metadata do not alter channel values.
use std::io::Cursor;

use serde::Deserialize;
pub const TYPES: [&str; 3] = ["image/png", "image/webp", "image/bmp"];
type Result<T> = std::result::Result<T, &'static str>;

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    max_dimension: u32,
    max_pixels: u32,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_dimension: 4096,
            max_pixels: 4_194_304,
        }
    }
}
impl Limits {
    pub fn parse(raw: &str) -> Result<Self> {
        let limits: Self = serde_json::from_str(raw)
            .map_err(|_| "expected numeric max_dimension and max_pixels")?;
        if !(1..=8192).contains(&limits.max_dimension)
            || !(1..=16_777_216).contains(&limits.max_pixels)
        {
            return Err("image limits outside supported range");
        }
        Ok(limits)
    }
    fn pixels(&self, w: u32, h: u32) -> Result<usize> {
        if w == 0 || h == 0 || w.max(h) > self.max_dimension || w * h > self.max_pixels {
            return Err("invalid or oversized image dimensions");
        }
        Ok((w * h) as usize)
    }
}

#[derive(PartialEq, Eq)]
pub struct Image {
    w: u32,
    h: u32,
    rgba: Vec<u8>,
}

pub fn image(mut data: Vec<u8>, media: &str, limits: &Limits) -> Result<Image> {
    match media.to_ascii_lowercase().as_str() {
        "image/png" => png_image(&data, limits),
        "image/webp" => webp(&mut data, limits),
        "image/bmp" => bmp(&data, limits),
        _ => Err("expected PNG, lossless WebP or 24-bit BMP"),
    }
}

fn buffer(n: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(n)
        .map_err(|_| "insufficient pixel memory")?;
    bytes.resize(n, 0);
    Ok(bytes)
}

/// Expand in reverse order so the decoder and normalized pixels use one allocation.
fn expand(mut raw: Vec<u8>, w: u32, h: u32, channels: usize) -> Result<Image> {
    let pixels = (w * h) as usize;
    if !(1..=4).contains(&channels) || raw.len() != pixels * 4 {
        return Err("invalid channel count");
    }
    if channels != 4 {
        for i in (0..pixels).rev() {
            let pos = i * channels;
            let v = raw[pos];
            let pixel = match channels {
                1 => [v, v, v, 255],
                2 => [v, v, v, raw[pos + 1]],
                _ => [v, raw[pos + 1], raw[pos + 2], 255],
            };
            raw[4 * i..4 * i + 4].copy_from_slice(&pixel);
        }
    }
    Ok(Image { w, h, rgba: raw })
}
fn png_image(data: &[u8], limits: &Limits) -> Result<Image> {
    const INVALID: &str = "invalid PNG";
    let mut options = png::DecodeOptions::default();
    options.set_skip_ancillary_crc_failures(false);
    let mut source = Cursor::new(data);
    let mut decoder = png::Decoder::new_with_options(&mut source, options);
    decoder.set_limits(png::Limits { bytes: 8 << 20 });
    decoder.set_ignore_text_chunk(true);
    decoder.set_ignore_iccp_chunk(true);
    decoder.set_transformations(png::Transformations::EXPAND);
    let header = decoder.read_header_info().map_err(|_| INVALID)?;
    let (w, h) = (header.width, header.height);
    let pixels = limits.pixels(w, h)?;
    if header.bit_depth == png::BitDepth::Sixteen {
        return Err("16-bit PNG would lose precision");
    }
    let mut reader = decoder.read_info().map_err(|_| INVALID)?;
    if reader.info().animation_control.is_some() || reader.info().frame_control.is_some() {
        return Err("animated PNG");
    }
    let mut bytes = buffer(pixels * 4)?;
    let out = reader.next_frame(&mut bytes).map_err(|_| INVALID)?;
    reader.finish().map_err(|_| INVALID)?;
    drop(reader);
    if source.position() != data.len() as u64
        || out.bit_depth != png::BitDepth::Eight
        || out.color_type == png::ColorType::Indexed
        || (out.width, out.height) != (w, h)
    {
        return Err(INVALID);
    }
    expand(bytes, w, h, out.color_type.samples())
}

fn word(data: &[u8], i: usize) -> Result<u32> {
    let b = data.get(i..i + 4).ok_or("truncated image header")?;
    Ok(u32::from_le_bytes(b.try_into().unwrap()))
}

/// Inspect every chunk. An extended container can carry metadata, animation
/// or a lossy bitstream regardless of its HTTP media type.
fn webp(data: &mut [u8], limits: &Limits) -> Result<Image> {
    const INVALID: &str = "invalid lossless WebP";
    if data.len() < 20
        || &data[..4] != b"RIFF"
        || &data[8..12] != b"WEBP"
        || word(data, 4)? as usize != data.len() - 8
    {
        return Err(INVALID);
    }
    let mut stream = None;
    let mut chunks = &data[12..];
    while !chunks.is_empty() {
        let n = word(chunks, 4)? as usize;
        if n > chunks.len() - 8 {
            return Err(INVALID);
        }
        match &chunks[..4] {
            b"VP8L" if stream.is_none() && n >= 5 && chunks[8] == 0x2f => {
                let bits = word(chunks, 9)?;
                let size = ((bits & 0x3fff) + 1, ((bits >> 14) & 0x3fff) + 1);
                limits.pixels(size.0, size.1)?;
                stream = Some(size);
            }
            b"VP8L" | b"VP8 " | b"ALPH" | b"ANIM" | b"ANMF" => {
                return Err("expected one lossless WebP frame");
            }
            b"VP8X" if chunks.len() != data.len() - 12 || n != 10 || chunks[8] & 2 != 0 => {
                return Err(INVALID);
            }
            _ => {}
        }
        chunks = chunks.get(8 + n + (n & 1)..).ok_or(INVALID)?;
    }
    let (w, h) = stream.ok_or(INVALID)?;
    // VP8L alpha_used is only a hint. The decoder otherwise discards
    // alpha when converting to RGB. Request RGBA in our private input
    // buffer without changing the compressed pixels or stored evidence.
    match &data[12..16] {
        b"VP8L" => data[24] |= 0x10,
        b"VP8X" => data[20] |= 0x10,
        _ => return Err(INVALID),
    }
    let mut decoder = image_webp::WebPDecoder::new(Cursor::new(data)).map_err(|_| INVALID)?;
    if decoder.is_lossy() || decoder.is_animated() || decoder.dimensions() != (w, h) {
        return Err(INVALID);
    }
    let pixels = limits.pixels(w, h)?;

    let mut bytes = buffer(pixels * 4)?;
    decoder.read_image(&mut bytes).map_err(|_| INVALID)?;
    Ok(Image { w, h, rgba: bytes })
}

/// Only Windows RGB triples, with 4-byte row padding and either scan direction.
fn bmp(data: &[u8], limits: &Limits) -> Result<Image> {
    const INVALID: &str = "invalid uncompressed 24-bit BMP";
    if data.len() < 54
        || &data[..2] != b"BM"
        || word(data, 2)? as usize != data.len()
        || !matches!(word(data, 14)?, 40 | 108 | 124)
        || word(data, 26)? != 0x00180001
        || word(data, 30)? != 0
    {
        return Err(INVALID);
    }
    let w = word(data, 18)?;
    let height = word(data, 22)? as i32;
    let h = height.unsigned_abs();
    let pixels = limits.pixels(w, h)?;
    let offset = word(data, 10)? as usize;
    let stride = (w as usize * 3).next_multiple_of(4);
    let size = stride * h as usize;
    let declared = word(data, 34)? as usize;
    if offset < 14 + word(data, 14)? as usize
        || offset > data.len()
        || size > data.len() - offset
        || (declared != 0 && declared != size)
    {
        return Err(INVALID);
    }
    let mut rgba = buffer(pixels * 4)?;
    for (y, row) in rgba.chunks_exact_mut(w as usize * 4).enumerate() {
        let index = if height < 0 { y } else { h as usize - 1 - y };
        let start = offset + index * stride;
        for (out, bgr) in row
            .as_chunks_mut::<4>()
            .0
            .iter_mut()
            .zip(data[start..start + stride].as_chunks::<3>().0)
        {
            out.copy_from_slice(&[bgr[2], bgr[1], bgr[0], 255]);
        }
    }
    Ok(Image { w, h, rgba })
}
#[cfg(test)]
mod tests;
