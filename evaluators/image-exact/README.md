# Image Exact

Did the editor rotate the image clockwise and preserve every pixel?
`vigilo/image-exact:0.1.0` is a **Deterministic (Code Scorer)** for edits
with a single correct raster. Use it for rotation, reflection, cropping or
lossless conversion. A visually similar result can fail this test.

## Try it

After database setup, install and test the signed evaluator
from the repository root with your registry configured.

```bash
vigilo evaluator official vigilo/image-exact:0.1.0 install
vigilo evaluator 'vigilo/image-exact:0.1.0' test --input-file evaluators/image-exact/example-input.json
vigilo evaluator 'vigilo/image-exact:0.1.0' test --input-file evaluators/image-exact/example-mismatch.json
```

The first test returns binary `true`. The second turns the image the wrong way
and returns `false`. The [Compose example](https://github.com/agent-vigilo/vigilo/blob/main/example/image-edit/README.md)
runs an actual editor and checks a release gate.

## What counts as a match?

Supply the expected file as `assets.expected.reference`. The evaluator reads
that file and the original HTTP response body. It needs no source file,
prompt, URL or credentials. Set `harness.response.media_type` to the response
format and return that Content-Type with the image bytes.

Both images must have the same dimensions and identical red, green, blue and
alpha values at every coordinate, including fully transparent pixels.
Comparison uses stored orientation and straight RGBA8. Grayscale expands to
equal RGB channels. Opaque pixels have alpha 255. Compression, row padding,
color profiles, EXIF orientation and other display metadata do not change
the comparison. Either side can use any supported format.

| Content-Type | Accepted encoding | Why |
| --- | --- | --- |
| `image/png` | Single frame. Grayscale or indexed at 1, 2, 4 or 8 bits. RGB, grayscale with alpha or RGBA at 8 bits per channel. | Palette and transparency expansion preserve sample values. Reducing 16-bit samples would discard precision. |
| `image/webp` | Single lossless VP8L frame, 8-bit RGB or RGBA | The bitstream must be lossless even when the container carries metadata. |
| `image/bmp` | Uncompressed 24-bit Windows RGB, 40, 108 or 124 byte header, either row direction | RGB triples have unambiguous channel values. Other depths, masks and compression modes are excluded. |

JPEG and lossy WebP can change individual channels. GIF and animated PNG or
WebP need a frame or timing policy. TIFF can contain multiple pages and
sample formats. AVIF requires additional color conversion and precision
rules. SVG needs a renderer and viewport.

A valid dimension or pixel difference is a binary `false`. Missing evidence,
an unsupported type, a mislabeled or corrupt file and a resource limit failure
are errors. The profile owns score normalization and the gate.

## Limits

Set integer values in the evaluator binding's `config` to adjust decoding.
Both checks apply before decoding either image.

| Per image | Default | Hard maximum |
| --- | ---: | ---: |
| `max_dimension` for each side | 4,096 px | 8,192 px |
| `max_pixels` for width × height | 4,194,304 | 16,777,216 |
| RGBA8 bytes derived from the pixel count | 16 MiB | 64 MiB |
| Encoded file or body | 16 MiB | 16 MiB |

For example, `config: {max_dimension: 1024, max_pixels: 786432}` allows
1024 × 768 but rejects 1024 × 1024. The evaluator holds two decoded rasters,
the current encoded image and decoder scratch space. Budget for all of them.
The host reads in blocks of at most 64 KiB.

The nine format combinations in the 48 × 64 test matrix run with the default
64 MiB Wasm memory and 50 million fuel per evaluation. Large images can exhaust
these budgets before reaching the dimension limits. Tune
`runtime.worker.wasm.max_memory_bytes`, `fuel_per_evaluation` and `timeout_ms`
in [System.toml](https://github.com/agent-vigilo/vigilo/blob/main/System.toml) for the workload. The host also enforces
[asset limits](https://agentvigilo.com/docs/configuration/system-toml#case-asset-limits).
Buffered responses and local response fixtures allow 4 MiB. Larger HTTP
responses require explicit streamed capture and a matching byte budget.

## Optional collections

Select [one collection](https://github.com/agent-vigilo/vigilo/blob/main/example/image-edit/bundled.yaml) in the dataset.
Omit `collections` from that entry for all eight cases. Omit `cases.bundled`
entirely to run just your own cases. The example profile sends `input.prompt`
and `assets.input.source` to the editor.

| Collection | Cases | Operation |
| --- | ---: | --- |
| `rotation` | 3 | 90°, 180° and 270° clockwise |
| `reflection` | 2 | Horizontal and vertical flips |
| `cropping` | 2 | A central strip and a lower corner, using zero-based coordinates from the top left |
| `identity` | 1 | Preserve the original pixels |
