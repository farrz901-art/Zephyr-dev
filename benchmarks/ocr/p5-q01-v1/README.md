# P5-Q01 Minimal OCR Benchmark Corpus

This versioned corpus is the first portable OCR metric baseline for the Kernel-P route. It is
project-generated, deliberately small, and intended to verify metric and evidence behavior rather
than establish provider quality authority.

## Scope

- Three selected English fixtures: clean invoice-like text, clean prose, and mildly degraded
  numeric text.
- Independent exact-text ground truth with explicit numeric token annotations.
- CER, WER, numeric token exact-match, and numeric sequence exact-match metrics.
- A fixed prediction fixture that intentionally contains text and numeric errors so metric
  sensitivity is testable without an OCR model, network, or external runtime assets.
- SHA-256 binding from corpus manifest to decoded PNG bytes and ground-truth files.

Image assets are checked in as strict base64-encoded PNG files so the corpus stays textual and
portable. The benchmark loader decodes the bytes, validates PNG chunk CRCs, closed color modes,
non-interlaced scanline length/filter semantics, dimensions, bounded decoded image data, and the
decoded-byte hash. The degraded fixture additionally proves an 8-bit grayscale, multi-level,
bounded low-contrast pixel profile. Those decoded bytes can be supplied unchanged to the accepted
P5-G02 candidate gate in a separately authorized observed-runtime run.

An observed-runtime report requires a complete G02 request/result observation. Q01 reuses G02's
four-plane binding validator; a detached or hand-built candidate mapping cannot establish observed
runtime evidence.

## Reproduction

From the repository root:

```text
uv run --locked --no-sync python -m zephyr_ingest.testing.p5_ocr_benchmark \
  --predictions benchmarks/ocr/p5-q01-v1/predictions/metric_fixture.json \
  --output <output-dir>/p5_q01_ocr_report.json
```

The checked-in golden report is `expected/metric_fixture_report.json`. It contains hashes and
metrics, not OCR text or local paths.

## Nonclaims

This corpus does not define acceptance thresholds, prove PaddleOCR or any other provider quality,
select a default OCR provider, cover Chinese/layout/table/handwriting quality, or establish
production OCR readiness. Those require larger versioned corpora and explicit later quality gates.
