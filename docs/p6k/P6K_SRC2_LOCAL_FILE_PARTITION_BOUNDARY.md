# P6K-SRC2 Local File Partition Boundary

SRC2 follows SRC1 because SRC1 already introduced safe local `.txt` and `.md` reading as `text_documents`, but it deliberately did not introduce a file-artifact-to-`partition_elements` boundary. SRC2 adds that missing boundary without widening Zephyr into a general document parsing or OCR runtime.

SRC2 introduces:

- `LocalFileArtifactV1` for safe local text/markdown file evidence
- `FilePartitionResultV1` for safe local file to `partition_elements`
- `file_partition_payload.json` and `file_partition_manifest.json`
- mapping from file partition output into `PipelineInputArtifactV1 artifact_kind=partition_elements`

Supported file types are intentionally narrow:

- `.txt`
- `.md`
- `.markdown`

Unsupported and deferred file types are rejected:

- `pdf`
- `png`
- `jpg`
- `jpeg`
- `docx`
- `xlsx`
- `pptx`

SRC2 does not add OCR, PaddleOCR, Tesseract, Unstructured hi_res production behavior, network access, credentials, or a source connector platform. It does not silently coerce binary files into text and it does not allow unsupported document types to enter the partition path.

The safe partition runtime is intentionally narrow. `.txt` files are partitioned into paragraph-like `NarrativeText` elements. Markdown files preserve simple headings as `Title`, simple list items as `ListItem`, and plain paragraphs as `NarrativeText`. SRC2 does not render markdown, does not convert HTML, and does not add hidden chunking, embedding, staging, or destination execution.

Safe SRC2 outputs can feed PIPE2 and then PIPE1 explicitly:

- `local .txt -> LocalFileArtifactV1 -> partition_elements -> chunker -> deterministic_local -> vector_stager -> local_vector`
- `local .md -> LocalFileArtifactV1 -> partition_elements -> chunker -> fake_semantic -> vector_stager -> fake_remote_vector`

SRC2 keeps workflow execution separate. Compiled workflows remain `executable=false`, PIPE2 remains only a bridge to `PipelineRunSpecV1`, and PIPE1 remains the only local executor boundary used in the demo paths.

Next phases:

- `P6K-PIPE3 controlled workflow runner boundary`
- `P6K-SRC3 binary document partition planning gate`
- `P6K-OCR2 Docker OCR worker planning gate`
- `P6K-VEC3 live Weaviate hardening`
