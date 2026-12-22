# Local Fixture Quarantine

This directory is not a registered benchmark corpus and is not test source truth.

Files copied into this directory are ignored by Git unless separately authorized and registered.
In particular, the local `example-docs/` tree may contain third-party sample documents whose
origin, license, split, and update policy have not been reconciled by Kernel-P.

Rules:

- owner: `Kernel-P-Phase6-DATA01`
- current status: `local_only_unregistered_corpus`
- CI authority: none
- benchmark authority: none
- parser-quality authority: none
- tests must not require ignored files from this directory
- every future tracked corpus must record source URL, license, version, split, hashes, owner, and
  update procedure before use
- generated outputs must be written under an ignored temporary/output directory, not beside input
  fixtures

The tracked `README.md` is the only current repository artifact in this directory.
