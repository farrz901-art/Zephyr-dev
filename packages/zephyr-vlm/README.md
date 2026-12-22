# zephyr-vlm

package: zephyr-vlm

phase: P6K-VLM-PACKAGE-SKELETON1-FIX1

status: inert uv-compatible skeleton only

This package skeleton includes minimal package metadata because the root workspace uses
`members = ["packages/*"]`, which requires each package directory to include its own
`pyproject.toml`.

The package pyproject exists only for workspace compatibility. There is no root dependency wiring.

Boundary assertions:
- no runtime
- no worker
- no provider adapter
- no model download
- no dependencies
- no optional dependencies
- no scripts or entrypoints
- no GPU runtime
- no provider calls
- no red-team or eval runtime

Future package registration and wiring remains separate.
Future runtime implementation remains separate.
Future dependency, GPU, and model work remains separate.
