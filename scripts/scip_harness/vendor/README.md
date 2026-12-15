# Vendored SCIP and SemanticDB schemas

| File                 | What it is                                        | sha256                                                             |
| -------------------- | ------------------------------------------------- | ------------------------------------------------------------------ |
| `scip.proto`         | upstream schema, unmodified                       | `b38021b65ef90cbbf6af9c829ff75192859ad9b5da05439ef154bea4ceb2bf03` |
| `scip_pb2.py`        | `protoc --python_out` output for `scip.proto`     | `70c8e8d5884ea4fb29993bced28c1922cd780ad617793981366cc2ce9f0250a9` |
| `semanticdb.proto`   | upstream schema, scalapb options removed          | `6babacab577547f497c0b181731ba949913644393c6a166c6dde11df9d08ad86` |
| `semanticdb_pb2.py`  | `protoc --python_out` output for `semanticdb.proto` | `5fca568be4343e4b3dedc439660ba7a01f66f541b540ce6915db449e7248fe22` |

SCIP:

- Upstream: https://github.com/scip-code/scip (formerly `sourcegraph/scip`),
  tag `v0.10.0`, commit `1c2b6db7e560d5233c944f36e4ac1377cc6963fc`, file
  `scip.proto`.
- License: Apache-2.0 (upstream `LICENSE`), the same as this repository.
- Local modifications: none to either file.

SemanticDB:

- Upstream: https://github.com/scalameta/scalameta, main, commit
  `eb1ee293d8b6efecc74f71929c0aa887c4996bcb`, file
  `semanticdb/semanticdb/shared/src/main/proto/semanticdb.proto`.
- License: BSD-3-Clause (upstream `LICENSE.md`); its text is in
  `THIRD_PARTY_NOTICES`.
- Local modifications: the `import "scalapb/scalapb.proto"` line and the
  file-level scalapb options are removed — protoc cannot resolve them without
  the ScalaPB plugin, and they change no field number, so the bindings are
  the same as upstream's schema.

Generator for both: protoc 35.1 (the release archive, sha256-pinned per
platform in `regenerate.sh`). Its Python gencode is "Protobuf Python
Version: 7.35.1", so the protobuf runtime must be 7.x at 7.35.1 or later
(the `scip` extra in `pyproject.toml`).

Never edit a `_pb2.py` file by hand, and keep formatters and linters off this
directory (`pyproject.toml` and `.prettierignore` exclude it). To update:

```bash
curl -sSfL -o scripts/scip_harness/vendor/scip.proto \
  https://raw.githubusercontent.com/scip-code/scip/<tag>/scip.proto
curl -sSfL -o scripts/scip_harness/vendor/semanticdb.proto \
  https://raw.githubusercontent.com/scalameta/scalameta/<commit>/semanticdb/semanticdb/shared/src/main/proto/semanticdb.proto
# then remove the scalapb import and file options from semanticdb.proto
scripts/scip_harness/vendor/regenerate.sh          # writes the _pb2.py files
scripts/scip_harness/vendor/regenerate.sh --check  # exit 1 when stale
```

then update the tags, commits and checksums above;
`tests/unit/test_scip_vendor.py` compares them with the files.
