# Sources, originality and licensing

## Originality

Halyard — its name, protocol implementation, task statement, starter module,
synthetic workload, hidden contract tests, fault proxy, chaos scenarios,
rubric, harness and documentation — was written from scratch for this task
package. No code, text, data or test was copied from a third-party repository.
The consensus design follows the publicly documented Raft ideas (leader
election, term-based log replication, commitment by majority, applying entries
in order); the implementation, API, wire format and tests are original.

## Data

All data is synthetic and generated deterministically from fixed seeds:
4096 keys named `k0000`..`k4095` with values `v0000`..`v4095`, and 24000
seeded key selections. No production logs, user data, credentials, personal
information or third-party datasets are used.

## Licenses

- Source code, tests, harness, benchmark and reference patch: MIT (see
  `LICENSE` and `licenses/LICENSE-MIT`).
- Task statement, README, rubric and documentation: CC BY 4.0 (see
  `licenses/CC-BY-4.0.txt`). AI model training, evaluation, adaptation and
  redistribution are expressly permitted.
- Go 1.24 toolchain and the `golang:1.24-bookworm` base image: only external
  build dependencies. Their license text is reproduced in
  `licenses/Go-LICENSE.txt`; see `THIRD_PARTY.md` for the component table,
  versions and the boundary of the model-trial output.

## AI model trial

`evidence/model-trial/` records an independent timed attempt by a mainstream
model given only `instruction.md` and `environment/` in an isolated sandbox.
The model's answer is archived as evidence only and is not merged into the
task sources; its own terms continue to apply to that output.
