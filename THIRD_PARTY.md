# Third-party components and external tools

The task package is self-contained Go source. `environment/go.mod` and
`tests/go.mod` depend only on the Go standard library and on the local module
`halyard` (via a `replace` directive); there are no third-party code
dependencies to vendor.

External components used to build and evaluate the package (not redistributed
as task source):

| Component | Version / origin | Role | License | License text |
| --- | --- | --- | --- | --- |
| Go toolchain | go1.24.13 linux/amd64, https://go.dev/dl/ | compile, test, gofmt, go vet, race detector | BSD-3-Clause | `licenses/Go-LICENSE.txt` |
| `golang:1.24-bookworm` container image | official Go Docker image, Debian 12 "bookworm" userland, GCC 12 | frozen 4-core / 2 GiB offline evaluation image; `gcc` is present for `-race` | Go toolchain BSD-3-Clause; Debian components under their own licenses | Go text in `licenses/Go-LICENSE.txt` |
| DeepSeek-V4.1-Flash output | `evidence/model-trial/` only | archived blind-trial evidence, not part of the task sources | provider terms continue to apply | n/a |

The Debian userland tools inside the base image (gcc, libc, coreutils, ...) are
used only inside the evaluation container and are not redistributed in this
repository; their copyright and license texts ship inside the image under
`/usr/share/doc/*/copyright`. No third-party benchmark, consensus library,
dataset, image or font is included.
