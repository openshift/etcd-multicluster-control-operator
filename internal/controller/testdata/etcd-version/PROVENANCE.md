# Release `etcd --version` captures (#15)

Each `<release>.<arch>.version` file is the verbatim standard output of
`etcd --version`, run from the etcd operand image of one OpenShift release
payload on `linux/<arch>`. The #15 integrated review captured the files
(seven releases × amd64/arm64: 4.20.46, 4.20.49, 4.22.22, 4.22.25,
4.22.27, 5.0.4 and 5.0.6) and copied them here byte for byte. They match
the member operator's `pkg/etcdbinary/testdata/release/` copy.

This module keeps its own copy because it must build and test when checked
out alone. `go test` reads `vendor/`, and vendoring never carries another
module's testdata. The captures are frozen text. The controller specs feed
them, unmodified, as the termination message of the version canary and the
tuning-flag probe pods. They are read by the same code paths that read a
real plane's pods. No test resolves an image reference or contacts a
registry.
