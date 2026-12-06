module github.com/htcondor/htcondordb/archivedropbox

go 1.26.0

// The packaged builds (Makefile rpm-build, release.yml) build this module with
// GOEXPERIMENT=simd alongside the daemon, and classad/collections/vm's arm64
// engine needs simd/archsimd from Go 1.27 -- on an older toolchain the build
// fails inside that dependency. Minimum, not a pin: see the note in ../go.mod.
toolchain go1.27.0

require (
	github.com/PelicanPlatform/classad v0.49.1-0.20261206003051-9baa3e60d970
	github.com/PelicanPlatform/classad/db v0.49.1-0.20261206003051-9baa3e60d970
	github.com/PelicanPlatform/classad/dbrpc v0.49.1-0.20261206003051-9baa3e60d970
	github.com/htcondor/cedar v0.7.17
	github.com/htcondor/golang-htcondor v0.26.1
	github.com/htcondor/htcondordb v0.0.0
)

require (
	github.com/PelicanPlatform/classad/collections v0.49.1-0.20261206003051-9baa3e60d970 // indirect
	github.com/RoaringBitmap/roaring/v2 v2.29.0 // indirect
	github.com/bbockelm/gosssd v0.0.4 // indirect
	github.com/bits-and-blooms/bitset v1.24.4 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/dgraph-io/ristretto/v2 v2.4.2 // indirect
	github.com/dustin/go-humanize v1.1.0 // indirect
	github.com/golang-jwt/jwt/v5 v5.3.1 // indirect
	github.com/hashicorp/go-uuid v1.0.3 // indirect
	github.com/jcmturner/aescts/v2 v2.0.0 // indirect
	github.com/jcmturner/dnsutils/v2 v2.0.0 // indirect
	github.com/jcmturner/gofork v1.7.6 // indirect
	github.com/jcmturner/goidentity/v6 v6.0.1 // indirect
	github.com/jcmturner/gokrb5/v8 v8.4.4 // indirect
	github.com/jcmturner/rpc/v2 v2.0.3 // indirect
	github.com/klauspost/compress v1.20.5 // indirect
	github.com/mschoch/smat v0.2.0 // indirect
	github.com/pkg/errors v0.9.1 // indirect
	github.com/tidwall/btree v1.8.1 // indirect
	golang.org/x/crypto v0.59.0 // indirect
	golang.org/x/net v0.62.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/time v0.15.0 // indirect
)

// dropboxframe, the framed batch format, is shared with the restore path in the main module.
// A relative replace (the same pattern grafana/go.mod uses) keeps one copy of the format with no
// tag to hold in step. The dependency runs one way only: nothing in the main module may import
// this one.
replace github.com/htcondor/htcondordb => ../
