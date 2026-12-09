# Local compatibility patch

Source: github.com/SermoDigital/jose at 803625baeddc
(v0.9.2-0.20180104203859-803625baeddc), copied from the checksum-verified Go module cache.
The upstream license and tests are retained.

Removed the package init function registering crypto.Hash(0) and its unused dummy
hasher in crypto/none.go. Hash zero is not a supported algorithm; Go 1.27 rejects
its registration and panics before the collector can start. The none signing
method does not hash anything and remains in the existing JWS method table.
RSA signing and verification (used by ASAP) are unchanged. No new token algorithm
is accepted by this patch.

The collector builder manifest installs this replacement in its
generated go.mod. The ASAP module also has a replacement for standalone tests.
Remove this copy when the ASAP dependency no longer imports the old library.

The signing-method registry tests use SHA256 instead of registering hash zero
as a dummy hasher; they still check registration, lookup and removal.
