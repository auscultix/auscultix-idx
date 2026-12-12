package dsl

import (
	"encoding/base64"
	"strings"
)

// BlobTextPrefix marks a byte string stored as text: the prefix (an invisible separator and
// "blob:") followed by standard base64. The engine has no byte type; clients that need BLOB
// columns store them this way, and LENGTH and TYPEOF then answer as SQLite does for a BLOB.
const BlobTextPrefix = "\u2063blob:"

// blobLen reports the byte length of a value in BlobTextPrefix form.
func blobLen(s string) (int, bool) {
	if !strings.HasPrefix(s, BlobTextPrefix) {
		return 0, false
	}
	b64 := s[len(BlobTextPrefix):]
	if n, err := base64.StdEncoding.DecodeString(b64); err == nil {
		return len(n), true
	}
	return 0, false
}
