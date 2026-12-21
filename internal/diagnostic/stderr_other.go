//go:build !unix

package diagnostic

import "os"

type Stderr struct{ *os.File }
