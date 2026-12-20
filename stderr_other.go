//go:build !unix

package qlog

import "os"

type diagnosticStderr struct{ *os.File }
