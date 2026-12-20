//go:build unix

package qlog

import (
	"os"
	"syscall"
)

type diagnosticStderr struct{ file *os.File }

// Go raises SIGPIPE on a broken stdout/stderr pipe. Write each rate-limited
// diagnostic through a temporary descriptor so the same failure returns EPIPE
// without changing the host's signal handlers or keeping a pipe alive at idle.
func (s diagnosticStderr) Write(p []byte) (int, error) {
	conn, err := s.file.SyscallConn()
	if err != nil {
		return 0, err
	}
	var fd int
	var dupErr error
	if err := conn.Control(func(src uintptr) {
		syscall.ForkLock.RLock()
		defer syscall.ForkLock.RUnlock()
		fd, dupErr = syscall.Dup(int(src))
		if dupErr == nil {
			syscall.CloseOnExec(fd)
		}
	}); err != nil {
		return 0, err
	}
	if dupErr != nil {
		return 0, dupErr
	}
	f := os.NewFile(uintptr(fd), "qlog stderr")
	defer f.Close()
	if fd <= 2 { // A standard descriptor was closed by the host.
		return 0, os.ErrInvalid
	}
	return f.Write(p)
}
