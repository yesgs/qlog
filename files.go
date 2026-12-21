package qlog

import (
	"os"

	"github.com/yesgs/qlog/internal/segment"
)

func openLogFile(path string) (diskFile, error) {
	f, err := segment.Open(path)
	if err != nil {
		return nil, err
	}
	return f, nil
}
func sealLogFile(path string) error                          { return segment.Seal(path) }
func removeEmptyLogFile(path string, info os.FileInfo) error { return segment.RemoveEmpty(path, info) }
