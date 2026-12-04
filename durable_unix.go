//go:build unix

package remotewrite

import (
	"errors"
	"os"
	"syscall"
)

// syncDirBestEffort flushes directory metadata where the filesystem supports it.
func syncDirBestEffort(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	if err := file.Sync(); err != nil {
		if errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.ENOTSUP) {
			return nil
		}
		return err
	}
	return nil
}
