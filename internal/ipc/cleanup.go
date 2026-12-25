package ipc

import (
	"errors"
	"os"
)

// IsFIFO reports whether path exists and is a named pipe (FIFO).
func IsFIFO(path string) bool {
	info, err := os.Stat(path)
	if err != nil {
		return false
	}
	return info.Mode()&os.ModeNamedPipe != 0
}

// RemoveFIFO removes a FIFO file from the filesystem.
// It is idempotent and returns nil if the file was already removed.
func RemoveFIFO(path string) error {
	if path == "" {
		return nil
	}
	err := os.Remove(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// CloseAndRemove closes f (if non-nil) and removes its FIFO path.
func CloseAndRemove(f *os.File, path string) error {
	var closeErr error
	if f != nil {
		err := f.Close()
		if err != nil && !errors.Is(err, os.ErrClosed) {
			closeErr = err
		}
	}
	removeErr := RemoveFIFO(path)
	if closeErr != nil {
		return closeErr
	}
	return removeErr
}
