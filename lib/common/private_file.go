package common

import (
	"io"
	"os"
	"path/filepath"
)

// WritePrivateFile creates a new owner-only file in the destination directory.
// The old file stays intact if encoding, writing, syncing or closing fails.
func WritePrivateFile(path string, write func(io.Writer) error) error {
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	name := f.Name()
	defer func() {
		if f != nil {
			_ = f.Close()
		}
		if name != "" {
			_ = os.Remove(name)
		}
	}()
	if err = write(f); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	err = f.Close()
	f = nil
	if err != nil {
		return err
	}
	if err = os.Rename(name, path); err != nil {
		return err
	}
	name = ""
	return nil
}
