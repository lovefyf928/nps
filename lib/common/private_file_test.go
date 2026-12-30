package common

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestPrivateFileReplacement(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "settings")
	if err := os.WriteFile(path, []byte("old"), 0644); err != nil {
		t.Fatal(err)
	}
	failure := errors.New("interrupted write")
	for _, fail := range []bool{true, false} {
		err := WritePrivateFile(path, func(w io.Writer) error {
			if _, err := io.WriteString(w, "new"); err != nil {
				return err
			}
			if fail {
				return failure
			}
			return nil
		})
		want := "new"
		if fail {
			want = "old"
			if !errors.Is(err, failure) {
				t.Fatal("write failure was hidden")
			}
		} else if err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(path)
		if err != nil || string(b) != want {
			t.Fatalf("unexpected file contents after replacement, fail=%v", fail)
		}
		if list, err := os.ReadDir(dir); err != nil || len(list) != 1 {
			t.Fatal("temporary file not cleaned up")
		}
	}
	info, err := os.Stat(path)
	if err != nil || (!IsWindows() && info.Mode().Perm() != 0600) {
		t.Fatal("expected owner-only file permissions")
	}
}
