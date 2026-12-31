package install

import (
	"os"
	"path/filepath"
	"testing"

	"ehang.io/nps/lib/common"
)

func TestInstallConfigPreservesExistingFiles(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "package")
	dest := filepath.Join(root, "conf")
	if err := installConfig(source, dest); err == nil {
		t.Fatal("a missing source must be reported")
	}
	if list, err := os.ReadDir(root); err != nil || len(list) != 0 {
		t.Fatal("failed installation left a partial configuration")
	}
	if err := os.MkdirAll(filepath.Join(source, "nested"), 0755); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"nps.conf", "nested/clients.json"} {
		if err := os.WriteFile(filepath.Join(source, path), []byte("default"), 0644); err != nil {
			t.Fatal(err)
		}
	}
	if err := installConfig(source, dest); err != nil {
		t.Fatal(err)
	}
	for path, mode := range map[string]os.FileMode{".": 0700, "nested": 0700, "nps.conf": 0600, "nested/clients.json": 0600} {
		checkMode(t, filepath.Join(dest, path), mode)
	}
	live := filepath.Join(dest, "nps.conf")
	if err := os.WriteFile(live, []byte("local settings"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := installConfig(source, dest); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(live); err != nil || string(b) != "local settings" {
		t.Fatal("reinstall replaced local settings")
	}
	web := filepath.Join(root, "web")
	if err := CopyDir(source, web); err != nil {
		t.Fatal(err)
	}
	checkMode(t, filepath.Join(web, "nested"), 0755)
	checkMode(t, filepath.Join(web, "nested/clients.json"), 0644)
}

func TestInstallBinaryCopy(t *testing.T) {
	root := t.TempDir()
	src := filepath.Join(root, "npc")
	if err := os.WriteFile(src, []byte("binary"), 0755); err != nil {
		t.Fatal(err)
	}
	for _, dest := range []string{src, filepath.Join(root, "bin", "npc")} {
		if n, err := copyFile(src, dest); err != nil || n != 6 {
			t.Fatalf("copy: %d %v", n, err)
		}
		if b, err := os.ReadFile(dest); err != nil || string(b) != "binary" {
			t.Fatal("binary was changed during copy")
		}
	}
}

func checkMode(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if !common.IsWindows() && info.Mode().Perm() != want {
		t.Errorf("mode for %s: got %o, want %o", path, info.Mode().Perm(), want)
	}
}
