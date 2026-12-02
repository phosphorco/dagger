package core

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func linkOwnModTime(t *testing.T, path string) time.Time {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		t.Fatal(err)
	}
	return time.Unix(st.Mtim.Unix())
}

func TestSetTreeTimesNeverReachesAnAbsoluteSymlinkTarget(t *testing.T) {
	outside := t.TempDir()
	sentinel := filepath.Join(outside, "sentinel")
	if err := os.WriteFile(sentinel, []byte("engine state"), 0o644); err != nil {
		t.Fatal(err)
	}
	original := time.Unix(1_700_000_000, 0)
	if err := os.Chtimes(sentinel, original, original); err != nil {
		t.Fatal(err)
	}

	tree := t.TempDir()
	if err := os.WriteFile(filepath.Join(tree, "file"), []byte("content"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(sentinel, filepath.Join(tree, "absolute")); err != nil {
		t.Fatal(err)
	}

	stamp := time.Unix(0, 0)
	if err := setTreeTimes(tree, stamp); err != nil {
		t.Fatal(err)
	}

	if got := linkOwnModTime(t, sentinel); !got.Equal(original) {
		t.Fatalf("a symlink target outside the tree changed: mtime %v, want %v", got, original)
	}
	for _, name := range []string{"file", "absolute"} {
		if got := linkOwnModTime(t, filepath.Join(tree, name)); !got.Equal(stamp) {
			t.Fatalf("%s: mtime %v, want %v", name, got, stamp)
		}
	}
}

func TestSetTreeTimesStampsADanglingSymlinkItself(t *testing.T) {
	tree := t.TempDir()
	link := filepath.Join(tree, "dangling")
	if err := os.Symlink("../escape", link); err != nil {
		t.Fatal(err)
	}

	stamp := time.Unix(0, 0)
	if err := setTreeTimes(tree, stamp); err != nil {
		t.Fatalf("a dangling symlink refused the stamp: %v", err)
	}
	if got := linkOwnModTime(t, link); !got.Equal(stamp) {
		t.Fatalf("dangling: mtime %v, want %v", got, stamp)
	}
}
