package core

import (
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"
)

// lchtimes sets the access and modification times of p itself; for a symlink that is the link, never its target.
func lchtimes(p string, t time.Time) error {
	ts := unix.NsecToTimespec(t.UnixNano())
	return unix.UtimesNanoAt(unix.AT_FDCWD, p, []unix.Timespec{ts, ts}, unix.AT_SYMLINK_NOFOLLOW)
}

// setTreeTimes sets the access and modification times of root and every entry beneath it, each entry itself.
func setTreeTimes(root string, t time.Time) error {
	return filepath.WalkDir(root, func(path string, _ os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		return lchtimes(path, t)
	})
}
