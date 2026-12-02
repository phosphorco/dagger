package core

import (
	"os"
	"path/filepath"
	"time"
)

// setTreeTimes sets the access and modification times of root and every entry beneath it.
func setTreeTimes(root string, t time.Time) error {
	return filepath.WalkDir(root, func(path string, _ os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		return os.Chtimes(path, t, t)
	})
}
