// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package durable replaces small state files so that a crash leaves either the old or the new content.
package durable

import (
	"os"
	"path/filepath"
)

// Partial ends the name of a file whose replacement has not finished. Its content has no meaning.
const Partial = ".tmp"

// Replace gives path a new content. With sync the content is on disk when Replace returns. Without it the content
// survives the end of the process, but a crash of the node can bring back an earlier one. Calls for one path must
// not overlap.
func Replace(path string, data []byte, sync bool) error {
	file, err := os.OpenFile(path+Partial, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = file.Write(data)
	if err == nil && sync {
		err = file.Sync()
	}
	if closed := file.Close(); err == nil {
		err = closed
	}
	if err != nil {
		return err
	}
	if err := os.Rename(path+Partial, path); err != nil || !sync {
		return err
	}
	// The new name is an entry of the directory, which has to reach the disk as well.
	directory, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}
