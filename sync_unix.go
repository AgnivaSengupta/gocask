//go:build unix

package gocask

import "os"

// syncDir fsyncs a directory so file creations/renames in it are durable.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
