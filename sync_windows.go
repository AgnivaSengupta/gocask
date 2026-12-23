//go:build windows

package gocask

// syncDir is a no-op on Windows because directory handles do not support FlushFileBuffers/Sync.
func syncDir(dir string) error {
	return nil
}
