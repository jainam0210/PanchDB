//go:build !linux

package vfs

import "errors"

// Filesystem is only implemented for Linux.
func Filesystem(string) (string, error) { return "", errors.ErrUnsupported }
