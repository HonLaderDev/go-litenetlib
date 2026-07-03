//go:build !windows

package litenetlib

import (
	"errors"
	"syscall"
)

// isTransientUDPReadError reports connected UDP read errors caused by ICMP
// feedback or local packet size limits that should not close a live session.
func isTransientUDPReadError(err error) bool {
	if err == nil {
		return false
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		switch errno {
		case syscall.ECONNREFUSED, syscall.EHOSTUNREACH, syscall.ENETUNREACH, syscall.ECONNRESET, syscall.EMSGSIZE:
			return true
		}
	}
	return false
}
