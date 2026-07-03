//go:build windows

package litenetlib

import (
	"errors"
	"syscall"
)

const (
	wsaeConnRefused = syscall.Errno(10061)
	wsaeHostUnreach = syscall.Errno(10065)
	wsaeNetUnreach  = syscall.Errno(10051)
	wsaeConnReset   = syscall.Errno(10054)
	wsaeConnAborted = syscall.Errno(10053)
	wsaeMsgSize     = syscall.Errno(10040)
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
		case wsaeConnRefused, wsaeHostUnreach, wsaeNetUnreach, wsaeConnReset, wsaeConnAborted, wsaeMsgSize:
			return true
		}
	}
	return false
}
