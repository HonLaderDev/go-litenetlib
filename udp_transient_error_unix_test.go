//go:build !windows

package litenetlib

import (
	"fmt"
	"syscall"
	"testing"
)

func TestIsTransientUDPReadError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "connection refused", err: fmt.Errorf("read udp: %w", syscall.ECONNREFUSED), want: true},
		{name: "host unreachable", err: fmt.Errorf("read udp: %w", syscall.EHOSTUNREACH), want: true},
		{name: "network unreachable", err: fmt.Errorf("read udp: %w", syscall.ENETUNREACH), want: true},
		{name: "connection reset", err: fmt.Errorf("read udp: %w", syscall.ECONNRESET), want: true},
		{name: "message too long", err: fmt.Errorf("read udp: %w", syscall.EMSGSIZE), want: true},
		{name: "closed", err: fmt.Errorf("read udp: %w", syscall.EBADF), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isTransientUDPReadError(tt.err); got != tt.want {
				t.Fatalf("isTransientUDPReadError() = %v want %v", got, tt.want)
			}
		})
	}
}
