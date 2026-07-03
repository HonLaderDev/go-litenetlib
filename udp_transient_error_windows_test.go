//go:build windows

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
		{name: "connection refused", err: fmt.Errorf("read udp: %w", syscall.Errno(10061)), want: true},
		{name: "host unreachable", err: fmt.Errorf("read udp: %w", syscall.Errno(10065)), want: true},
		{name: "network unreachable", err: fmt.Errorf("read udp: %w", syscall.Errno(10051)), want: true},
		{name: "connection reset", err: fmt.Errorf("read udp: %w", syscall.Errno(10054)), want: true},
		{name: "connection aborted", err: fmt.Errorf("read udp: %w", syscall.Errno(10053)), want: true},
		{name: "message too long", err: fmt.Errorf("read udp: %w", syscall.Errno(10040)), want: true},
		{name: "closed", err: fmt.Errorf("read udp: %w", syscall.Errno(10038)), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isTransientUDPReadError(tt.err); got != tt.want {
				t.Fatalf("isTransientUDPReadError() = %v want %v", got, tt.want)
			}
		})
	}
}
