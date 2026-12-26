package main

import (
	"os"
	"testing"
)

func TestMemoryWatchdogTripped(t *testing.T) {
	consecutive := 0
	if memoryWatchdogTripped(100, 200, &consecutive) {
		t.Fatal("under limit must not trip")
	}
	if consecutive != 0 {
		t.Fatalf("consecutive = %d, want 0", consecutive)
	}
	if memoryWatchdogTripped(201, 200, &consecutive) {
		t.Fatal("first sample over limit must not trip")
	}
	if !memoryWatchdogTripped(201, 200, &consecutive) {
		t.Fatal("second consecutive sample over limit must trip")
	}
	if consecutive != 0 {
		t.Fatalf("consecutive after trip = %d, want 0", consecutive)
	}
	// A sample under the limit resets the count.
	consecutive = 0
	memoryWatchdogTripped(201, 200, &consecutive)
	memoryWatchdogTripped(199, 200, &consecutive)
	if memoryWatchdogTripped(201, 200, &consecutive) {
		t.Fatal("non-consecutive samples must not trip")
	}
	// Disabled watchdog never trips.
	consecutive = 0
	if memoryWatchdogTripped(1<<40, 0, &consecutive) {
		t.Fatal("disabled limit must not trip")
	}
}

func TestMemRestartLimitMB(t *testing.T) {
	t.Setenv("ANIRAKU_MEM_RESTART_MB", "")
	if got := memRestartLimitMB(); got != defaultMemRestartMB {
		t.Fatalf("default = %d, want %d", got, defaultMemRestartMB)
	}
	t.Setenv("ANIRAKU_MEM_RESTART_MB", "0")
	if got := memRestartLimitMB(); got != 0 {
		t.Fatalf("0 = %d, want 0", got)
	}
	t.Setenv("ANIRAKU_MEM_RESTART_MB", "off")
	if got := memRestartLimitMB(); got != 0 {
		t.Fatalf("off = %d, want 0", got)
	}
	t.Setenv("ANIRAKU_MEM_RESTART_MB", "1500")
	if got := memRestartLimitMB(); got != 1500 {
		t.Fatalf("1500 = %d, want 1500", got)
	}
	t.Setenv("ANIRAKU_MEM_RESTART_MB", "bogus")
	if got := memRestartLimitMB(); got != defaultMemRestartMB {
		t.Fatalf("bogus = %d, want default", got)
	}
}

func TestIsLoopbackListenAddr(t *testing.T) {
	for _, tc := range []struct {
		addr string
		want bool
	}{
		{"127.0.0.1:6060", true},
		{"[::1]:6060", true},
		{"localhost:6060", true},
		{":6060", false},
		{"0.0.0.0:6060", false},
		{"192.0.2.10:6060", false},
		{"6060", false},
	} {
		if got := isLoopbackListenAddr(tc.addr); got != tc.want {
			t.Errorf("isLoopbackListenAddr(%q) = %v, want %v", tc.addr, got, tc.want)
		}
	}
}

func TestProcessRSSBytes(t *testing.T) {
	if _, err := os.Stat("/proc/self/statm"); err != nil {
		t.Skip("/proc/self/statm not available")
	}
	if rss := processRSSBytes(); rss <= 0 {
		t.Fatalf("processRSSBytes() = %d, want > 0", rss)
	}
}
