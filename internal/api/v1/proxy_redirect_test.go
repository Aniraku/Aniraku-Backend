package v1

import (
	"net/http"
	"testing"
	"time"
)

func TestProxyRedirectBlocked(t *testing.T) {
	for _, status := range []int{http.StatusMultipleChoices, http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		if !proxyRedirectBlocked(status) {
			t.Fatalf("proxyRedirectBlocked(%d) = false, want true", status)
		}
	}
	for _, status := range []int{http.StatusOK, http.StatusPartialContent, http.StatusBadRequest, http.StatusBadGateway} {
		if proxyRedirectBlocked(status) {
			t.Fatalf("proxyRedirectBlocked(%d) = true, want false", status)
		}
	}
}

// Same-CDN redirects (object host → media edge) are allowed; cross-site
// redirects stay blocked so the proxy cannot be used as an open redirector.
func TestSameSiteHost(t *testing.T) {
	allow := [][2]string{
		{"media.settlar.io", "v2.settlar.io"},
		{"obj.settlar.io", "media.settlar.io"},
		{"edge.cdn.example.co.uk", "obj.cdn.example.co.uk"},
	}
	for _, pair := range allow {
		if !sameSiteHost(pair[0], pair[1]) {
			t.Errorf("sameSiteHost(%q,%q) = false, want true", pair[0], pair[1])
		}
	}
	block := [][2]string{
		{"media.settlar.io", "evil.example"},
		{"a.example.com", "b.example.net"},
		{"", "media.settlar.io"},
	}
	for _, pair := range block {
		if sameSiteHost(pair[0], pair[1]) {
			t.Errorf("sameSiteHost(%q,%q) = true, want false", pair[0], pair[1])
		}
	}
}

// 429 retries honor Retry-After but never stall: clamped to 500ms..5s+.
func TestRetryAfterDelay(t *testing.T) {
	mk := func(v string) *http.Response {
		h := http.Header{}
		if v != "" {
			h.Set("Retry-After", v)
		}
		return &http.Response{Header: h}
	}
	cases := []struct {
		header string
		min    time.Duration
		max    time.Duration
	}{
		{"", 800 * time.Millisecond, 1400 * time.Millisecond},
		{"0", 500 * time.Millisecond, 1100 * time.Millisecond},
		{"2", 2 * time.Second, 2600 * time.Millisecond},
		{"60", 5 * time.Second, 5600 * time.Millisecond},
		{"garbage", 800 * time.Millisecond, 1400 * time.Millisecond},
	}
	for _, tc := range cases {
		got := retryAfterDelay(mk(tc.header))
		if got < tc.min || got > tc.max {
			t.Errorf("retryAfterDelay(%q) = %v, want within [%v,%v]", tc.header, got, tc.min, tc.max)
		}
	}
	if got := retryAfterDelay(nil); got < 800*time.Millisecond || got > 1400*time.Millisecond {
		t.Errorf("retryAfterDelay(nil) = %v, want ~800ms-1.4s", got)
	}
}
