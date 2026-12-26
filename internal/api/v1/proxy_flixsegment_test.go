package v1

import (
	"net/http/httptest"

	"github.com/rs/zerolog"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

// FlixCloud segment CDNs (lostdreamland.cc, vault-*.shadowcdn.top,
// vault-*.polarcdn.top, ...) refuse this VPS's datacenter egress (403/404
// verified 2026-12-12) while serving browsers (200 + ACAO *). Segment
// URIs in a flixcloud-served variant playlist must stay absolute for
// browser-direct fetch, on ANY host; playlists/keys on the flixcloud.cc
// hosts themselves stay proxied.
func TestRewriteFlixcloudSegmentsGoDirect(t *testing.T) {
	h := &Handlers{}
	in := "#EXTM3U\n" +
		"#EXT-X-KEY:METHOD=AES-128,URI=\"key.bin\",IV=0x1234\n" +
		"#EXT-X-TARGETDURATION:6\n" +
		"#EXTINF:6.0,\nhttps://vault-99.shadowcdn.top/_v7/f019580e-5daa-474f-90a2-8e3d4f07f0ef/seg-0-f1-v1-a0.png\n" +
		"#EXTINF:6.0,\nhttps://lostdreamland.cc/v1/38ad8765-297a-4d30-bf8b-9c9b8c336224/seg-1-f1-v1-a0.webp\n" +
		"#EXTINF:6.0,\nhttps://vault-98.polarcdn.top/v1/abc123/seg-2-f1-v1-a0.png\n" +
		"#EXTINF:6.0,\nhttps://fetch10.flixcloud.cc/_v7/tok/video-segment-3.ts\n"
	out := h.rewriteHLSPlaylist(in, "https://fetch10.flixcloud.cc/_v7/tok/video.m3u8", `{"Referer":"https://flixcloud.cc/"}`, "https://api.test", "")
	for _, want := range []string{
		"https://vault-99.shadowcdn.top/_v7/f019580e-5daa-474f-90a2-8e3d4f07f0ef/seg-0-f1-v1-a0.png",
		"https://lostdreamland.cc/v1/38ad8765-297a-4d30-bf8b-9c9b8c336224/seg-1-f1-v1-a0.webp",
		"https://vault-98.polarcdn.top/v1/abc123/seg-2-f1-v1-a0.png",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("segment must stay absolute (browser-direct): %s\nout:\n%s", want, out)
		}
	}
	if strings.Contains(out, "https://fetch10.flixcloud.cc/_v7/tok/video-segment-3.ts") {
		t.Errorf("non-disguised fetch-host segment must stay proxied:\n%s", out)
	}
	if strings.Contains(out, `URI="key.bin"`) {
		t.Errorf("key URI must be rewritten to a proxied child:\n%s", out)
	}
}

// With a segment egress proxy configured, flixcloud segments stay sealed
// (proxied) so doRequest fetches them server-side through that egress
// with the correct Referer for every client.
func TestRewriteFlixcloudSegmentsProxiedWithSegmentEgress(t *testing.T) {
	h := &Handlers{segmentProxyClient: &http.Client{}}
	in := "#EXTM3U\n" +
		"#EXT-X-KEY:METHOD=AES-128,URI=\"key.bin\",IV=0x1234\n" +
		"#EXT-X-TARGETDURATION:6\n" +
		"#EXTINF:6.0,\nhttps://vault-99.shadowcdn.top/_v7/f019580e-5daa-474f-90a2-8e3d4f07f0ef/seg-0-f1-v1-a0.png\n" +
		"#EXTINF:6.0,\nhttps://lostdreamland.cc/v1/38ad8765-297a-4d30-bf8b-9c9b8c336224/seg-1-f1-v1-a0.webp\n"
	out := h.rewriteHLSPlaylist(in, "https://fetch10.flixcloud.cc/_v7/tok/video.m3u8", `{"Referer":"https://flixcloud.cc/"}`, "https://api.test", "")
	for _, bad := range []string{
		"https://vault-99.shadowcdn.top/_v7/f019580e-5daa-474f-90a2-8e3d4f07f0ef/seg-0-f1-v1-a0.png",
		"https://lostdreamland.cc/v1/38ad8765-297a-4d30-bf8b-9c9b8c336224/seg-1-f1-v1-a0.webp",
	} {
		if strings.Contains(out, bad) {
			t.Errorf("segment must be sealed (proxied) when segment egress is configured: %s\nout:\n%s", bad, out)
		}
	}
	if !strings.Contains(out, "/api/v1/proxy?") {
		t.Errorf("segments must route through the proxy when segment egress is configured:\n%s", out)
	}
}

func TestIsFlixSegmentURL(t *testing.T) {
	for _, tc := range []struct {
		u    string
		want bool
	}{
		{"https://lostdreamland.cc/v1/x/seg-0.png", true},
		{"https://vault-99.shadowcdn.top/_v7/x/seg-0.png", true},
		{"https://vault-98.polarcdn.top/v1/x/seg-0.png", true},
		{"https://vault-96.yondercdn.space/v1/x/seg-0.png", true},
		{"https://fetch10.flixcloud.cc/_v7/tok/video.m3u8", false},
		{"https://media.settlar.io/v1/object/v3.x.y/a.ts", false},
		{"https://flixcloud.cc/e/abc", false},
	} {
		u, err := url.Parse(tc.u)
		if err != nil {
			t.Fatal(err)
		}
		if got := isFlixSegmentURL(u); got != tc.want {
			t.Errorf("isFlixSegmentURL(%s) = %v, want %v", tc.u, got, tc.want)
		}
	}
}

// Native players (segDirect) keep absolute segment URLs even with a
// segment egress configured -- they set their own Referer from the source
// headers and fetch from the device IP, so the metered egress is not
// burned for app traffic.
func TestRewriteFlixcloudSegmentsDirectForNativeClient(t *testing.T) {
	h := &Handlers{segmentProxyClient: &http.Client{}}
	in := "#EXTM3U\n" +
		"#EXT-X-KEY:METHOD=AES-128,URI=\"key.bin\",IV=0x1234\n" +
		"#EXT-X-TARGETDURATION:6\n" +
		"#EXTINF:6.0,\nhttps://vault-99.shadowcdn.top/_v7/f019580e-5daa-474f-90a2-8e3d4f07f0ef/seg-0-f1-v1-a0.png\n"
	out := h.rewriteHLSPlaylist(in, "https://fetch10.flixcloud.cc/_v7/tok/video.m3u8", `{"Referer":"https://flixcloud.cc/"}`, "https://api.test", "", true)
	if !strings.Contains(out, "https://vault-99.shadowcdn.top/_v7/f019580e-5daa-474f-90a2-8e3d4f07f0ef/seg-0-f1-v1-a0.png") {
		t.Errorf("native client segments must stay absolute:\n%s", out)
	}
}

func TestSegmentRelayTransportRewrites(t *testing.T) {
	var gotTarget, gotOrigin, gotKey string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTarget = r.URL.Query().Get("u")
		gotOrigin = r.Header.Get("Origin")
		gotKey = r.Header.Get("X-Seg-Key")
		w.Write([]byte("segment-bytes"))
	}))
	defer srv.Close()
	client := buildSegmentRelayClient(srv.URL+"/seg", "s3cret", zerolog.Nop())
	if client == nil {
		t.Fatal("relay client nil")
	}
	orig := "https://lostdreamland.cc/v1/38ad8765-297a-4d30-bf8b-9c9b8c336224/seg-0-f1-v1-a0.png"
	resp, err := client.Get(orig)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if gotTarget != orig {
		t.Errorf("relay target = %q, want %q", gotTarget, orig)
	}
	if gotOrigin != "https://aniraku.tech" {
		t.Errorf("relay Origin = %q", gotOrigin)
	}
	if gotKey != "s3cret" {
		t.Errorf("relay key header = %q", gotKey)
	}
	if client2 := buildSegmentRelayClient("::bad url", "", zerolog.Nop()); client2 != nil {
		t.Error("invalid relay URL must yield nil client")
	}
}

func TestIsTSContentPath(t *testing.T) {
	for _, tc := range []struct {
		u       string
		referer string
		want    bool
	}{
		{"https://lostdreamland.cc/v1/x/seg-0.png", "", true},
		{"https://vault-99.shadowcdn.top/_v7/x/seg-0.webp", "", true},
		{"https://rotated.ferncdn.example/v1/x/seg-0.webp", "https://flixcloud.cc/", true},
		{"https://rotated.ferncdn.example/v1/x/seg-0.png", "", false},
		{"https://lostdreamland.cc/subtitles/x/eng_3.ass", "https://flixcloud.cc/", false},
		{"https://rotated.ferncdn.example/subtitles/x/eng_3.ass", "https://flixcloud.cc/", false},
		{"https://lostdreamland.cc/subtitles/x/eng.sup", "https://flixcloud.cc/", false},
		{"https://cdn.example/seg-0.jpg", "", true},
		{"https://cdn.example/seg-0.ts", "", true},
		{"https://cdn.example/seg-0.m3u8", "", false},
		{"https://cdn.example/key.bin", "", false},
	} {
		req := httptest.NewRequest("GET", tc.u, nil)
		if tc.referer != "" {
			req.Header.Set("Referer", tc.referer)
		}
		if got := isTSContentPath(strings.ToLower(req.URL.Path), req); got != tc.want {
			t.Errorf("isTSContentPath(%s, ref=%q) = %v, want %v", tc.u, tc.referer, got, tc.want)
		}
	}
}

func TestSegmentProxyClientBoundedTimeout(t *testing.T) {
	c := buildSegmentProxyClient("http://127.0.0.1:1", zerolog.Nop())
	if c == nil {
		t.Fatal("proxy client nil")
	}
	tr, ok := c.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("transport type %T", c.Transport)
	}
	if tr.ResponseHeaderTimeout != segmentProxyHeaderTimeout {
		t.Errorf("ResponseHeaderTimeout = %v, want %v", tr.ResponseHeaderTimeout, segmentProxyHeaderTimeout)
	}
	if tr.ForceAttemptHTTP2 {
		t.Error("segment proxy transport must stay HTTP/1.1: HTTP/2 through the residential proxy stalls 30s+")
	}
	if tr.TLSHandshakeTimeout <= 0 || tr.TLSHandshakeTimeout > 15*time.Second {
		t.Errorf("TLSHandshakeTimeout = %v, want bounded (0, 15s]", tr.TLSHandshakeTimeout)
	}
	if segmentProxyHeaderTimeout*segmentProxyAttempts > 35*time.Second {
		t.Errorf("worst-case proxy stall %v exceeds ~35s budget", segmentProxyHeaderTimeout*segmentProxyAttempts)
	}
}

func TestIsRetryableUpstreamStatus(t *testing.T) {
	for _, tc := range []struct {
		code int
		want bool
	}{
		{200, false}, {206, false}, {301, false}, {403, true}, {404, false},
		{429, true}, {500, true}, {502, true}, {503, true}, {504, true},
	} {
		if got := isRetryableUpstreamStatus(tc.code); got != tc.want {
			t.Errorf("isRetryableUpstreamStatus(%d) = %v, want %v", tc.code, got, tc.want)
		}
	}
}
