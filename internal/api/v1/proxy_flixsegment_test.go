package v1

import (
	"strings"
	"testing"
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
