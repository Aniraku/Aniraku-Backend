package v1

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/Aniraku/Aniraku-Backend/internal/core"
)

const (
	flixMasterURL = "https://fetch10.flixcloud.cc/_v7/tok/master.m3u8?token=x"
	flixSubURL    = "https://lostdreamland.cc/subtitles/abc123/abc123_eng_3.ass"
	flixSubURL2   = "https://fernbucket.cc/subtitles/abc123/en-cc.srt"
	androidUA     = "okhttp/4.12 (Linux; Android 14; Pixel 8) AnirakuApp/2.0"
	browserUA     = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)

func subDirectReq(ua string) *http.Request {
	r := httptest.NewRequest("GET", "https://api.aniraku.tech/api/v1/servers?animeId=212888&episode=11&lang=sub", nil)
	r.Header.Set("User-Agent", ua)
	return r
}

func flixSubSource() []core.Source {
	return []core.Source{{
		URL: flixMasterURL, Type: "hls", Quality: "auto",
		Subtitles: []core.Subtitle{
			{URL: flixSubURL, Lang: "en", Label: "English (Forced) (styled)"},
			{URL: flixSubURL2, Lang: "en", Label: "English [CC]"},
		},
	}}
}

// Native app + FlixCloud: sidecar subs stay RAW (direct from the device,
// like the segments) while the master stays proxied. Browsers and
// non-FlixCloud providers keep proxied subs.
func TestProxySourcesFlixSubDirectForNativeApp(t *testing.T) {
	headers := map[string]string{"Referer": "https://flixcloud.cc/", "User-Agent": browserUA}

	got := proxySources(subDirectReq(androidUA), flixSubSource(), headers, "sub")
	if got[0].Subtitles[0].URL != flixSubURL || got[0].Subtitles[1].URL != flixSubURL2 {
		t.Errorf("native flix subs must stay raw, got %q / %q", got[0].Subtitles[0].URL, got[0].Subtitles[1].URL)
	}
	if !strings.Contains(got[0].URL, "/api/v1/proxy?") {
		t.Errorf("master must stay proxied for native app, got %q", got[0].URL)
	}

	got = proxySources(subDirectReq(browserUA), flixSubSource(), headers, "sub")
	if !strings.Contains(got[0].Subtitles[0].URL, "/api/v1/proxy?url=") {
		t.Errorf("browser flix subs must be proxied, got %q", got[0].Subtitles[0].URL)
	}

	kaa := []core.Source{{
		URL: "https://hls.krussdomi.com/manifest/x/master.m3u8", Type: "hls",
		Subtitles: []core.Subtitle{{URL: "https://hls.krussdomi.com/subs/en.vtt", Lang: "en"}},
	}}
	got = proxySources(subDirectReq(androidUA), kaa, headers, "sub")
	if !strings.Contains(got[0].Subtitles[0].URL, "/api/v1/proxy?url=") {
		t.Errorf("native kaa subs must stay proxied (header-gated CDN), got %q", got[0].Subtitles[0].URL)
	}
}

func mkFlixServers() []core.Server {
	return []core.Server{{
		Name:     "Yokan",
		Provider: "flixcloud",
		Headers:  map[string]string{"Referer": "https://flixcloud.cc/", "User-Agent": browserUA},
		Sources:  flixSubSource(),
	}}
}

// Sealing must skip FlixCloud subs for native clients too (and keep the
// Referer/UA headers visible for the app's direct subtitle fetches);
// browsers keep fully sealed subs + dropped headers.
func TestMintSourcesFlixSubDirectForNativeApp(t *testing.T) {
	if !proxyLinkInit(strings.Repeat("ab", 32)) {
		t.Fatal("proxy link key init failed")
	}
	defer func() { proxyLinkKeyBytes = nil }()

	h := &Handlers{}
	out := h.mintSourcesForClient(subDirectReq(androidUA), mkFlixServers())
	if len(out) != 1 {
		t.Fatalf("want 1 server, got %d", len(out))
	}
	if out[0].Sources[0].Subtitles[0].URL != flixSubURL {
		t.Errorf("native flix sub must stay raw through mint, got %q", out[0].Sources[0].Subtitles[0].URL)
	}
	if !strings.Contains(out[0].Sources[0].URL, "/api/v1/proxy?k=") {
		t.Errorf("master must stay sealed for native app, got %q", out[0].Sources[0].URL)
	}
	if out[0].Headers == nil {
		t.Error("native flix server headers must stay visible for direct sub fetches")
	}

	out = h.mintSourcesForClient(subDirectReq(browserUA), mkFlixServers())
	if !strings.Contains(out[0].Sources[0].Subtitles[0].URL, "/api/v1/proxy?k=") {
		t.Errorf("browser flix sub must be sealed, got %q", out[0].Sources[0].Subtitles[0].URL)
	}
	if out[0].Headers != nil {
		t.Error("browser flix server headers must stay sealed/dropped")
	}
}

// /stream path: the source URL arrives already proxy-wrapped by
// proxyStreamResult; the unwrap in flixDirectSubtitle must still spot
// the FlixCloud master and leave subs raw for native clients.
func TestMintStreamSourcesFlixSubDirectForNativeApp(t *testing.T) {
	if !proxyLinkInit(strings.Repeat("cd", 32)) {
		t.Fatal("proxy link key init failed")
	}
	defer func() { proxyLinkKeyBytes = nil }()

	h := &Handlers{}
	wrapped := "https://api.aniraku.tech/api/v1/proxy?url=" + url.QueryEscape(flixMasterURL) + "&headers=x"
	result := &core.StreamResult{
		Headers: map[string]string{"Referer": "https://flixcloud.cc/"},
		Sources: []core.Source{{
			URL: wrapped, Type: "hls",
			Subtitles: []core.Subtitle{{URL: flixSubURL, Lang: "en", Label: "English"}},
		}},
	}
	out := h.mintStreamSources(subDirectReq(androidUA), result)
	if out.Sources[0].Subtitles[0].URL != flixSubURL {
		t.Errorf("native flix stream sub must stay raw, got %q", out.Sources[0].Subtitles[0].URL)
	}
	if out.Headers == nil {
		t.Error("native flix stream headers must stay visible")
	}
}

// In-playlist: FlixCloud subtitle renditions and subtitle segments go
// direct for native players; everything else in the master stays proxied.
func TestRewriteFlixSubtitleDirectForNativeClient(t *testing.T) {
	h := &Handlers{}
	in := "#EXTM3U\n" +
		"#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"a\",NAME=\"English\",URI=\"https://fetch10.flixcloud.cc/_v7/tok/audio/en.m3u8\"\n" +
		"#EXT-X-MEDIA:TYPE=SUBTITLES,GROUP-ID=\"s\",NAME=\"English\",URI=\"https://fetch10.flixcloud.cc/_v7/tok/subs/en.m3u8\"\n" +
		"#EXT-X-STREAM-INF:BANDWIDTH=1000,AUDIO=\"a\",SUBTITLES=\"s\"\nvideo.m3u8\n"
	out := h.rewriteHLSPlaylist(in, "https://fetch10.flixcloud.cc/_v7/tok/master.m3u8",
		`{"Referer":"https://flixcloud.cc/"}`, "https://api.test", "", true)
	if !strings.Contains(out, `URI="https://fetch10.flixcloud.cc/_v7/tok/subs/en.m3u8"`) {
		t.Errorf("native flix subtitle rendition must stay absolute:\n%s", out)
	}
	if strings.Contains(out, `URI="https://fetch10.flixcloud.cc/_v7/tok/audio/en.m3u8"`) {
		t.Errorf("audio rendition must stay proxied:\n%s", out)
	}

	out = h.rewriteHLSPlaylist(in, "https://fetch10.flixcloud.cc/_v7/tok/master.m3u8",
		`{"Referer":"https://flixcloud.cc/"}`, "https://api.test", "")
	if strings.Contains(out, `URI="https://fetch10.flixcloud.cc/_v7/tok/subs/en.m3u8"`) {
		t.Errorf("browser flix subtitle rendition must stay proxied:\n%s", out)
	}

	subIn := "#EXTM3U\n#EXT-X-TARGETDURATION:6\n#EXTINF:6.0,\nhttps://lostdreamland.cc/subtitles/abc/en-0.vtt\n"
	out = h.rewriteHLSPlaylist(subIn, "https://fetch10.flixcloud.cc/_v7/tok/subs/en.m3u8",
		`{"Referer":"https://flixcloud.cc/"}`, "https://api.test", "", true)
	if !strings.Contains(out, "https://lostdreamland.cc/subtitles/abc/en-0.vtt") {
		t.Errorf("native flix subtitle segment must stay absolute:\n%s", out)
	}
}

// Egress widening: enumerated segment hosts always egress; rotated
// hosts (fernbucket.cc) egress when the fetch carries the FlixCloud
// Referer; playlist hosts and foreign referers never do.
func TestIsFlixEgressURL(t *testing.T) {
	mk := func(raw, referer string) *http.Request {
		r := httptest.NewRequest("GET", raw, nil)
		if referer != "" {
			r.Header.Set("Referer", referer)
		}
		return r
	}
	for _, tc := range []struct {
		name string
		req  *http.Request
		want bool
	}{
		{"enumerated seg host", mk(flixSubURL, ""), true},
		{"rotated sub host + flix referer", mk(flixSubURL2, "https://flixcloud.cc/"), true},
		{"rotated sub host bare", mk(flixSubURL2, ""), false},
		{"playlist host + flix referer", mk(flixMasterURL, "https://flixcloud.cc/"), false},
		{"foreign cdn + foreign referer", mk("https://hls.krussdomi.com/subs/en.vtt", "https://krussdomi.com/"), false},
	} {
		if got := isFlixEgressURL(tc.req); got != tc.want {
			t.Errorf("%s: isFlixEgressURL = %v, want %v", tc.name, got, tc.want)
		}
	}
}
