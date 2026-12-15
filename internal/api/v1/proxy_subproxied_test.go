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
	flixSupURL    = "https://lostdreamland.cc/subtitles/abc123/abc123_eng_3.sup"
	androidUA     = "okhttp/4.12 (Linux; Android 14; Pixel 8) AnirakuApp/2.0"
	browserUA     = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)

func subProxyReq(ua string) *http.Request {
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
			{URL: flixSupURL, Lang: "en", Label: "English (Signs/Songs)"},
		},
	}}
}

// Every client, native app included, gets FlixCloud sidecars through the
// backend proxy. Direct subtitle fetches from the app failed: the CDN
// family refuses the VPS IP (server must ride the egress proxy) and native
// players do not replay the provider headers. Image-based .sup tracks are
// omitted because they cannot be converted to WebVTT text.
func TestProxySourcesFlixSubAlwaysProxied(t *testing.T) {
	headers := map[string]string{"Referer": "https://flixcloud.cc/", "User-Agent": browserUA}

	for _, ua := range []string{androidUA, browserUA} {
		got := proxySources(subProxyReq(ua), flixSubSource(), headers, "sub")
		if n := len(got[0].Subtitles); n != 2 {
			t.Fatalf("%s: want 2 playable subs (.sup dropped), got %d", ua, n)
		}
		for i, sub := range got[0].Subtitles {
			if !strings.Contains(sub.URL, "/api/v1/proxy?url=") {
				t.Errorf("%s: subtitle %d must be proxied, got %q", ua, i, sub.URL)
			}
			if sub.URL == flixSubURL || sub.URL == flixSubURL2 {
				t.Errorf("%s: subtitle %d leaked raw CDN URL", ua, i)
			}
		}
		if !strings.Contains(got[0].URL, "/api/v1/proxy?") {
			t.Errorf("%s: master must stay proxied, got %q", ua, got[0].URL)
		}
	}

	kaa := []core.Source{{
		URL: "https://hls.krussdomi.com/manifest/x/master.m3u8", Type: "hls",
		Subtitles: []core.Subtitle{{URL: "https://hls.krussdomi.com/subs/en.vtt", Lang: "en"}},
	}}
	got := proxySources(subProxyReq(androidUA), kaa, headers, "sub")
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

// Sealing: subs are always sealed into k-links. Native clients still see
// the server Referer/UA because the playlist rewrite leaves video segments
// absolute for direct device fetches; browsers get fully sealed responses
// with the headers dropped.
func TestMintSourcesFlixSubAlwaysSealed(t *testing.T) {
	if !proxyLinkInit(strings.Repeat("ab", 32)) {
		t.Fatal("proxy link key init failed")
	}
	defer func() { proxyLinkKeyBytes = nil }()

	h := &Handlers{}
	for _, tc := range []struct {
		name        string
		ua          string
		wantHeaders bool
	}{
		{"native", androidUA, true},
		{"browser", browserUA, false},
	} {
		out := h.mintSourcesForClient(subProxyReq(tc.ua), mkFlixServers())
		if len(out) != 1 {
			t.Fatalf("%s: want 1 server, got %d", tc.name, len(out))
		}
		subs := out[0].Sources[0].Subtitles
		if len(subs) != 2 {
			t.Fatalf("%s: want 2 playable subs, got %d", tc.name, len(subs))
		}
		for i, sub := range subs {
			if !strings.Contains(sub.URL, "/api/v1/proxy?k=") {
				t.Errorf("%s: subtitle %d must be sealed, got %q", tc.name, i, sub.URL)
			}
		}
		if !strings.Contains(out[0].Sources[0].URL, "/api/v1/proxy?k=") {
			t.Errorf("%s: master must stay sealed, got %q", tc.name, out[0].Sources[0].URL)
		}
		if tc.wantHeaders && out[0].Headers == nil {
			t.Error("native flix server headers must stay visible for direct video segments")
		}
		if !tc.wantHeaders && out[0].Headers != nil {
			t.Error("browser flix server headers must stay sealed/dropped")
		}
	}
}

// /stream path: the source URL arrives already proxy-wrapped by
// proxyStreamResult; minting must seal the subtitles regardless.
func TestMintStreamSourcesFlixSubAlwaysSealed(t *testing.T) {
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
			Subtitles: []core.Subtitle{
				{URL: flixSubURL, Lang: "en", Label: "English"},
				{URL: flixSupURL, Lang: "en", Label: "Signs"},
			},
		}},
	}
	out := h.mintStreamSources(subProxyReq(androidUA), result)
	if len(out.Sources[0].Subtitles) != 1 {
		t.Fatalf("want 1 playable sub, got %d", len(out.Sources[0].Subtitles))
	}
	if !strings.Contains(out.Sources[0].Subtitles[0].URL, "/api/v1/proxy?k=") {
		t.Errorf("native flix stream sub must be sealed, got %q", out.Sources[0].Subtitles[0].URL)
	}
	if out.Headers == nil {
		t.Error("native flix stream headers must stay visible for direct video segments")
	}
}

// In-playlist: FlixCloud subtitle renditions and subtitle segments stay
// proxied for native clients too. The backend must fetch the blocked sidecar
// hosts and normalize ASS/SRT to WebVTT before the player sees them.
func TestRewriteFlixSubtitleRenditionsStayProxied(t *testing.T) {
	h := &Handlers{}
	in := "#EXTM3U\n" +
		"#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"a\",NAME=\"English\",URI=\"https://fetch10.flixcloud.cc/_v7/tok/audio/en.m3u8\"\n" +
		"#EXT-X-MEDIA:TYPE=SUBTITLES,GROUP-ID=\"s\",NAME=\"English\",URI=\"https://fetch10.flixcloud.cc/_v7/tok/subs/en.m3u8\"\n" +
		"#EXT-X-STREAM-INF:BANDWIDTH=1000,AUDIO=\"a\",SUBTITLES=\"s\"\nvideo.m3u8\n"
	out := h.rewriteHLSPlaylist(in, "https://fetch10.flixcloud.cc/_v7/tok/master.m3u8",
		`{"Referer":"https://flixcloud.cc/"}`, "https://api.test", "", true)
	if strings.Contains(out, `URI="https://fetch10.flixcloud.cc/_v7/tok/subs/en.m3u8"`) {
		t.Errorf("native flix subtitle rendition must not stay absolute:\n%s", out)
	}
	if !strings.Contains(out, "/api/v1/proxy?") {
		t.Errorf("subtitle rendition must be proxied:\n%s", out)
	}

	subIn := "#EXTM3U\n#EXT-X-TARGETDURATION:6\n#EXTINF:6.0,\nhttps://lostdreamland.cc/subtitles/abc/en-0.vtt\n"
	out = h.rewriteHLSPlaylist(subIn, "https://fetch10.flixcloud.cc/_v7/tok/subs/en.m3u8",
		`{"Referer":"https://flixcloud.cc/"}`, "https://api.test", "", true)
	if strings.Contains(out, "\nhttps://lostdreamland.cc/subtitles/abc/en-0.vtt") {
		t.Errorf("native flix subtitle segment must not stay absolute:\n%s", out)
	}
	if !strings.Contains(out, "/api/v1/proxy?") {
		t.Errorf("subtitle segment must be proxied:\n%s", out)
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
