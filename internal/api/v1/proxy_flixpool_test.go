package v1

import (
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
)

func poolProxy(t *testing.T, urlStr string) *freeProxy {
	t.Helper()
	tr, err := buildFreeProxyTransport(urlStr)
	if err != nil {
		t.Fatal(err)
	}
	return &freeProxy{url: urlStr, client: &http.Client{Transport: tr}}
}

func TestGeonodeIsHosting(t *testing.T) {
	for _, tc := range []struct {
		org, isp string
		want     bool
	}{
		{"Hetzner Online GmbH", "Hetzner", true},
		{"OVH SAS", "OVH", true},
		{"DigitalOcean, LLC", "DigitalOcean", true},
		{"O2 Czech Republic", "O2 Czech Republic, a.s.", false},
		{"Cox Communications Inc", "Cox Communications Inc", false},
		{"Telmex Colombia S.A", "Telmex Colombia S.A", false},
		{"", "Reliance Jio Infocomm Limited", false},
	} {
		got := geonodeIsHosting(geonodeProxy{Org: tc.org, ISP: tc.isp})
		if got != tc.want {
			t.Errorf("geonodeIsHosting(%q,%q) = %v, want %v", tc.org, tc.isp, got, tc.want)
		}
	}
}

func TestProxyURLFor(t *testing.T) {
	for _, tc := range []struct {
		r    geonodeProxy
		want string
	}{
		{geonodeProxy{IP: "1.2.3.4", Port: "8080", Protocols: []string{"http"}}, "http://1.2.3.4:8080"},
		{geonodeProxy{IP: "1.2.3.4", Port: "3128", Protocols: []string{"https"}}, "http://1.2.3.4:3128"},
		{geonodeProxy{IP: "1.2.3.4", Port: "1080", Protocols: []string{"socks5"}}, "socks5h://1.2.3.4:1080"},
		{geonodeProxy{IP: "1.2.3.4", Port: "1080", Protocols: []string{"socks4"}}, "socks4a://1.2.3.4:1080"},
		{geonodeProxy{IP: "1.2.3.4", Port: "1080", Protocols: nil}, ""},
	} {
		if got := proxyURLFor(tc.r); got != tc.want {
			t.Errorf("proxyURLFor(%+v) = %q, want %q", tc.r, got, tc.want)
		}
	}
}

// stubRT answers every request with a canned status/body, emulating one
// pooled proxy's upstream response.
type stubRT struct {
	status int
	body   string
	hits   atomic.Int32
}

func (s *stubRT) RoundTrip(r *http.Request) (*http.Response, error) {
	s.hits.Add(1)
	if s.status == 0 {
		return nil, errors.New("dial tcp: connection refused")
	}
	return &http.Response{
		StatusCode: s.status,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(s.body)),
		Request:    r,
	}, nil
}

func stubProxy(rt *stubRT) *freeProxy {
	return &freeProxy{url: "stub", client: &http.Client{Transport: rt}}
}

// pick prefers the faster (earlier) entry, the least-loaded one when the
// faster is busy, never retries an already-tried proxy, and puts proxies
// that have failed behind healthy ones.
func TestFlixFreePoolPick(t *testing.T) {
	fast := &freeProxy{url: "fast"}
	slow := &freeProxy{url: "slow"}
	cands := []*freeProxy{fast, slow}

	if got := (&flixFreePool{}).pick(cands, map[*freeProxy]bool{}); got != fast {
		t.Errorf("idle pick = %v, want fast", got.url)
	}
	fast.inflight.Store(2)
	if got := (&flixFreePool{}).pick(cands, map[*freeProxy]bool{}); got != slow {
		t.Errorf("busy-fast pick = %v, want slow", got.url)
	}
	fast.inflight.Store(0)
	fast.fails.Store(1)
	if got := (&flixFreePool{}).pick(cands, map[*freeProxy]bool{}); got != slow {
		t.Errorf("failed-fast pick = %v, want slow", got.url)
	}
	fast.fails.Store(0)
	if got := (&flixFreePool{}).pick(cands, map[*freeProxy]bool{fast: true}); got != slow {
		t.Errorf("tried-fast pick = %v, want slow", got.url)
	}
}

// Sequential requests ride the fastest proxy; when it fails the request
// fails over to the next healthy one and the dead proxy is penalised.
func TestFlixFreePoolFailover(t *testing.T) {
	rtA := &stubRT{status: 200, body: "from-a"}
	rtB := &stubRT{status: 200, body: "from-b"}
	p := &flixFreePool{attemptTimeout: 2e9}
	p.healthy = []*freeProxy{stubProxy(rtA), stubProxy(rtB)}
	for i := 0; i < 3; i++ {
		req, _ := http.NewRequest("GET", "https://lostdreamland.cc/subtitles/x/a.srt", nil)
		resp, err := p.Do(req)
		if err != nil {
			t.Fatalf("attempt %d: %v", i, err)
		}
		resp.Body.Close()
	}
	if rtA.hits.Load() != 3 || rtB.hits.Load() != 0 {
		t.Errorf("sequential requests must ride the fastest proxy: a=%d b=%d", rtA.hits.Load(), rtB.hits.Load())
	}

	rtDead := &stubRT{status: 0}
	p2 := &flixFreePool{attemptTimeout: 2e9}
	p2.healthy = []*freeProxy{stubProxy(rtDead), stubProxy(rtB)}
	req, _ := http.NewRequest("GET", "https://lostdreamland.cc/v1/x/seg-0.webp", nil)
	resp, err := p2.Do(req)
	if err != nil {
		t.Fatalf("failover failed: %v", err)
	}
	resp.Body.Close()
	if p2.healthy[0].fails.Load() == 0 {
		t.Error("dead proxy must be marked failed")
	}
}

// 403/404 from an upstream is a proxy failure (FlixCloud's datacenter
// refusal), not a response to hand back.
func TestFlixFreePoolTreats404AsFailure(t *testing.T) {
	rtBad := &stubRT{status: 404, body: `{"error":"Item not found"}`}
	rtGood := &stubRT{status: 200, body: "ok"}
	p := &flixFreePool{attemptTimeout: 2e9}
	p.healthy = []*freeProxy{stubProxy(rtBad), stubProxy(rtGood)}
	req, _ := http.NewRequest("GET", "https://lostdreamland.cc/subtitles/x/a.srt", nil)
	resp, err := p.Do(req)
	if err != nil {
		t.Fatalf("expected failover to good proxy: %v", err)
	}
	defer resp.Body.Close()
	if rtGood.hits.Load() == 0 {
		t.Error("good proxy never tried")
	}
	if p.healthy[0].fails.Load() == 0 {
		t.Error("404 proxy must be penalised")
	}
}

// A pool with no healthy proxies must return an error quickly so doRequest
// can fall through to the configured segment proxy / direct chain.
func TestFlixFreePoolEmpty(t *testing.T) {
	p := &flixFreePool{attemptTimeout: 2e9}
	req, _ := http.NewRequest("GET", "https://lostdreamland.cc/x", nil)
	if _, err := p.Do(req); err == nil {
		t.Fatal("expected error from empty pool")
	}
}

// A proxy that fails is deprioritised on the next request (the healthy one
// is picked first) and drops out of the snapshot after max fails.
func TestFlixFreePoolDeprioritisesAndDropsDead(t *testing.T) {
	rtDead := &stubRT{status: 0}
	rtGood := &stubRT{status: 200, body: "ok"}
	p := &flixFreePool{attemptTimeout: 2e9}
	dead := stubProxy(rtDead)
	p.healthy = []*freeProxy{dead, stubProxy(rtGood)}

	req, _ := http.NewRequest("GET", "https://lostdreamland.cc/x", nil)
	resp, err := p.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	// Next request goes straight to the good proxy; the dead one is skipped.
	resp, err = p.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if n := rtDead.hits.Load(); n != 1 {
		t.Errorf("dead proxy hit %d times, want 1 (deprioritised after failure)", n)
	}

	for i := 0; i < flixFreePoolMaxFails; i++ {
		dead.fails.Add(1)
	}
	if n := len(p.snapshot()); n != 1 {
		t.Errorf("snapshot = %d, want 1 after dead proxy exceeds max fails", n)
	}
}

func TestFlixFreePoolNoteURLTracksLiveObjects(t *testing.T) {
	p := &flixFreePool{}
	sub, _ := url.Parse("https://lostdreamland.cc/subtitles/abc/abc_eng_1.srt")
	p.noteURL(sub)
	if got, _ := p.probeURL.Load().(string); got != sub.String() {
		t.Errorf("probeURL = %q", got)
	}
	seg, _ := url.Parse("https://vault-1.shadowcdn.top/v1/abc/seg-3-f1-v1-a0.webp")
	p.noteURL(seg)
	if got, _ := p.segURL.Load().(string); got != seg.String() {
		t.Errorf("segURL = %q", got)
	}
	pl, _ := url.Parse("https://fetch9.flixcloud.cc/_v7/x/key.bin")
	p.noteURL(pl)
	if got, _ := p.probeURL.Load().(string); got != sub.String() {
		t.Errorf("playlist host must not change probeURL, got %q", got)
	}
}

func TestFlixFreePoolEnabled(t *testing.T) {
	for _, v := range []string{"1", "true", "TRUE", "yes", "on"} {
		if !flixFreePoolEnabled(v) {
			t.Errorf("%q must enable", v)
		}
	}
	for _, v := range []string{"", "0", "false", "off", "no"} {
		if flixFreePoolEnabled(v) {
			t.Errorf("%q must not enable", v)
		}
	}
}

// The geo API URL built per page must stay a valid query (page is appended,
// not formatted into a query that already has parameters).
func TestFlixFreePoolGeoAPIPage(t *testing.T) {
	u, err := url.Parse(flixFreePoolGeoAPI + "3")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(u.RawQuery, "limit=100") || !strings.HasSuffix(u.RawQuery, "page=3") {
		t.Errorf("bad geo API query: %s", u.String())
	}
}

// FlixCloud mirrors sidecars across sibling subtitle CDNs; a 404 on one host
// must retry the identical path on the sibling (anime 177149 ep1: lostdreamland
// 404, fernbucket 200).
func TestFlixSubtitleAltURL(t *testing.T) {
	for _, tc := range []struct {
		in, want string
	}{
		{"https://lostdreamland.cc/subtitles/x/x_eng_2.ass", "https://fernbucket.cc/subtitles/x/x_eng_2.ass"},
		{"https://fernbucket.cc/subtitles/x/x_eng_2.ass", "https://lostdreamland.cc/subtitles/x/x_eng_2.ass"},
		{"https://lostdreamland.cc/subtitles/x/x.sup", "https://fernbucket.cc/subtitles/x/x.sup"},
		{"https://lostdreamland.cc/v1/x/seg-0.webp", ""},
		{"https://vault-97.yondercdn.space/subtitles/x/x_eng_2.ass", ""},
		{"https://lostdreamland.cc/other/x.ass", ""},
	} {
		u, err := url.Parse(tc.in)
		if err != nil {
			t.Fatal(err)
		}
		got := ""
		if alt := flixSubtitleAltURL(u); alt != nil {
			got = alt.String()
		}
		if got != tc.want {
			t.Errorf("flixSubtitleAltURL(%s) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestFlixSubtitleProbeTargets(t *testing.T) {
	got := flixSubtitleProbeTargets("https://lostdreamland.cc/subtitles/x/x.srt")
	if len(got) != 2 || got[0] != "https://lostdreamland.cc/subtitles/x/x.srt" ||
		got[1] != "https://fernbucket.cc/subtitles/x/x.srt" {
		t.Errorf("probe targets = %v", got)
	}
	seg := flixSubtitleProbeTargets("https://lostdreamland.cc/v1/x/seg-0.webp")
	if len(seg) != 1 || seg[0] != "https://lostdreamland.cc/v1/x/seg-0.webp" {
		t.Errorf("segment probe targets = %v", seg)
	}
}

type altHostRT struct {
	seen []string
}

func (rt *altHostRT) RoundTrip(r *http.Request) (*http.Response, error) {
	rt.seen = append(rt.seen, r.URL.Host)
	status, body := 404, `{"error":"Item not found"}`
	if r.URL.Host == "fernbucket.cc" {
		status, body = 200, "subtitle-bytes"
	}
	return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
}

// A subtitle 404 on one FlixCloud subtitle CDN retries the sibling host and
// returns its 200 without surfacing the miss.
func TestDoRequestFlixSubtitleHostFallback(t *testing.T) {
	rt := &altHostRT{}
	h := &Handlers{}
	h.proxyH2Client = &http.Client{Transport: rt}
	req, _ := http.NewRequest("GET", "https://lostdreamland.cc/subtitles/x/x_eng_2.ass", nil)
	req.Header.Set("Referer", "https://flixcloud.cc/")
	resp, err := h.doRequest(req, true)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d, want 200 via sibling host (seen %v)", resp.StatusCode, rt.seen)
	}
	if len(rt.seen) != 2 || rt.seen[1] != "fernbucket.cc" {
		t.Errorf("hosts tried = %v, want lostdreamland then fernbucket", rt.seen)
	}
}
