package streaming

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/rs/zerolog"
)

func miruroFixture(t *testing.T, tracks string, pageTrack string) *MiruroProvider {
	t.Helper()
	var base string
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/availability", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"available":true,"tracks":%s}`, tracks)
	})
	if pageTrack != "" {
		mux.HandleFunc("/stream/anilist/212888/11/"+pageTrack, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			fmt.Fprint(w, `<html><head><title>strm.cx</title></head><body><script type="application/json" id="strmcx-stream">{"src":"https://tide.example.top/m/abcXYZ.m3u8","src_type":"application/x-mpegurl","tracks":[{"file":"https://tide.example.top/a/en.ass","label":"English","lang":"en","kind":"subtitles","default":"True"},{"file":"https://tide.example.top/a/fr.ass","label":"French","lang":"fr","kind":"subtitles","default":"False"}]}</script></body></html>`)
		})
	}
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	base = srv.URL
	p := NewMiruroProvider(zerolog.Nop())
	p.base = base
	p.apiBase = base
	p.client = srv.Client()
	return p
}

func TestMiruroSubPrefersSoftSubs(t *testing.T) {
	p := miruroFixture(t, `["hsub","ssub","dub"]`, "ssub")
	sr, err := p.FindEpisodeSource(context.Background(), "212888", 11, "sub")
	if err != nil || sr == nil || len(sr.Sources) != 1 {
		t.Fatalf("sr=%v err=%v", sr, err)
	}
	src := sr.Sources[0]
	if src.Type != "hls" || !strings.Contains(src.URL, "tide.example.top/m/abcXYZ.m3u8") {
		t.Errorf("bad source: %+v", src)
	}
	if len(src.Subtitles) != 2 || src.Subtitles[0].Lang != "en" || src.Subtitles[0].Label != "English" {
		t.Errorf("bad subtitles (default must sort first): %+v", src.Subtitles)
	}
	if sr.Headers["Origin"] != p.base || sr.Headers["Referer"] != p.base+"/" {
		t.Errorf("bad source headers: %+v", sr.Headers)
	}
}

func TestMiruroSubFallsBackToHardSubs(t *testing.T) {
	p := miruroFixture(t, `["hsub","dub"]`, "hsub")
	sr, err := p.FindEpisodeSource(context.Background(), "212888", 11, "sub")
	if err != nil || sr == nil {
		t.Fatalf("sr=%v err=%v", sr, err)
	}
}

func TestMiruroDubMissingReturnsNil(t *testing.T) {
	p := miruroFixture(t, `["ssub","hsub"]`, "")
	sr, err := p.FindEpisodeSource(context.Background(), "212888", 11, "dub")
	if err != nil || sr != nil {
		t.Fatalf("dub-only-missing must be nil,nil; got sr=%v err=%v", sr, err)
	}
}

func TestMiruroDubUsesDubTrack(t *testing.T) {
	p := miruroFixture(t, `["ssub","dub"]`, "dub")
	sr, err := p.FindEpisodeSource(context.Background(), "212888", 11, "dub")
	if err != nil || sr == nil {
		t.Fatalf("sr=%v err=%v", sr, err)
	}
}
