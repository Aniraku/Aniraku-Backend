package streaming

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// anipmFixture serves the full watch chain: ani mapping, bootstrap,
// settlar session, embed session, HLS playlists with real bytes.
type anipmFixture struct {
	server *httptest.Server
	base   string
}

func newAniPMFixture(t *testing.T) *anipmFixture {
	t.Helper()
	var base string
	mux := http.NewServeMux()
	mux.HandleFunc("/api/anime/ani/7", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"settlarId":900,"malId":700,"episodes":[
			{"number":1,"sourceNumber":1,"title":"Episode 1","sub":false,"dub":true},
			{"number":2,"sourceNumber":2,"title":"Episode 2","sub":true,"dub":true},
			{"number":3,"sourceNumber":3,"title":"Episode 3","sub":false,"dub":false}]}`)
	})
	mux.HandleFunc("/api/anime/search", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `[{"id":900,"routeId":"test-series-900","title":"Test Anime","anilistId":"7"}]`)
	})
	mux.HandleFunc("/api/anime/series/test-series-900", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":900,"routeId":"test-series-900","anilistId":"7","malId":700,"episodes":[{"number":1,"sourceNumber":1,"sub":false,"dub":true},{"number":2,"sourceNumber":2,"sub":true,"dub":true}]}`)
	})
	mux.HandleFunc("/api/anime/playback-bootstrap/settlar/900", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		w.Header().Set("Content-Type", "application/json")
		if q.Get("ep") == "1" {
			fmt.Fprint(w, `{"availability":{"sub":false,"dub":true},"settlarSelection":"SEL-1"}`)
			return
		}
		stream := base + "/backup/v1/stream?t=v1." + strings.Repeat("A", 16) + "." + strings.Repeat("B", 43)
		fmt.Fprintf(w, `{"availability":{"sub":true,"dub":true},"settlarSelection":"SEL-2","backupEmbed":{"available":true,"episode":2,"language":"sub","direct":{"stream":%q},"telemetry":{"token":"T"}}}`, stream)
	})
	mux.HandleFunc("/api/anime/settlar/session", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"embedUrl":%q}`, base+"/embed/v1?t=TOK")
	})
	mux.HandleFunc("/api/embed/session", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("t") != "TOK" {
			http.Error(w, "bad token", http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"source":%q,"kind":"hls","audioLang":"en","subtitles":[{"url":%q,"label":"English","lang":"en"}]}`,
			base+"/m/start", base+"/s/en.vtt")
	})
	mux.HandleFunc("/api/anime/skip", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"intro":{"start":10,"end":70},"outro":{"start":1300,"end":1400}}`)
	})
	mux.HandleFunc("/m/master.m3u8", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1000\n/m/media.m3u8\n")
	})
	mux.HandleFunc("/m/start", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, base+"/m/master.m3u8", http.StatusTemporaryRedirect)
	})
	mux.HandleFunc("/m/media.m3u8", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "#EXTM3U\n#EXTINF:10,\n/m/seg.ts\n")
	})
	mux.HandleFunc("/m/seg.ts", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte{0x47, 0x40, 0x00, 0x10})
	})
	mux.HandleFunc("/backup/v1/stream", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		master := base + "/backup/v1/h/" + strings.Repeat("C", 22) + "." + strings.Repeat("D", 22) + ".m3u8"
		track := base + "/backup/v1/v/" + strings.Repeat("E", 22) + "." + strings.Repeat("F", 22) + ".vtt"
		fmt.Fprintf(w, `{"master":%q,"tracks":[{"url":%q,"label":"English","lang":"en","default":true}],"skip":{"intro":{"start":5,"end":60},"outro":{"start":1200,"end":1300}}}`,
			master, track)
	})
	mux.HandleFunc("/backup/v1/h/", func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "media.m3u8") {
			fmt.Fprint(w, "#EXTM3U\n#EXTINF:10,\nseg.ts\n")
			return
		}
		fmt.Fprintf(w, "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1000\n%s/backup/v1/h/media.m3u8\n", base)
	})
	srv := httptest.NewServer(mux)
	base = srv.URL
	t.Cleanup(srv.Close)
	return &anipmFixture{server: srv, base: base}
}

func newAniPMTestProvider(f *anipmFixture) *AniPMProvider {
	p := NewAniPMProvider(zerolog.Nop(), f.base, f.base)
	p.client = f.server.Client()
	// Point the AniList fallback at the fixture (404) so tests stay offline.
	p.anilistURL = f.base + "/anilist"
	return p
}

func TestAniPMResolve(t *testing.T) {
	f := newAniPMFixture(t)
	p := newAniPMTestProvider(f)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	sr, err := p.FindEpisodeSource(ctx, "7", 1, "dub")
	if err != nil {
		t.Fatalf("FindEpisodeSource: %v", err)
	}
	if sr == nil || len(sr.Sources) != 1 {
		t.Fatalf("want 1 source, got %+v", sr)
	}
	src := sr.Sources[0]
	if !strings.HasSuffix(src.URL, "/m/master.m3u8") {
		t.Errorf("URL = %q, want fixture master", src.URL)
	}
	if src.Type != "hls" || src.Quality != "auto" || src.Verification != "proxy" {
		t.Errorf("meta = type %q quality %q verification %q", src.Type, src.Quality, src.Verification)
	}
	if len(sr.ServerNames) != 1 || sr.ServerNames[0] != "Warabi" {
		t.Errorf("ServerNames = %v, want [Warabi]", sr.ServerNames)
	}
	if len(src.Subtitles) != 1 || src.Subtitles[0].Lang != "en" {
		t.Errorf("subtitles = %+v, want 1 English track", src.Subtitles)
	}
	if sr.Intro == nil || sr.Intro.Start != 10 || sr.Outro == nil || sr.Outro.End != 1400 {
		t.Errorf("skips = %+v / %+v", sr.Intro, sr.Outro)
	}
	if sr.Headers["Referer"] != f.base+"/anime/" {
		t.Errorf("Referer = %q, want fixture base", sr.Headers["Referer"])
	}
}

func TestAniPMDubOnlyTitleHidesSub(t *testing.T) {
	f := newAniPMFixture(t)
	p := newAniPMTestProvider(f)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Strict per-lang: dub-only ep1 must not surface in a sub listing even
	// though the API would answer with an effectiveLanguage fallback.
	sr, err := p.FindEpisodeSource(ctx, "7", 1, "sub")
	if err != nil {
		t.Fatalf("FindEpisodeSource sub: %v", err)
	}
	if sr != nil {
		t.Fatalf("dub-only episode must hide sub, got %+v", sr)
	}
}

func TestAniPMBadAnilistID(t *testing.T) {
	p := NewAniPMProvider(zerolog.Nop(), "", "")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := p.FindEpisodeSource(ctx, "xx", 1, "dub"); err == nil {
		t.Fatal("want error for bad anilist id")
	}
}

// Daifuku: when the bootstrap offers backupEmbed.available with a
// direct.stream signed URL, the backup JSON (master + pinned tracks)
// becomes the second source named Daifuku. This is the shape the site
// player consumes today (2026-12-12); the old source/selection fields
// alone never surfaced a server for it.
func TestAniPMBackupDirectStream(t *testing.T) {
	f := newAniPMFixture(t)
	p := newAniPMTestProvider(f)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	sr, err := p.FindEpisodeSource(ctx, "7", 2, "sub")
	if err != nil {
		t.Fatalf("FindEpisodeSource: %v", err)
	}
	if sr == nil || len(sr.Sources) != 2 {
		t.Fatalf("want 2 sources (Warabi + Daifuku), got %+v", sr)
	}
	if len(sr.ServerNames) != 2 || sr.ServerNames[0] != "Warabi" || sr.ServerNames[1] != "Daifuku" {
		t.Errorf("ServerNames = %v, want [Warabi Daifuku]", sr.ServerNames)
	}
	backup := sr.Sources[1]
	wantMaster := "/backup/v1/h/" + strings.Repeat("C", 22) + "." + strings.Repeat("D", 22) + ".m3u8"
	if !strings.HasSuffix(backup.URL, wantMaster) {
		t.Errorf("backup URL = %q, want suffix %q", backup.URL, wantMaster)
	}
	if backup.Type != "hls" || backup.Verification != "proxy" {
		t.Errorf("backup meta = type %q verification %q", backup.Type, backup.Verification)
	}
	if len(backup.Subtitles) != 1 || backup.Subtitles[0].Lang != "en" {
		t.Errorf("backup subtitles = %+v, want 1 English track from direct JSON", backup.Subtitles)
	}
}
