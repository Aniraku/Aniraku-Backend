package streaming

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"github.com/Aniraku/Aniraku-Backend/internal/core"
	"github.com/Aniraku/Aniraku-Backend/internal/netguard"
)

const (
	novuscloudSiteDefault = "https://novuscloud.buzz"
	novuscloudAPIPath     = "/stream/getSources"
	novuscloudEmbedPath   = "/embed/%s/ani/%d/%d/%s?k=1"

	novuscloudSlugTTL           = 24 * time.Hour
	novuscloudResolveTTL        = 30 * time.Minute
	maxNovuscloudSlugEntries    = 500
	maxNovuscloudResolveEntries = 500
)

// novuscloudMirror is one Cloudflare mirror and its cute server name.
type novuscloudMirror struct {
	mirror string
	server string
}

var novuscloudMirrors = []novuscloudMirror{
	{mirror: "hd-1", server: "Nova"},
	{mirror: "hd-2", server: "Nebula"},
	{mirror: "hd-3", server: "Stella"},
	{mirror: "hd-4", server: "Lyra"},
}

// novuscloudResolveOrder is the mirror-resolution order. hd-4 ("Lyra") is
// deliberately last: its /stream/getSources endpoint answers with a
// deterministic ~5-8s server-side delay (measured live 2026-12-01 from two
// unrelated egresses, every title, fresh token, cf-cache-status: DYNAMIC),
// while hd-1..hd-3 answer in 0.2-0.9s. Resolving the slow mirror first
// consumed the whole collector budget, and the outage breaker then paused
// every mirror for 10 minutes. The getSources token is NOT bound to the
// embed path that minted it, so any fast mirror's token resolves quickly;
// ordering the fast mirrors first keeps the fan-out inside budget.
var novuscloudResolveOrder = []string{"hd-1", "hd-2", "hd-3", "hd-4"}

// novuscloudServerNames maps mirror IDs to cute space-themed server names.
var novuscloudServerNames = map[string]string{
	"hd-1": "Nova",
	"hd-2": "Nebula",
	"hd-3": "Stella",
	"hd-4": "Lyra",
}

type novuscloudSource struct {
	File    string `json:"file"`
	Type    string `json:"type"`
	Label   string `json:"label"`
	Kind    string `json:"kind"`
	Default bool   `json:"default"`
}

type novuscloudGetSourcesResponse struct {
	Sources []novuscloudSource `json:"sources"`
	Tracks  []novuscloudSource `json:"tracks"`
}

type novuscloudSlugEntry struct {
	showID  string
	title   string
	fetched time.Time
}

type novuscloudResolveKey struct {
	showID  string
	episode int
	mirror  string
	lang    string
}

type novuscloudResolvedEntry struct {
	result  *SourceResult
	fetched time.Time
}

type NovuscloudProvider struct {
	log       zerolog.Logger
	client    *http.Client
	site      string
	mirror    string // hd-1, hd-2, hd-3, hd-4
	server    string // Nova, Nebula, Stella, Lyra
	learnHost func(string)

	mu       sync.Mutex
	resolved map[novuscloudResolveKey]*novuscloudResolvedEntry

	// Outage breaker (same ladder as animegg): while novuscloud.buzz hangs,
	// every /servers call used to wait the full collector budget for its
	// timeouts (1251 hung GETs in 2h on 2026-11-04). After a hang strike
	// the provider pauses fail-fast; a healthy resolve lifts the pause
	// instantly.
	outageMu      sync.Mutex
	outageUntil   time.Time
	outageStrikes int
}

const (
	novusOutageProbeMin = 7 * time.Second // mirror budget is 8s; a resolve this slow hung
	novusOutageBase     = 10 * time.Minute
	novusOutageMax      = 60 * time.Minute
)

func NewNovuscloudProvider(log zerolog.Logger, site, mirror, server string) *NovuscloudProvider {
	if strings.TrimSpace(site) == "" {
		site = novuscloudSiteDefault
	}
	site = strings.TrimRight(site, "/")
	if strings.TrimSpace(mirror) == "" {
		mirror = "hd-1"
	}
	if strings.TrimSpace(server) == "" {
		server = novuscloudServerNames[mirror]
		if server == "" {
			server = "Nova"
		}
	}
	return &NovuscloudProvider{
		log:      log,
		client:   &http.Client{Timeout: 45 * time.Second, Transport: netguard.NewTransport()},
		site:     site,
		mirror:   mirror,
		server:   server,
		resolved: make(map[novuscloudResolveKey]*novuscloudResolvedEntry),
	}
}

func (p *NovuscloudProvider) Name() string { return "novuscloud" }

func (p *NovuscloudProvider) SetHostLearner(fn func(host string)) { p.learnHost = fn }

func (p *NovuscloudProvider) learnURLHost(raw string) {
	if p.learnHost == nil {
		return
	}
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return
	}
	p.learnHost(u.Hostname())
}

func (p *NovuscloudProvider) Search(ctx context.Context, title string) ([]SearchResult, error) {
	return nil, nil
}

func (p *NovuscloudProvider) FindEpisodes(ctx context.Context, providerID string) ([]Episode, error) {
	return nil, nil
}

// FindEpisodeSource resolves mirrors for one episode in novuscloudResolveOrder
// (fast mirrors first), returning as soon as one mirror yields sources. Each
// mirror's sources are published under that mirror's own server name.
//
// Resolution is sequential rather than a parallel fan-out on purpose: the
// getSources token is not bound to the embed path that minted it, so the
// first fast mirror answers for the whole provider, and a slow mirror
// (hd-4/Lyra's deterministic ~5-8s getSources delay) must not be paid for
// when an earlier mirror already succeeded. The per-mirror deadline bounds a
// hung mirror; the caller's collector budget bounds the whole call.
func (p *NovuscloudProvider) FindEpisodeSource(ctx context.Context, anilistID string, episode int, lang string) (*SourceResult, error) {
	id, err := strconv.Atoi(strings.TrimSpace(anilistID))
	if err != nil || id <= 0 {
		return nil, fmt.Errorf("novuscloud: bad anilist id %q", anilistID)
	}
	lang = strings.ToLower(strings.TrimSpace(lang))
	if lang != "dub" {
		lang = "sub"
	}
	if p.pausedOutage() {
		return nil, nil
	}

	for _, mirror := range novuscloudResolveOrder {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		// Per-mirror timeout so a slow or blocked mirror doesn't drag down
		// the whole resolve. 3s is enough for embed + API + probe on a
		// healthy mirror; a mirror that needs longer is the known-slow one.
		started := time.Now()
		mirrorCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		sr, err := p.resolveMirror(mirrorCtx, id, episode, lang, mirror)
		// Hang classification: a resolve that ran to the mirror deadline (or
		// any deadline-exceeded error) is a network hang; fast 404s and parse
		// failures are the server ANSWERING (healthy network, missing content).
		if sick := err != nil && (time.Since(started) >= novusOutageProbeMin || errors.Is(err, context.DeadlineExceeded)); sick {
			p.noteOutageHealth(false)
		} else {
			p.noteOutageHealth(true)
		}
		if err != nil {
			// A slow/hung mirror is skipped, not fatal: the next mirror may
			// answer. Only a parent cancellation ends the loop.
			if ctx.Err() != nil {
				cancel()
				return nil, ctx.Err()
			}
			cancel()
			continue
		}
		cancel()
		if sr != nil && len(sr.Sources) > 0 {
			return sr, nil
		}
	}
	return nil, nil
}

// pausedOutage reports whether the network path is inside a pause window.
func (p *NovuscloudProvider) pausedOutage() bool {
	p.outageMu.Lock()
	defer p.outageMu.Unlock()
	return time.Now().Before(p.outageUntil)
}

// noteOutageHealth records one resolve outcome: healthy clears the pause
// instantly, a hang opens/extends it (doubling ladder, 10min base).
func (p *NovuscloudProvider) noteOutageHealth(healthy bool) {
	p.outageMu.Lock()
	defer p.outageMu.Unlock()
	if healthy {
		if p.outageStrikes > 0 {
			p.log.Info().Str("server", p.server).Msg("novuscloud: outage pause lifted (mirror healthy again)")
		}
		p.outageStrikes = 0
		p.outageUntil = time.Time{}
		return
	}
	p.outageStrikes++
	d := novusOutageBase << (p.outageStrikes - 1)
	if d > novusOutageMax || d <= 0 {
		d = novusOutageMax
	}
	p.outageUntil = time.Now().Add(d)
	p.log.Warn().Str("server", p.server).Int("strike", p.outageStrikes).
		Dur("pause", d).Msg("novuscloud: mirror hung, outage pause opened")
}

// resolveMirror fetches the embed page for the given mirror, extracts the
// getSources token, calls the API, and probes every returned source URL.
func (p *NovuscloudProvider) resolveMirror(ctx context.Context, id int, episode int, lang string, mirror string) (*SourceResult, error) {
	server := novuscloudServerNames[mirror]
	if server == "" {
		server = "Nova"
	}
	key := novuscloudResolveKey{showID: strconv.Itoa(id), episode: episode, mirror: mirror, lang: lang}
	if cached := p.loadResolved(key); cached != nil {
		return cached, nil
	}

	// Step 1: fetch the embed page to extract the getSources token.
	embedURL := fmt.Sprintf("%s/embed/%s/ani/%d/%d/%s?k=1", p.site, mirror, id, episode, lang)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, embedURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", browserUA)
	req.Header.Set("Referer", p.site+"/")
	req.Header.Set("Origin", p.site)
	resp, err := p.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("novuscloud: embed HTTP %d (%s)", resp.StatusCode, server)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	html := string(body)

	// sourcesUrl = '/stream/getSources?t=<token>'
	re := regexp.MustCompile(`sourcesUrl\s*=\s*'/stream/getSources\?t=([^']+)'`)
	m := re.FindStringSubmatch(html)
	if len(m) < 2 {
		return nil, fmt.Errorf("novuscloud: no sourcesUrl token in embed page (%s)", server)
	}
	token := m[1]

	// Step 2: call the getSources API.
	getSourcesURL := p.site + novuscloudAPIPath + "?t=" + url.QueryEscape(token)
	req, err = http.NewRequestWithContext(ctx, http.MethodGet, getSourcesURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", browserUA)
	req.Header.Set("Referer", embedURL)
	req.Header.Set("Origin", p.site)
	req.Header.Set("Accept", "application/json")
	resp, err = p.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("novuscloud: getSources HTTP %d (%s)", resp.StatusCode, server)
	}
	rb, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	var parsed novuscloudGetSourcesResponse
	if err := json.Unmarshal(rb, &parsed); err != nil {
		return nil, fmt.Errorf("novuscloud: getSources decode: %w", err)
	}

	sr := &SourceResult{}
	for _, src := range parsed.Sources {
		u := strings.TrimSpace(src.File)
		if u == "" {
			continue
		}
		// Resolve relative URLs against the site.
		if !strings.HasPrefix(u, "http") {
			u = p.site + u
		}
		lu := strings.ToLower(u)
		var typ string
		switch {
		case strings.Contains(lu, ".m3u8"):
			typ = "hls"
		case strings.Contains(lu, ".mp4"):
			typ = "mp4"
		default:
			switch strings.ToLower(strings.TrimSpace(src.Type)) {
			case "hls":
				typ = "hls"
			case "mp4":
				typ = "mp4"
			default:
				continue
			}
		}
		// Probe before listing.
		var ok bool
		if typ == "hls" {
			ok = probeSegmentsLenient(ctx, p.client, u, p.site+"/", browserUA)
		} else {
			ok = probeMediaFileLenient(ctx, p.client, u, p.site+"/", browserUA)
		}
		if !ok {
			p.log.Debug().Str("url", u).Str("mirror", server).Msg("novuscloud: source blocked from this egress, dropping")
			continue
		}
		p.learnURLHost(u)
		sr.Sources = append(sr.Sources, core.Source{
			URL:          u,
			Type:         typ,
			Quality:      "auto",
			Verification: "proxy",
		})
		sr.ServerNames = append(sr.ServerNames, server)
	}

	// Collect subtitle tracks from the API response. Caption tracks (kind
	// "captions") with a URL are attached to every video source from this
	// mirror — subtitles belong to the episode, not to a specific CDN URL.
	var subs []core.Subtitle
	for _, tr := range parsed.Tracks {
		if strings.TrimSpace(tr.Kind) != "captions" || strings.TrimSpace(tr.File) == "" {
			continue
		}
		subURL := strings.TrimSpace(tr.File)
		if !strings.HasPrefix(subURL, "http") {
			subURL = p.site + subURL
		}
		// Probe the subtitle track (VTT) before attaching. VTT files are
		// plain text, not binary media, so they need their own probe.
		if !probeSubtitleLenient(ctx, p.client, subURL, p.site+"/", browserUA) {
			p.log.Debug().Str("url", subURL).Str("mirror", server).Msg("novuscloud: subtitle blocked from this egress, dropping")
			continue
		}
		p.learnURLHost(subURL)
		label := strings.TrimSpace(tr.Label)
		if label == "" {
			label = strings.TrimSpace(tr.Kind)
		}
		subs = append(subs, buildSubtitle(subURL, "", label, "en"))
	}

	if len(sr.Sources) == 0 {
		return nil, nil
	}
	// Attach subtitles to every source from this mirror.
	for i := range sr.Sources {
		sr.Sources[i].Subtitles = subs
	}
	p.storeResolved(key, sr)
	return sr, nil
}

// cache helpers
func (p *NovuscloudProvider) loadResolved(key novuscloudResolveKey) *SourceResult {
	p.mu.Lock()
	defer p.mu.Unlock()
	e, ok := p.resolved[key]
	if !ok || time.Since(e.fetched) >= novuscloudResolveTTL {
		if ok {
			delete(p.resolved, key)
		}
		return nil
	}
	return cloneSourceResult(e.result)
}

func (p *NovuscloudProvider) storeResolved(key novuscloudResolveKey, sr *SourceResult) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	for k, e := range p.resolved {
		if time.Since(e.fetched) > novuscloudResolveTTL {
			delete(p.resolved, k)
		}
	}
	if len(p.resolved) >= maxNovuscloudResolveEntries {
		var oldest novuscloudResolveKey
		var oldestAt time.Time
		first := true
		for k, e := range p.resolved {
			if first || e.fetched.Before(oldestAt) {
				oldest, oldestAt, first = k, e.fetched, false
			}
		}
		delete(p.resolved, oldest)
	}
	p.resolved[key] = &novuscloudResolvedEntry{result: cloneSourceResult(sr), fetched: now}
}
