package streaming

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/rs/zerolog"

	"github.com/Aniraku/Aniraku-Backend/internal/core"
	"github.com/Aniraku/Aniraku-Backend/internal/netguard"
)

// MiruroProvider resolves direct HLS through strm.cx (Miruro's embed
// backend, listed by Pirates Moe as a large-library embed source).
//
// CHAIN (observed from the strm.cx playground + player pages):
//  1. GET {apiBase}/v1/availability?anilist_id={id}&episode_number={n}
//     -> {"available":true,"tracks":["hsub","ssub","dub"]}
//  2. GET {base}/stream/anilist/{id}/{n}/{track}
//     -> player page whose inline JSON (#strmcx-stream) carries the
//     direct master URL + subtitle tracks. No token/wasm dance: the
//     page is server-rendered with the resolved stream.
//  3. Master/variant/segments live on a rotating tide.* CDN that
//     requires Origin: https://strm.cx (verified live: 403 without
//     Origin, 200 #EXTM3U with it, from the production VPS). The
//     sealed source headers below carry Origin+Referer so the media
//     proxy presents the same profile the embed player sends.
//
// Track policy mirrors the other providers' strict per-lang rule: a
// dub request requires the dub track, a sub request prefers soft-subs
// (separate subtitle tracks) and falls back to hard-subbed, and a
// wrong-language-only episode yields no server at all.
const (
	miruroServerName = "Miruro"
)

type MiruroProvider struct {
	log     zerolog.Logger
	client  *http.Client
	base    string // player pages: https://strm.cx
	apiBase string // availability API: https://api.strm.cx
}

func NewMiruroProvider(log zerolog.Logger) *MiruroProvider {
	base := strings.TrimRight(os.Getenv("ANIRAKU_MIRURO_BASE"), "/")
	if base == "" {
		base = "https://strm.cx"
	}
	apiBase := strings.TrimRight(os.Getenv("ANIRAKU_MIRURO_API_BASE"), "/")
	if apiBase == "" {
		apiBase = "https://api.strm.cx"
	}
	return &MiruroProvider{
		client:  &http.Client{Timeout: 45 * time.Second, Transport: netguard.NewTransport(), CheckRedirect: netguard.NoRedirects},
		log:     log,
		base:    base,
		apiBase: apiBase,
	}
}

func (p *MiruroProvider) Name() string { return "miruro" }

func (p *MiruroProvider) Search(ctx context.Context, title string) ([]SearchResult, error) {
	return nil, fmt.Errorf("miruro search not implemented")
}

func (p *MiruroProvider) FindEpisodes(ctx context.Context, providerID string) ([]Episode, error) {
	return nil, fmt.Errorf("miruro episode listing not implemented")
}

type miruroAvailability struct {
	Available bool     `json:"available"`
	Tracks    []string `json:"tracks"`
}

type miruroStreamTrack struct {
	File    string          `json:"file"`
	Label   string          `json:"label"`
	Lang    string          `json:"lang"`
	Kind    string          `json:"kind"`
	Default json.RawMessage `json:"default"`
}

type miruroStreamPage struct {
	Src     string              `json:"src"`
	SrcType string              `json:"src_type"`
	Tracks  []miruroStreamTrack `json:"tracks"`
}

var miruroStreamJSONRe = regexp.MustCompile(`(?s)id="strmcx-stream"[^>]*>(.*?)</script>`)

func miruroTrackDefault(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	var b bool
	if err := json.Unmarshal(raw, &b); err == nil {
		return b
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return strings.EqualFold(s, "true")
	}
	var f float64
	if err := json.Unmarshal(raw, &f); err == nil {
		return f != 0
	}
	return false
}

func (p *MiruroProvider) FindEpisodeSource(ctx context.Context, providerID string, episode int, lang string) (*SourceResult, error) {
	// 1. Availability + track list.
	availURL := fmt.Sprintf("%s/v1/availability?anilist_id=%s&episode_number=%d",
		p.apiBase, url.QueryEscape(providerID), episode)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, availURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", browserUA)
	req.Header.Set("Accept", "application/json, application/problem+json")
	resp, err := p.client.Do(req)
	if err != nil {
		p.log.Warn().Err(err).Str("anilistId", providerID).Int("episode", episode).
			Msg("miruro: availability request failed")
		return nil, nil
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		p.log.Warn().Int("upstream_status", resp.StatusCode).Str("anilistId", providerID).Int("episode", episode).
			Msg("miruro: availability non-200")
		return nil, nil
	}
	var avail miruroAvailability
	if err := json.Unmarshal(body, &avail); err != nil || !avail.Available {
		return nil, nil
	}

	// 2. Strict per-lang track pick.
	track := ""
	has := func(name string) bool {
		for _, t := range avail.Tracks {
			if t == name {
				return true
			}
		}
		return false
	}
	if strings.EqualFold(lang, "dub") {
		if has("dub") {
			track = "dub"
		}
	} else {
		switch {
		case has("ssub"):
			track = "ssub"
		case has("hsub"):
			track = "hsub"
		}
	}
	if track == "" {
		return nil, nil
	}

	// 3. Player page -> inline stream JSON (direct master + subtitles).
	pageURL := fmt.Sprintf("%s/stream/anilist/%s/%d/%s", p.base, url.PathEscape(providerID), episode, track)
	preq, err := http.NewRequestWithContext(ctx, http.MethodGet, pageURL, nil)
	if err != nil {
		return nil, err
	}
	preq.Header.Set("User-Agent", browserUA)
	preq.Header.Set("Referer", p.base+"/")
	preq.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
	presp, err := p.client.Do(preq)
	if err != nil {
		p.log.Warn().Err(err).Str("anilistId", providerID).Int("episode", episode).
			Msg("miruro: stream page request failed")
		return nil, nil
	}
	pageBody, _ := io.ReadAll(io.LimitReader(presp.Body, 2<<20))
	presp.Body.Close()
	if presp.StatusCode != http.StatusOK {
		p.log.Warn().Int("upstream_status", presp.StatusCode).Str("anilistId", providerID).Int("episode", episode).
			Msg("miruro: stream page non-200")
		return nil, nil
	}
	m := miruroStreamJSONRe.FindSubmatch(pageBody)
	if m == nil {
		p.log.Warn().Str("anilistId", providerID).Int("episode", episode).
			Msg("miruro: stream page has no strmcx-stream JSON")
		return nil, nil
	}
	var page miruroStreamPage
	if err := json.Unmarshal(m[1], &page); err != nil {
		p.log.Warn().Err(err).Str("anilistId", providerID).Int("episode", episode).
			Msg("miruro: stream JSON parse failed")
		return nil, nil
	}
	if page.Src == "" || !strings.Contains(page.Src, ".m3u8") {
		p.log.Warn().Str("anilistId", providerID).Int("episode", episode).
			Str("srcType", page.SrcType).Msg("miruro: stream page has no HLS src")
		return nil, nil
	}

	var subs []core.Subtitle
	var defaultSubs []core.Subtitle
	for _, t := range page.Tracks {
		if t.Kind != "subtitles" || t.File == "" {
			continue
		}
		sub := core.Subtitle{URL: t.File, Lang: t.Lang, Label: t.Label}
		if miruroTrackDefault(t.Default) {
			defaultSubs = append(defaultSubs, sub)
		} else {
			subs = append(subs, sub)
		}
	}
	subs = append(defaultSubs, subs...)

	return &SourceResult{
		Sources: []core.Source{{
			URL:          page.Src,
			Type:         "hls",
			Quality:      "auto",
			Subtitles:    subs,
			Verification: "direct",
		}},
		Headers: map[string]string{
			"Referer":    p.base + "/",
			"Origin":     p.base,
			"User-Agent": browserUA,
		},
	}, nil
}
