package streaming

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"github.com/Aniraku/Aniraku-Backend/internal/core"
	"github.com/Aniraku/Aniraku-Backend/internal/netguard"
)

type contextKey string

const refreshKey contextKey = "refresh_cache"

func WithRefresh(ctx context.Context) context.Context {
	return context.WithValue(ctx, refreshKey, true)
}

func IsRefresh(ctx context.Context) bool {
	v, _ := ctx.Value(refreshKey).(bool)
	return v
}

// PlaybackVerdict ranks how a source can reach a player. Verdicts are soft
// ordering hints, never filters: a "dead" datacenter verdict does not mean
// the source is dead for a residential browser.
type PlaybackVerdict int

const (
	VerdictDead PlaybackVerdict = iota
	VerdictEmbed
	VerdictDirect
	VerdictProxy
)

func (v PlaybackVerdict) String() string {
	switch v {
	case VerdictProxy:
		return "proxy"
	case VerdictDirect:
		return "direct"
	case VerdictEmbed:
		return "embed"
	}
	return "dead"
}

type Manager struct {
	log       zerolog.Logger
	providers []Provider

	// Server-list stability is separate from provider caches. It keeps raw
	// results stable across identical requests and coalesces concurrent cold
	// fan-outs; the HTTP layer still wraps every URL per request.
	stabilityMu     sync.Mutex
	serverStability *serverStabilityCache
	// LearnHost, when set, receives hosts the provider chain itself verified
	// (probed stream manifests, subtitle tracks, download links) so the HTTP
	// layer can feed the media-proxy CDN allowlist and provider CDN rotation
	// never 403s at the gate.
	LearnHost func(host string)

	// hentai gate: hentai titles are served by Zoko (MAL-keyed) +
	// FlixCloud only; anikoto/animex must not receive any request
	// for them.
	httpClient  *http.Client
	hentaiMu    sync.Mutex
	hentaiCache map[int]hentaiEntry
}

type hentaiEntry struct {
	isHentai bool
	expires  time.Time
}

const maxHentaiCacheEntries = 2048

func (m *Manager) rememberHentai(animeID int, isHentai bool) {
	now := time.Now()
	m.hentaiMu.Lock()
	defer m.hentaiMu.Unlock()
	if len(m.hentaiCache) >= maxHentaiCacheEntries {
		for id, e := range m.hentaiCache {
			if now.After(e.expires) {
				delete(m.hentaiCache, id)
			}
		}
		for id := range m.hentaiCache {
			if len(m.hentaiCache) < maxHentaiCacheEntries {
				break
			}
			delete(m.hentaiCache, id)
		}
	}
	m.hentaiCache[animeID] = hentaiEntry{isHentai: isHentai, expires: now.Add(10 * time.Minute)}
}

// SetHostLearner registers the callback that receives provider-verified hosts.
func (m *Manager) SetHostLearner(fn func(host string)) {
	m.LearnHost = fn
	for _, p := range m.providers {
		if ak, ok := p.(*AnikotoProvider); ok {
			ak.SetHostLearner(fn)
		}
		if zk, ok := p.(*ZokoProvider); ok {
			zk.SetHostLearner(fn)
		}
		if ax, ok := p.(*AnimeXProvider); ok {
			ax.SetHostLearner(fn)
		}
		if nn, ok := p.(*NiNProvider); ok {
			nn.SetHostLearner(fn)
		}
		if ka, ok := p.(*KaaProvider); ok {
			ka.SetHostLearner(fn)
		}
		if ag, ok := p.(*AnimeGGProvider); ok {
			ag.SetHostLearner(fn)
		}
		if aw, ok := p.(*AniWavesProvider); ok {
			aw.SetHostLearner(fn)
		}

		if mv, ok := p.(*MegaVidProvider); ok {
			mv.SetHostLearner(fn)
		}
		if zb, ok := p.(*ZenbuProvider); ok {
			zb.SetHostLearner(fn)
		}
	}
}

type Provider interface {
	Name() string
	Search(ctx context.Context, title string) ([]SearchResult, error)
	FindEpisodes(ctx context.Context, providerID string) ([]Episode, error)
	FindEpisodeSource(ctx context.Context, providerID string, episode int, lang string) (*SourceResult, error)
}

type SearchResult struct {
	ID    string
	Title string
}

type Episode struct {
	Number int
	Title  string
	Filler bool
	Recap  bool
}

type SourceResult struct {
	Sources    []core.Source
	Headers    map[string]string
	Downloads  []core.DownloadLink
	ServerName string
	// ServerNames optionally names each entry of Sources in order (e.g.
	// Anikoto's Niko for the AniList-keyed stream, Momo for the MAL-keyed
	// one). appendNamedServers prefers these when the lengths match and
	// falls back to positional names otherwise, so providers that don't
	// set this behave exactly as before.
	ServerNames []string
	// Intro/Outro are provider skip segments, passed through to the client
	// so it can offer manual skip buttons.
	Intro *core.SkipTimestamp
	Outro *core.SkipTimestamp
}

// NewManager builds the provider set. Anikoto is primary (fully in-process:
// show resolve -> episode data-ids -> servers -> embed decrypt -> verified
// m3u8); AnimeX (plyr API, XOR-decoded direct URLs) is second; Zoko
// (ZokoAnime, AniList-keyed) is third; FlixCloud is the fallback for embed
// playback; AnimeGG (direct mp4, highest quality per mirror) and AniWaves
// (multi-rendition HLS masters) ride next; MegaVid
// (verified-lang MegaPlay) rides after them; Zenbu (zen-bu.cc stream
// index: primary and mirror HLS edges, segment-probed) rides after
// MegaVid. (Heave removed: every animeheaven.me gate, any
// episode, any show, served the same 3.7-second preroll ad instead of the
// episode. Zenime removed: arms API unreliable. OGFLix removed:
// api.anizen.tr challenged every request and every resolved edge was blocked
// , pure fan-out latency for nothing.) AniPM (ani.pm, AniList-keyed direct
// HLS) rides last in the /stream chain as the automatic backup server; its
// Warabi/Daifuku/Nama servers also ride the /servers fan-out.
//
// NOTE (operator): kaa.lt decrypted stream URLs are dual-language, one
// resolved URL serves both sub (ja-JP) and dub (en-US). A future kaa.lt
// provider must resolve once and share the result across langs, never fetch
// per-lang. Reference scraper: /home/ichigoat/kaa_stream_scraper.py
// (episodes API takes lang=ja-JP|en-US; the decrypted m3u8 covers both).
func NewManager(log zerolog.Logger) *Manager {
	m := &Manager{
		log: log,
		providers: []Provider{
			NewAnikotoProvider(log),
			NewAnimeXProvider(log, ""),
			NewZokoProvider(log),
			NewFlixCloudProvider(log),
			NewNiNProvider(log),
			NewKaaProvider(log, "", ""),
			NewAnimeGGProvider(log, "", ""),
			NewAniWavesProvider(log, "", ""),
			NewMegaVidProvider(log, ""),
			NewZenbuProvider(log, "", ""),
			NewNovuscloudProvider(log, "", "hd-1", "Nova"),
			NewNovuscloudProvider(log, "", "hd-2", "Nebula"),
			NewNovuscloudProvider(log, "", "hd-3", "Stella"),
			NewNovuscloudProvider(log, "", "hd-4", "Lyra"),
			NewAnvProvider(log),
			NewAnixoProvider(log),
			NewAniPMProvider(log, "", ""),
			NewMiruroProvider(log),
		},
		httpClient:      &http.Client{Timeout: 45 * time.Second, Transport: netguard.NewTransport()},
		hentaiCache:     map[int]hentaiEntry{},
		serverStability: newServerStabilityCache(),
	}
	return m
}

// isHentaiTitle reports whether the AniList title carries the Hentai genre
// or is flagged isAdult. Results are cached 10 minutes; on lookup failure the
// title is treated as non-hentai so playback never hard-fails on the gate.
func (m *Manager) isHentaiTitle(ctx context.Context, animeID int) bool {
	m.hentaiMu.Lock()
	if e, ok := m.hentaiCache[animeID]; ok && time.Now().Before(e.expires) {
		m.hentaiMu.Unlock()
		return e.isHentai
	}
	m.hentaiMu.Unlock()

	isHentai := false
	query := `{"query":"{ Media(id:` + strconv.Itoa(animeID) + `,type:ANIME){genres isAdult} }"}`
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, core.AnilistGraphQLEndpoint(), strings.NewReader(query))
	if err == nil {
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json")
		resp, err := m.httpClient.Do(req)
		if err == nil {
			body, rErr := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
			resp.Body.Close()
			if rErr == nil {
				var out struct {
					Data struct {
						Media struct {
							Genres  []string `json:"genres"`
							IsAdult bool     `json:"isAdult"`
						} `json:"Media"`
					} `json:"data"`
				}
				if json.Unmarshal(body, &out) == nil && out.Data.Media.Genres != nil {
					isHentai = containsHentai(out.Data.Media.Genres) || out.Data.Media.IsAdult
				}
			}
		}
	}

	m.rememberHentai(animeID, isHentai)
	return isHentai
}

// GetSources resolves sources using the default provider order (AniPM,
// Kaa, FlixCloud, MegaPlay, AnV, AnimeX, then the rest).
func (m *Manager) GetSources(ctx context.Context, title string, episode int, lang, quality string) (*core.StreamResult, error) {
	return m.GetSourcesForProvider(ctx, episode, "", lang, quality, 0)
}

// GetSourcesForProvider resolves sources for the requested provider/lang.
func (m *Manager) GetSourcesForProvider(ctx context.Context, episode int, provider, lang, quality string, animeID int) (*core.StreamResult, error) {
	return m.GetSourcesForProviderWithSlug(ctx, episode, provider, lang, quality, animeID, "")
}

// zokoPaused kills every ZokoAnime upstream call (server list, stream
// fallback chain, explicit provider requests) while it is unreliable.
// Currently unpaused: streams are back, reliability re-verified.
// Flip back to true if it degrades again; no other change needed.
// NOTE: download links no longer touch zokoanime.video at all, they come
// from AnimeDL (animedl_downloads.go, a separate domain), so this flag
// never affects them.
const zokoPaused = false

// animeggEnabled is the operator switch for the AnimeGG collector
// (2026-12-01): removed from the lineup under the no-embed policy. Tests
// flip it on to exercise the fan-out/last-good paths; production stays off.
var animeggEnabled = false

// GetSourcesForProviderWithSlug is the frontend-aware streaming entry point.
// slug is accepted for API compatibility; the Anikoto resolver maps AniList
// IDs itself, so the slug is unused today.
//
// Every return path goes through disambiguateStreamSubtitles: a /stream
// response must label duplicate same-language tracks ("English (1)",
// "English (2)") just like the /servers merge does, or a client that dedupes
// by lang keeps only the first file.
func (m *Manager) GetSourcesForProviderWithSlug(ctx context.Context, episode int, provider, lang, quality string, animeID int, slug string) (*core.StreamResult, error) {
	result, err := m.getSourcesForProviderWithSlug(ctx, episode, provider, lang, quality, animeID, slug)
	if result != nil {
		for i := range result.Sources {
			result.Sources[i].Subtitles = disambiguateSubtitleLangs(result.Sources[i].Subtitles)
		}
	}
	return result, err
}

func (m *Manager) getSourcesForProviderWithSlug(ctx context.Context, episode int, provider, lang, quality string, animeID int, slug string) (*core.StreamResult, error) {
	// Cute server names double as provider aliases (the server list shows
	// "Sunny", the explicit request sends "Sunny"): normalize them to the
	// family before anything else so both forms resolve identically.
	switch strings.ToLower(provider) {
	case "animegg", "sunny", "yolky", "eggy", "taiyaki":
		provider = "animegg"
	case "anv", "mikan", "nashi", "bana", "senbei":
		provider = "anv"
	case "anixo", "kohaku", "kompeito":
		provider = "anixo"
	case "aniwaves", "nami", "purin", "pudding", "custard", "flan", "coral", "pearl", "wavy", "bubbles", "shelly":
		provider = "aniwaves"
	case "zenbu", "zen-bu", "zenzai":
		provider = "zenbu"
	case "megavid", "vidy", "dorayaki":
		provider = "megavid"
	case "novuscloud", "novus", "matcha", "azuki", "kinako", "kuri":
		provider = "novuscloud"
	case "anikoto", "ichigo", "anko":
		provider = "anikoto"
	case "zoko", "zokoanime", "dango":
		provider = "zoko"
	case "nin", "supaplay", "ramune":
		provider = "supaplay"
	case "anipm", "yui", "mochi", "daifuku":
		provider = "anipm"
	}
	// Hentai titles are served by Zoko (MAL-keyed) + FlixCloud:
	// explicit requests for anikoto/animex are
	// rejected before any upstream call, and the fallback chain below
	// shrinks accordingly. Zoko only indexes hentai by MAL ID, so its
	// AniList-keyed attempt falls through to the MAL lookup inside
	// the provider.
	hentai := m.isHentaiTitle(ctx, animeID)
	if hentai {
		switch provider {
		case "anikoto", "ichigo", "anko", "animex", "yuki", "neko", "zuna", "sora", "supaplay", "ramune", "animegg", "taiyaki", "aniwaves", "purin", "megavid", "dorayaki", "zenbu", "zenzai", "anv", "mikan", "senbei", "nashi", "bana", "anixo", "kohaku", "kompeito", "novuscloud", "matcha", "azuki", "kinako", "kuri":
			return nil, fmt.Errorf("provider %q is not available for this title", provider)
		}
	}
	switch provider {
	case "anikoto":
		if hentai {
			return nil, fmt.Errorf("provider %q is not available for this title", provider)
		}
		result, err := m.tryAnikoto(ctx, animeID, episode, lang, quality)
		if err != nil {
			return nil, err
		}
		if result != nil && len(result.Sources) > 0 {
			return result, nil
		}
		return nil, fmt.Errorf("anikoto: no sources for this episode")
	case "animex", "yuki", "neko", "zuna", "sora":
		result, err := m.tryAnimeX(ctx, animeID, episode, lang, quality)
		if err != nil {
			return nil, err
		}
		if result != nil && len(result.Sources) > 0 {
			return result, nil
		}
		return nil, fmt.Errorf("animex: no sources for this episode")
	case "zoko", "zokoanime", "dango":
		// Frontend sends "zoko"; accept "zokoanime" as an alias. Backend
		// hits ZokoAnime (/stream/ani/{anilistId}/{ep}/{sub|dub}).
		if zokoPaused {
			return nil, fmt.Errorf("zoko is temporarily paused while reliability recovers")
		}
		result, err := m.tryZoko(ctx, animeID, episode, lang, quality)
		if err != nil {
			return nil, err
		}
		if result != nil && len(result.Sources) > 0 {
			return result, nil
		}
		return nil, fmt.Errorf("zoko: no sources for this episode")
	case "flixcloud":
		result, err := m.tryFlixCloudWithSlug(ctx, animeID, episode, lang, quality, slug)
		if err != nil {
			return nil, err
		}
		if result != nil && len(result.Sources) > 0 {
			return result, nil
		}
		return nil, fmt.Errorf("flixcloud: no sources for this episode")
	case "nin", "supaplay", "ramune":
		// Supaplay (anistream's embed lineup), SFW titles only: the
		// hentai reject above short-circuits adult titles before any
		// upstream call (Supaplay's API 502s them).
		result, err := m.tryNiN(ctx, animeID, episode, lang, quality)
		if err != nil {
			return nil, err
		}
		if result != nil && len(result.Sources) > 0 {
			return result, nil
		}
		return nil, fmt.Errorf("nin: no sources for this episode")
	case "kaa":
		// Explicit kaa requests are allowed for every title: the
		// decrypted krussdomi manifest serves sub and dub alike.
		result, err := m.tryKaa(ctx, animeID, episode, lang, quality)
		if err != nil {
			return nil, err
		}
		if result != nil && len(result.Sources) > 0 {
			return result, nil
		}
		return nil, fmt.Errorf("kaa: no sources for this episode")
	case "animegg", "sunny", "yolky", "eggy", "taiyaki":
		// Removed from the lineup (2026-12-01, operator): no embed policy.
		if !animeggEnabled {
			return nil, fmt.Errorf("animegg is not available")
		}
		result, err := m.tryAnimeGG(ctx, animeID, episode, lang, quality)
		if err != nil {
			return nil, err
		}
		if result != nil && len(result.Sources) > 0 {
			return result, nil
		}
		return nil, fmt.Errorf("animegg: no sources for this episode")
	case "aniwaves", "nami", "purin", "pudding", "custard", "flan", "coral", "pearl", "wavy", "bubbles", "shelly":
		// Disabled (2026-11-05, operator): the aniwaves edges hung to the
		// collector budget and the operator dropped the provider.
		return nil, fmt.Errorf("aniwaves is temporarily unavailable")
	case "megavid", "vidy", "dorayaki":
		result, err := m.tryMegaVid(ctx, animeID, episode, lang, quality)
		if err != nil {
			return nil, err
		}
		if result != nil && len(result.Sources) > 0 {
			return result, nil
		}
		return nil, fmt.Errorf("megavid: no sources for this episode")
	case "zenbu", "zen-bu", "zenzai":
		result, err := m.tryZenbu(ctx, animeID, episode, lang, quality)
		if err != nil {
			return nil, err
		}
		if result != nil && len(result.Sources) > 0 {
			return result, nil
		}
		return nil, fmt.Errorf("zenbu: no sources for this episode")
	case "anv", "mikan", "nashi", "bana", "senbei":
		result, err := m.tryAnv(ctx, animeID, episode, lang, quality)
		if err != nil {
			return nil, err
		}
		if result != nil && len(result.Sources) > 0 {
			return result, nil
		}
		return nil, fmt.Errorf("anv: no sources for this episode")
	case "anixo", "kohaku", "kompeito":
		result, err := m.tryAnixo(ctx, animeID, episode, lang, quality)
		if err != nil {
			return nil, err
		}
		if result != nil && len(result.Sources) > 0 {
			return result, nil
		}
		return nil, fmt.Errorf("anixo: no sources for this episode")
	case "anipm", "mochi", "daifuku":
		result, err := m.tryAniPM(ctx, animeID, episode, lang, quality)
		if err != nil {
			return nil, err
		}
		if result != nil && len(result.Sources) > 0 {
			return result, nil
		}
		return nil, fmt.Errorf("anipm: no sources for this episode")
	case "heave", "animeheaven", "mkissa", "chuu", "mua", "kissy", "smooch", "peck", "xoxo", "umi":
		return nil, fmt.Errorf("provider %q removed", "mkissa")
	case "novuscloud", "novus", "matcha", "azuki", "kinako", "kuri":
		result, err := m.tryNovuscloud(ctx, animeID, episode, lang, quality)
		if err != nil {
			return nil, err
		}
		if result != nil && len(result.Sources) > 0 {
			return result, nil
		}
		return nil, fmt.Errorf("novuscloud: no sources for this episode")
	case "miruro", "anmitsu":
		// The strm.cx Miruro provider (2026-12-12): first in the reranked
		// playback order (no watermark). This case must precede the
		// removed-provider aliases below, which belonged to the old
		// Miruro lineup dropped in November.
		result, err := m.tryMiruro(ctx, animeID, episode, lang, quality)
		if err != nil {
			return nil, err
		}
		if result != nil && len(result.Sources) > 0 {
			return result, nil
		}
		return nil, fmt.Errorf("miruro: no sources for this episode")
	case "hop", "bonk", "bee", "moo", "ally", "pewe", "kiwi", "mimi", "ogflix", "zenime", "tryembed", "astro", "beta", "skye", "zen", "pocky", "linda", "minto":
		return nil, fmt.Errorf("provider %q removed - use miruro, anikoto, zoko or flixcloud", provider)
	}
	var lastErr error
	// Automatic fallback order (2026-12-12 rerank, operator): Miruro
	// first, then AniPM, Kaa, FlixCloud, Zoko, AnimeX, AnV, AniXo,
	// NovusCloud, MegaPlay, Anikoto. The first provider that returns
	// sources wins; every later entry is only a backup.
	// Hentai titles only ever reach FlixCloud (Reanime embeds, covers
	// hentai) and Zoko (MAL-keyed, when unpaused); the gated providers
	// above are rejected before any upstream call.
	var candidates []func() (*core.StreamResult, error)
	if hentai {
		// FlixCloud first (2026-11-20, operator): the main server covers
		// hentai titles directly via Reanime.
		candidates = []func() (*core.StreamResult, error){
			func() (*core.StreamResult, error) {
				return m.tryFlixCloudWithSlug(ctx, animeID, episode, lang, quality, slug)
			},
		}
		if !zokoPaused {
			candidates = append(candidates,
				func() (*core.StreamResult, error) { return m.tryZoko(ctx, animeID, episode, lang, quality) })
		}
	} else {
		// Playback priority (2026-12-12 rerank, operator): Miruro first
		// (no watermark), AniPM, Kaa, FlixCloud, Zoko, AnimeX, AnV,
		// AniXo, NovusCloud, MegaPlay, Anikoto. Zenbu dropped here too
		// (removed from the lineup 2026-12-12; explicit requests still
		// reach tryZenbu through its provider case).
		candidates = []func() (*core.StreamResult, error){
			func() (*core.StreamResult, error) {
				return m.tryMiruro(ctx, animeID, episode, lang, quality)
			},
			func() (*core.StreamResult, error) {
				return m.tryAniPM(ctx, animeID, episode, lang, quality)
			},
			func() (*core.StreamResult, error) {
				return m.tryKaa(ctx, animeID, episode, lang, quality)
			},
			func() (*core.StreamResult, error) {
				return m.tryFlixCloudWithSlug(ctx, animeID, episode, lang, quality, slug)
			},
		}
		if !zokoPaused {
			candidates = append(candidates,
				func() (*core.StreamResult, error) { return m.tryZoko(ctx, animeID, episode, lang, quality) })
		}
		candidates = append(candidates,
			func() (*core.StreamResult, error) {
				return m.tryAnimeX(ctx, animeID, episode, lang, quality)
			},
			func() (*core.StreamResult, error) {
				return m.tryAnv(ctx, animeID, episode, lang, quality)
			},
			func() (*core.StreamResult, error) {
				return m.tryAnixo(ctx, animeID, episode, lang, quality)
			},
			func() (*core.StreamResult, error) {
				return m.tryNovuscloud(ctx, animeID, episode, lang, quality)
			},
			func() (*core.StreamResult, error) {
				return m.tryMegaVid(ctx, animeID, episode, lang, quality)
			},
			func() (*core.StreamResult, error) {
				return m.tryAnikoto(ctx, animeID, episode, lang, quality)
			})
		if animeggEnabled {
			candidates = append(candidates, func() (*core.StreamResult, error) {
				return m.tryAnimeGG(ctx, animeID, episode, lang, quality)
			})
		}
	}
	for _, try := range candidates {
		res, err := try()
		if err == nil && res != nil && len(res.Sources) > 0 {
			return res, nil
		}
		if err != nil {
			lastErr = err
		} else if lastErr == nil {
			lastErr = fmt.Errorf("no sources from provider")
		}
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, fmt.Errorf("no streaming source found for this episode")
}

// containsHentai returns true if the genre list contains the Hentai genre.
func containsHentai(genres []string) bool {
	for _, g := range genres {
		if strings.EqualFold(g, "hentai") {
			return true
		}
	}
	return false
}

// collectorBudget: wall-clock ceiling for every fan-out collector. 4s
// (2026-12-03): with AnimeGG and Supaplay removed, the slowest useful
// collector (Novuscloud) finishes in ~2.7s; 6s only added tail latency.
var collectorBudget = 4 * time.Second

// collectorSoftBudget: the fan-out barrier stops waiting at this point
// (instead of the hard collectorBudget) once the priority trio
// (AniPM/Kaa/FlixCloud) has reported with servers, so the first cold
// response lands fast. The outstanding collectors are NOT cancelled:
// they finish in the background (per-collector 4s budgets still apply)
// and a finisher goroutine merges their results into the stability
// snapshot, so the next request serves the complete list -- no provider
// is lost, it is only deferred past the first response.
var collectorSoftBudget = 3 * time.Second

// collectorTailExitAfter: earlier exit when the ONLY outstanding
// collectors are the known tail (zenbu/novuscloud -- slowest, and zenbu
// usually returns nothing after burning its whole budget). The priority
// trio must have reported with servers; the tail still completes in the
// background via the finisher, so nothing is lost beyond the first
// response.
var collectorTailExitAfter = 1500 * time.Millisecond

var collectorTailProviders = map[string]bool{"zenbu": true, "novuscloud": true}

// collectorFanOutResult is one collector's report to the fan-out barrier
// (and, after an early exit, to the background finisher).
type collectorFanOutResult struct {
	name    string
	servers []core.Server
}

const serverFanOutLifetime = 15 * time.Second

// FindAllServers lists every selectable server per lang (quality selection
// preserved). Ordering is deterministic: best playback verdict first (proxy >
// direct > embed > dead), then provider order. No server is hidden, dead
// providers simply contribute nothing. genres is used to skip providers
// that should not serve certain content (e.g. Anikoto is skipped for
// Hentai titles).
func (m *Manager) FindAllServers(ctx context.Context, animeID int, episode int, lang string, genres []string) (result []core.Server) {
	if lang == "" {
		lang = "sub"
	}

	// Bound genre lookup, fan-out, and post-processing together. Each
	// collector has its tighter budget below, while this deadline protects
	// the merge path and keeps the cold endpoint inside its 15-second contract.
	managerDeadline := time.Now().Add(serverFanOutLifetime)
	ctx, cancel := context.WithDeadline(ctx, managerDeadline)
	defer cancel()

	// All providers run AT ONCE (fan-out), then merge in fixed provider
	// order and rank by playback verdict.
	// Hentai gate: when the caller provides genres, trust them; otherwise
	// resolve them once (cached) so hentai titles never reach the gated
	// providers.
	hentai := containsHentai(genres)
	if !hentai && len(genres) == 0 {
		hentai = m.isHentaiTitle(ctx, animeID)
	}
	if ctx.Err() != nil {
		return nil
	}
	anilistID := fmt.Sprintf("%d", animeID)

	// A short raw-result snapshot keeps repeated identical requests from
	// seeing a different provider set on every upstream wobble. Proxy URLs
	// and request nonces are added by the HTTP handler after this function,
	// so they can never be frozen in this cache. refresh=1 forces a new round.
	cacheKey := serverRequestKey{animeID: animeID, episode: episode, lang: lang, hentai: hentai}
	stability := m.stability()
	refresh := IsRefresh(ctx)
	if !refresh {
		if cached, ok := stability.loadList(cacheKey, time.Now()); ok {
			m.log.Debug().
				Str("anilistId", anilistID).Int("episode", episode).Str("lang", lang).
				Int("servers", len(cached)).
				Msg("servers: stability snapshot hit")
			return cached
		}
	}

	// Identical cold requests share one fan-out. Without this, concurrent
	// viewers can each observe a different subset and race to replace the
	// stability snapshot with whichever upstreams answered in that round.
	flightKey := serverFlightKey{serverRequestKey: cacheKey, refresh: refresh}
	flight, leader := stability.beginFlight(flightKey)
	if !leader {
		select {
		case <-flight.done:
			return cloneServers(flight.servers)
		case <-ctx.Done():
			return nil
		}
	}
	// The elected request owns shared work for every waiter. Let that work
	// finish if the elected client disconnects, but preserve the manager's
	// absolute deadline so a detached fan-out cannot outlive the request budget.
	leaderCtx, leaderCancel := context.WithDeadline(context.WithoutCancel(ctx), managerDeadline)
	defer leaderCancel()
	ctx = leaderCtx
	defer func() {
		stability.finishFlight(flightKey, flight, result)
	}()

	// detachCtx survives this request returning, so collectors that
	// outlive an early barrier exit keep running (their per-collector
	// budgets still apply) and the background finisher can merge their
	// results into the snapshot. fanCtx (its child) is cancelled by
	// whoever owns the fan-out at that point: the barrier on the
	// all-reported path, the finisher otherwise. Neither is deferred.
	detachCtx, detachCancel := context.WithDeadline(context.WithoutCancel(ctx), managerDeadline)
	fanCtx, fanCancel := context.WithCancel(detachCtx)

	fanStart := time.Now()
	var dmu sync.Mutex
	// collectorMs: wall time per collector, logged after the merge. The
	// fan-out's latency IS its slowest collector, so the culprit gets
	// measured, not guessed.
	collectorMs := map[string]int64{}
	providerFallbacks := 0

	// run: per-collector budget + timing. Each collector gets its own
	// deadline off the request context, so a dead upstream cannot pin the
	// response past the ceiling (the inner ops inherit it and fail fast).
	run := func(name string, fn func(context.Context) []core.Server) []core.Server {
		start := time.Now()
		bctx, cancel := context.WithTimeout(fanCtx, collectorBudget)
		out := fn(bctx)
		cancel()
		dmu.Lock()
		collectorMs[name] = time.Since(start).Milliseconds()
		dmu.Unlock()
		return out
	}

	// Fan-out as data: every collector is one entry, waited as one batch.
	// enabled is computed per request: Anikoto, AnimeX, NiN, AnimeGG,
	// AniWaves, Zenbu, AnV and Anixo are never queried for hentai titles
	// (their APIs 502 those), while Zoko keeps serving via its MAL-keyed
	// path and FlixCloud via Reanime. Zoko additionally has its own
	// out-pause switch (zokoPaused) from the resolve gate.
	type fanOutEntry struct {
		name    string
		dst     *[]core.Server
		fn      func(context.Context, string, int, string) []core.Server
		enabled bool
	}
	// Fan-out launch + merge order follows the 2026-12-12 rerank
	// (providerPlayOrder): Miruro first (no watermark), AniPM, Kaa,
	// FlixCloud, Zoko, AnimeX, AnV, AniXo, NovusCloud, MegaPlay, Anikoto.
	entries := []fanOutEntry{
		{"miruro", nil, m.collectMiruroServers, !hentai},
		{"anipm", nil, m.collectAniPMServers, !hentai},
		{"kaa", nil, m.collectKaaServers, !hentai},
		{"flixcloud", nil, m.collectFlixServers, true},
		{"zoko", nil, m.collectZokoServers, !zokoPaused},
		{"animex", nil, m.collectAnimeXServers, !hentai},
		{"anv", nil, m.collectAnvServers, !hentai},
		{"anixo", nil, m.collectAnixoServers, !hentai},
		{"novuscloud", nil, m.collectNovuscloudServers, !hentai},
		{"megavid", nil, m.collectMegaVidServers, !hentai},
		{"anikoto", nil, m.collectAnikotoServers, !hentai},
		{"supaplay", nil, m.collectNiNServers, false}, // disabled (2026-12-03): 6s hangs, returns 0 sources; was the tail on /servers
		{"animegg", nil, m.collectAnimeGGServers, animeggEnabled && !hentai},
		// {"aniwaves", nil, m.collectAniWavesServers, !hentai}, // disabled (2026-11-05, operator): its edges hang to the collector budget (12s stalls, breaker strikes 6-9) and the operator dropped it from the lineup
		// zenbu removed from the lineup (2026-12-12): its megadown index
		// CF-blocks every server-side client class (403 for curl/Go/
		// impersonated browsers from datacenter AND residential egress);
		// megavid covers the same MegaPlay library through its own route.
		// mkissa removed (2026-11-21, operator): deleted from the lineup.
	}
	// Collectors report through a buffered results channel; only the
	// barrier (or its background finisher) writes result slots, so an
	// early exit cannot race collectors still finishing.
	results := make(chan collectorFanOutResult, len(entries))
	enabledCount := 0
	var enabledNames []string
	for _, e := range entries {
		if !e.enabled {
			continue
		}
		enabledCount++
		enabledNames = append(enabledNames, e.name)
		go func(e fanOutEntry) {
			fresh := run(e.name, func(cctx context.Context) []core.Server {
				return e.fn(cctx, anilistID, episode, lang)
			})
			if e.name == "megavid" {
				results <- collectorFanOutResult{e.name, fresh}
				return
			}
			stable, reused := stability.stabilizeProvider(providerRequestKey{
				serverRequestKey: cacheKey,
				provider:         e.name,
			}, fresh, true, time.Now())
			if reused {
				dmu.Lock()
				providerFallbacks++
				dmu.Unlock()
			}
			results <- collectorFanOutResult{e.name, stable}
		}(e)
	}

	// Fan-out barrier: wait for every collector, with two early exits --
	// the soft budget once the priority trio reported with servers, and
	// the hard budget unconditionally (a collector ignoring its context
	// can no longer pin the response past collectorBudget).
	reported := make(map[string]bool, enabledCount)
	collected := make(map[string][]core.Server, enabledCount)
	collectedServers := 0
	partial := false
	if enabledCount > 0 {
		onlyTailOutstanding := func() bool {
			for _, name := range enabledNames {
				if !reported[name] && !collectorTailProviders[name] {
					return false
				}
			}
			return true
		}
		softTimer := time.NewTimer(collectorSoftBudget)
		hardTimer := time.NewTimer(collectorBudget)
		softCh := softTimer.C
		var tailTimer *time.Timer
		var tailCh <-chan time.Time
		if collectorTailExitAfter > 0 {
			tailTimer = time.NewTimer(collectorTailExitAfter)
			tailCh = tailTimer.C
		}
	barrier:
		for len(reported) < enabledCount {
			select {
			case r := <-results:
				reported[r.name] = true
				collected[r.name] = r.servers
				collectedServers += len(r.servers)
				if collectorTailExitAfter > 0 && time.Since(fanStart) >= collectorTailExitAfter &&
					reported["miruro"] && reported["anipm"] && reported["kaa"] && collectedServers > 0 &&
					onlyTailOutstanding() {
					partial = true
					break barrier
				}
			case <-tailCh:
				// No receive event may ever come again (only the tail is
				// outstanding): re-check on the timer instead of sitting
				// until the soft budget.
				tailCh = nil
				if reported["miruro"] && reported["anipm"] && reported["kaa"] && collectedServers > 0 && onlyTailOutstanding() {
					partial = true
					break barrier
				}
			case <-softCh:
				softCh = nil
				if reported["miruro"] && reported["anipm"] && reported["kaa"] && collectedServers > 0 {
					partial = true
					break barrier
				}
			case <-hardTimer.C:
				partial = true
				break barrier
			}
		}
		softTimer.Stop()
		hardTimer.Stop()
		if tailTimer != nil {
			tailTimer.Stop()
		}
	}
	if partial {
		// First response ships what has reported; the stragglers keep
		// running (detached) and the finisher merges them into the
		// stability snapshot for the next request. Ownership of the
		// fan-out contexts moves to the finisher; this goroutine works
		// on deep-cloned pools so subtitle disambiguation cannot race it.
		snapshot := make(map[string][]core.Server, len(collected))
		for name, pool := range collected {
			snapshot[name] = cloneServers(pool)
		}
		go m.finishPartialFanOut(detachCtx, detachCancel, fanCancel, cacheKey, hentai, anilistID, episode, lang, collected, results, enabledCount-len(reported))
		collected = snapshot
	} else {
		fanCancel()
		detachCancel()
	}

	// Merged downloads for Zoko: Zoko's own link plus the already-fetched
	// Anikoto download links together, falling back to one downloads-only
	// Anikoto lookup when Anikoto streams were all CDN-blocked (no servers,
	// but downloads may still exist). No extra network call in the common
	// case, akServers was fetched in parallel above. The whole Anikoto
	// merge is skipped for hentai titles: it would send them to a gated
	// provider.
	allServers, mvReused := m.finishServerFanOut(ctx, cacheKey, hentai, anilistID, episode, lang, stability, collected)
	if mvReused {
		providerFallbacks++
	}
	if len(allServers) > 0 && ctx.Err() == nil {
		allServers = stability.storeList(cacheKey, allServers, time.Now())
	}

	dmu.Lock()
	logCollectorMs := make(map[string]int64, len(collectorMs))
	for k, v := range collectorMs {
		logCollectorMs[k] = v
	}
	logFallbacks := providerFallbacks
	dmu.Unlock()
	m.log.Info().
		Str("anilistId", anilistID).Int("episode", episode).Str("lang", lang).
		Int("servers", len(allServers)).
		Int("providerFallbacks", logFallbacks).
		Int64("totalMs", time.Since(fanStart).Milliseconds()).
		Interface("collectorMs", logCollectorMs).
		Msg("servers: fan-out complete")

	result = allServers
	return result
}

// finishServerFanOut merges per-provider pools into the ranked server
// list (downloads merges, MegaVid language verification, fixed provider
// order, subtitle disambiguation, verdict sort). It does not store the
// snapshot; callers do (the immediate path under the request context,
// the background finisher under its detached context).
func (m *Manager) finishServerFanOut(ctx context.Context, cacheKey serverRequestKey, hentai bool, anilistID string, episode int, lang string, stability *serverStabilityCache, pools map[string][]core.Server) ([]core.Server, bool) {
	zkServers := mergeZokoDownloads(ctx, m, pools["zoko"], pools["anikoto"], anilistID, episode, lang, hentai)
	nnServers := mergeNiNSubtitles(pools["supaplay"], pools["anikoto"], pools["animex"], zkServers, lang)
	mvServers := m.verifyMegaVidLang(ctx, pools["megavid"], pools["anikoto"], anilistID, episode, lang,
		len(pools["animex"])+len(pools["zoko"])+len(pools["flixcloud"])+len(pools["supaplay"])+len(pools["kaa"])+
			len(pools["animegg"])+len(pools["aniwaves"])+len(pools["anikoto"])+
			len(pools["zenbu"])+len(pools["novuscloud"]) > 0)
	mvServers, mvReused := stability.stabilizeProvider(providerRequestKey{
		serverRequestKey: cacheKey,
		provider:         "megavid",
	}, mvServers, true, time.Now())

	// Provider merge order is fixed (2026-12-12 rerank, operator):
	// Miruro, AniPM, Kaa, FlixCloud, Zoko, AnimeX, AnV, AniXo,
	// NovusCloud, MegaPlay, Anikoto, then the dormant pools.
	// serverVerdictRank below applies the same priority as the primary
	// sort key, so this order is what the player sees even when verdicts
	// differ.
	allServers := pools["miruro"]
	for _, pool := range [][]core.Server{pools["anipm"], pools["kaa"], pools["flixcloud"], zkServers, pools["animex"], pools["anv"], pools["anixo"], pools["novuscloud"], mvServers, pools["anikoto"], nnServers, pools["animegg"], pools["aniwaves"]} {
		allServers = append(allServers, pool...)
	}
	// Same-language subtitle tracks get distinguishable lang codes before
	// the list ships ("en", "en (Full Subtitles ...)"); applied here so
	// every provider benefits, not just anipm.
	for i := range allServers {
		for j := range allServers[i].Sources {
			allServers[i].Sources[j].Subtitles = disambiguateSubtitleLangs(allServers[i].Sources[j].Subtitles)
		}
	}
	sort.SliceStable(allServers, func(i, j int) bool {
		return serverVerdictRank(allServers[i]) > serverVerdictRank(allServers[j])
	})
	return allServers, mvReused
}

// finishPartialFanOut owns the fan-out after an early barrier exit: it
// collects the outstanding collectors' results (they were NOT cancelled,
// so slow-but-useful providers still land), merges the complete set and
// stores it as the stability snapshot for the next request. Cancels the
// fan-out contexts when done or when the detached deadline passes.
func (m *Manager) finishPartialFanOut(ctx context.Context, detachCancel, fanCancel context.CancelFunc, cacheKey serverRequestKey, hentai bool, anilistID string, episode int, lang string, pools map[string][]core.Server, results <-chan collectorFanOutResult, remaining int) {
	defer fanCancel()
	defer detachCancel()
	for remaining > 0 {
		select {
		case r := <-results:
			pools[r.name] = r.servers
			remaining--
		case <-ctx.Done():
			return
		}
	}
	stability := m.stability()
	merged, _ := m.finishServerFanOut(ctx, cacheKey, hentai, anilistID, episode, lang, stability, pools)
	if len(merged) > 0 && ctx.Err() == nil {
		stability.storeList(cacheKey, merged, time.Now())
	}
	m.log.Info().
		Str("anilistId", anilistID).Int("episode", episode).Str("lang", lang).
		Int("servers", len(merged)).
		Msg("servers: background fan-out complete, snapshot updated")
}

// cuteServerNames maps the internal display names onto the sweets theme
// (2026-11-04 operator rename). Already-sweet names (Momo = peach, Yuzu =
// citron, Hana = flower, Mikan = tangerine) keep their name; the rest got
// Japanese sweets with a matching vibe. Old names remain valid as provider
// aliases in GetSourcesForProviderWithSlug so app preferences survive.
var cuteServerNames = map[string]string{
	"Niko": "Ichigo", // strawberry
	"Nico": "Anko",   // red bean
	"Zoko": "Dango",  // sweet dumpling
	"NiN":  "Ramune", // marble soda
	"Nami": "Purin",  // caramel pudding
	"Yui":  "Mochi", "Vidy": "Dorayaki",
	"Sunny":  "Taiyaki",
	"Nova":   "Matcha",
	"Nebula": "Azuki",
	"Stella": "Kinako",
	"Lyra":   "Kuri", // chestnut
	"Kohaku": "Kompeito",
	"Nuri":   "Manju",
	"Miruro": "Anmitsu",
	"Kaa":    "Kashi", // 菓子, sweets
	"Zenbu":  "Zenzai",
	"Yuta":   "Yokan",
	"Syota":  "Monaka",
	"Mike":   "Mikan",
}

func cuteServerName(name string) string {
	if v, ok := cuteServerNames[name]; ok && v != "" {
		return v
	}
	return name
}

// appendNamedServers maps a provider's source list onto display names
// (Ichigo/Anko, Yokan/Monaka/Mikan, ...). When there are more sources than
// names, extras collide on the last name, on a collision the source with the
// richer subtitle track list wins, the other is dropped, so a display name
// never appears twice in the server list.
func appendNamedServers(out []core.Server, serverNames []string, provider, lang string, sr *SourceResult) []core.Server {
	nameIndex := make(map[string]int, len(serverNames))
	for i, src := range sr.Sources {
		name := serverNames[len(serverNames)-1]
		if i < len(serverNames) {
			name = serverNames[i]
		}
		// A result may name its own sources (Anikoto: Ichigo for the
		// AniList-keyed stream, Anko for the MAL-keyed one), that wins
		// over positional naming so each key keeps its slot even when
		// the other key is missing.
		if len(sr.ServerNames) == len(sr.Sources) && sr.ServerNames[i] != "" {
			name = sr.ServerNames[i]
		}
		name = cuteServerName(name)
		if idx, ok := nameIndex[name]; ok {
			if len(src.Subtitles) > len(out[idx].Sources[0].Subtitles) {
				out[idx].Sources = []core.Source{src}
			}
			continue
		}
		nameIndex[name] = len(out)
		out = append(out, core.Server{
			Name:      name,
			Provider:  provider,
			Lang:      lang,
			Sources:   []core.Source{src},
			Headers:   sr.Headers,
			Downloads: sr.Downloads,
		})
	}
	return out
}

// collectFlixServers maps FlixCloud sources to Yuta/Syota/Mike servers.
func (m *Manager) collectFlixServers(ctx context.Context, anilistID string, episode int, lang string) []core.Server {
	var out []core.Server
	for _, prov := range m.providers {
		fc, ok := prov.(*FlixCloudProvider)
		if !ok {
			continue
		}
		sr, err := fc.FindEpisodeSource(ctx, anilistID, episode, lang)
		if err != nil {
			m.log.Warn().Err(err).Str("provider", "flixcloud").Str("anilistId", anilistID).
				Int("episode", episode).Str("lang", lang).Msg("servers: provider failed")
			continue
		}
		if sr == nil || len(sr.Sources) == 0 {
			continue // the provider logs its own reason (Warn inside flixcloud.go)
		}
		sr = m.withDubSubtitles(ctx, "flixcloud", lang, anilistID, episode, sr)
		out = appendNamedServers(out, []string{"Yuta", "Syota", "Mike"}, "flixcloud", lang, sr)
	}
	return out
}

// collectAnikotoServers maps Anikoto sources to Niko + Momo servers.
func (m *Manager) collectAnikotoServers(ctx context.Context, anilistID string, episode int, lang string) []core.Server {
	var out []core.Server
	for _, prov := range m.providers {
		ak, ok := prov.(*AnikotoProvider)
		if !ok {
			continue
		}
		sr, err := ak.FindEpisodeSource(ctx, anilistID, episode, lang)
		if err != nil {
			m.log.Warn().Err(err).Str("provider", "anikoto").Str("anilistId", anilistID).
				Int("episode", episode).Str("lang", lang).Msg("servers: provider failed")
			continue
		}
		if sr == nil || len(sr.Sources) == 0 {
			continue // the provider logs why (dropped servers / CDN block)
		}
		sr = m.withDubSubtitles(ctx, "anikoto", lang, anilistID, episode, sr)
		out = appendNamedServers(out, anikotoServers[:], "anikoto", lang, sr)
	}
	return out
}

// collectZokoServers maps ZokoAnime sources to the single "Zoko" server.
// The provider stays probe-verified + proxied (never direct): ZokoProvider
// drops CDN-blocked manifests before they can surface here.
func (m *Manager) collectZokoServers(ctx context.Context, anilistID string, episode int, lang string) []core.Server {
	var out []core.Server
	for _, prov := range m.providers {
		zk, ok := prov.(*ZokoProvider)
		if !ok {
			continue
		}
		sr, err := zk.FindEpisodeSource(ctx, anilistID, episode, lang)
		if err != nil {
			m.log.Warn().Err(err).Str("provider", "zoko").Str("anilistId", anilistID).
				Int("episode", episode).Str("lang", lang).Msg("servers: provider failed")
			continue
		}
		if sr == nil || len(sr.Sources) == 0 {
			continue // CDN-blocked or missing episode (logged inside zoko.go)
		}
		sr = m.withDubSubtitles(ctx, "zoko", lang, anilistID, episode, sr)
		out = appendNamedServers(out, []string{zokoServerName}, "zoko", lang, sr)
	}
	return out
}

// collectMiruroServers maps strm.cx (Miruro) sources to the single
// Miruro server (cute-renamed Anmitsu at mint time).
func (m *Manager) collectMiruroServers(ctx context.Context, anilistID string, episode int, lang string) []core.Server {
	var out []core.Server
	for _, prov := range m.providers {
		mp, ok := prov.(*MiruroProvider)
		if !ok {
			continue
		}
		sr, err := mp.FindEpisodeSource(ctx, anilistID, episode, lang)
		if err != nil {
			m.log.Warn().Err(err).Str("provider", "miruro").Str("anilistId", anilistID).
				Int("episode", episode).Str("lang", lang).Msg("servers: provider failed")
			continue
		}
		if sr == nil || len(sr.Sources) == 0 {
			continue // provider logs its own reason (Warn inside miruro.go)
		}
		sr = m.withDubSubtitles(ctx, "miruro", lang, anilistID, episode, sr)
		out = appendNamedServers(out, []string{miruroServerName}, "miruro", lang, sr)
	}
	return out
}

// tryMiruro resolves one episode through the Miruro provider (strm.cx)
// for explicit provider requests and the automatic fallback chain, where
// it now leads the 2026-12-12 rerank. Mirrors collectMiruroServers:
// provider owns probing/verification, manager adds dub subtitles and the
// quality filter.
func (m *Manager) tryMiruro(ctx context.Context, animeID int, episode int, lang, quality string) (*core.StreamResult, error) {
	for _, prov := range m.providers {
		mp, ok := prov.(*MiruroProvider)
		if !ok {
			continue
		}
		m.log.Info().Int("animeId", animeID).Int("episode", episode).Str("lang", lang).Msg("trying miruro")
		source, err := mp.FindEpisodeSource(ctx, strconv.Itoa(animeID), episode, lang)
		if err != nil {
			return nil, fmt.Errorf("miruro failed: %w", err)
		}
		if source == nil || len(source.Sources) == 0 {
			return nil, nil
		}
		source = m.withDubSubtitles(ctx, "miruro", lang, strconv.Itoa(animeID), episode, source)
		return m.applyQualityFilter(source, quality), nil
	}
	return nil, fmt.Errorf("miruro provider not configured")
}

// collectNiNServers maps Supaplay (NiN) sources to the single "NiN" server.
// The shipped URL is Supaplay's authless hls-proxy relay, probe-verified
// before it can surface (a relay the probe cannot reach
// would only produce 502s through the media proxy).
func (m *Manager) collectNiNServers(ctx context.Context, anilistID string, episode int, lang string) []core.Server {
	var out []core.Server
	for _, prov := range m.providers {
		nn, ok := prov.(*NiNProvider)
		if !ok {
			continue
		}
		sr, err := nn.FindEpisodeSource(ctx, anilistID, episode, lang)
		if err != nil {
			m.log.Warn().Err(err).Str("provider", "supaplay").Str("anilistId", anilistID).
				Int("episode", episode).Str("lang", lang).Msg("servers: provider failed")
			continue
		}
		if sr == nil || len(sr.Sources) == 0 {
			continue // blocked relay or missing episode (logged inside nin.go)
		}
		sr = m.withDubSubtitles(ctx, "supaplay", lang, anilistID, episode, sr)
		out = appendNamedServers(out, []string{ninServerName}, "supaplay", lang, sr)
	}
	return out
}

// mergeZokoDownloads merges the Anikoto download links into the Zoko
// servers alongside Zoko's own link (deduped by URL, Zoko's own first).
// Stream sources are never mixed, only Downloads. Anikoto direct-only
// resolution carries no download links, so in practice this merges nothing
// today; the loop stays for any future provider-side downloads. hentai
// titles skip the merge entirely: Anikoto is gated for them, so only
// Zoko's own links survive.
func mergeZokoDownloads(ctx context.Context, m *Manager, zkServers, akServers []core.Server, anilistID string, episode int, lang string, hentai bool) []core.Server {
	if len(zkServers) == 0 || hentai {
		return zkServers
	}
	var links []core.DownloadLink
	for _, s := range akServers {
		links = mergeDownloadLinks(links, s.Downloads)
	}
	for i := range zkServers {
		zkServers[i].Downloads = mergeDownloadLinks(zkServers[i].Downloads, links)
	}
	return zkServers
}

// mergeNiNSubtitles attaches verified subtitle tracks to NiN's servers from
// the sibling collectors of the same episode, in order Niko -> animex (Mochi
// et al) -> Zoko. Supaplay's own tracks are unusable from every path we
// have (rawFile hosts TLS-blocked from this egress, its subtitle-proxy 404s,
// the frontend's proxy hits the same walls), while the borrowed tracks point
// at hosts the frontend already proxies fine, same episode, same timings.
// Without a donor NiN simply ships no subs; it never resurrects its own.
func mergeNiNSubtitles(nnServers, akServers, axServers, zkServers []core.Server, lang string) []core.Server {
	if len(nnServers) == 0 {
		return nnServers
	}
	// Dub listings carry their default subtitles, except Sora (animex),
	// whose sources already received the nico files via withDubSubtitles,
	// never overwrite those with provider dub files; only fill sources
	// that somehow have none (nico unavailable for the title).
	fillEmptyOnly := strings.EqualFold(lang, "dub")
	var donor []core.Subtitle
	for _, pool := range [][]core.Server{akServers, axServers, zkServers} {
		for _, s := range pool {
			for _, src := range s.Sources {
				if len(src.Subtitles) > 0 {
					donor = src.Subtitles
					break
				}
			}
			if donor != nil {
				break
			}
		}
		if donor != nil {
			break
		}
	}
	if donor == nil {
		return nnServers
	}
	for i := range nnServers {
		for j := range nnServers[i].Sources {
			if fillEmptyOnly && len(nnServers[i].Sources[j].Subtitles) > 0 {
				continue
			}
			subs := make([]core.Subtitle, len(donor))
			copy(subs, donor)
			nnServers[i].Sources[j].Subtitles = subs
		}
	}
	return nnServers
}

// mergeDownloadLinks dedupes download links by URL, keeping primary order.
func mergeDownloadLinks(primary, fallback []core.DownloadLink) []core.DownloadLink {
	seen := make(map[string]bool, len(primary)+len(fallback))
	out := make([]core.DownloadLink, 0, len(primary)+len(fallback))
	for _, d := range primary {
		if d.URL == "" || seen[d.URL] {
			continue
		}
		seen[d.URL] = true
		out = append(out, d)
	}
	for _, d := range fallback {
		if d.URL == "" || seen[d.URL] {
			continue
		}
		seen[d.URL] = true
		out = append(out, d)
	}
	return out
}

// serverVerdictRank maps a server's best per-source verification tag to a
// comparable rank (proxy > direct > embed > dead).
// providerPlayOrder is the operator's playback priority (2026-12-12
// rerank): Miruro first (no watermark), then AniPM, Kaa, FlixCloud,
// Zoko, AnimeX, AnV, AniXo, NovusCloud, then MegaPlay (megavid) and
// Anikoto. It is the PRIMARY sort key; the playback verdict only breaks
// ties inside one provider, so a healthy provider can never be demoted
// below a lower-priority one. Inside AnimeX the Hana server (nero)
// always leads its provider tier (operator: "especially Hana") via the
// +5 bonus in serverVerdictRank — smaller than the 100-point provider
// spacing, larger than the 0-3 verdict spread.
var providerPlayOrder = map[string]int{
	"miruro":     110,
	"anipm":      100,
	"kaa":        90,
	"flixcloud":  80,
	"zoko":       70,
	"animex":     60,
	"anv":        50,
	"anixo":      40,
	"novuscloud": 30,
	"megavid":    20,
	"anikoto":    10,
}

func serverVerdictRank(s core.Server) int {
	if base, ok := providerPlayOrder[s.Provider]; ok {
		rank := base*10 + playbackVerdictRank(s)
		if s.Provider == "animex" && s.Name == "Hana" {
			rank += 5
		}
		return rank
	}
	return playbackVerdictRank(s)
}

// playbackVerdictRank ranks a server by how it can reach a player:
// proxy > direct > embed > dead.
func playbackVerdictRank(s core.Server) int {
	best := 0
	for _, src := range s.Sources {
		switch src.Verification {
		case "proxy":
			return 3
		case "direct":
			if best < 2 {
				best = 2
			}
		case "embed":
			if best < 1 {
				best = 1
			}
		}
	}
	return best
}

func (m *Manager) getFlixCloudProvider() *FlixCloudProvider {
	for _, p := range m.providers {
		if fc, ok := p.(*FlixCloudProvider); ok {
			return fc
		}
	}
	return nil
}

func (m *Manager) tryFlixCloudWithSlug(ctx context.Context, animeID int, episode int, lang, quality, slug string) (*core.StreamResult, error) {
	fc := m.getFlixCloudProvider()
	if fc == nil {
		return nil, fmt.Errorf("flixcloud provider not configured")
	}

	m.log.Info().Int("animeId", animeID).Int("episode", episode).Str("lang", lang).Msg("trying flixcloud")

	anilistID := fmt.Sprintf("%d", animeID)
	source, err := fc.FindEpisodeSource(ctx, anilistID, episode, lang)
	if err != nil {
		return nil, fmt.Errorf("flixcloud failed: %w", err)
	}
	if source == nil || len(source.Sources) == 0 {
		return nil, nil
	}
	source = m.withDubSubtitles(ctx, "flixcloud", lang, anilistID, episode, source)

	return m.applyQualityFilter(source, quality), nil
}

func (m *Manager) getAnikotoProvider() *AnikotoProvider {
	for _, p := range m.providers {
		if ak, ok := p.(*AnikotoProvider); ok {
			return ak
		}
	}
	return nil
}

func (m *Manager) tryAnikoto(ctx context.Context, animeID int, episode int, lang, quality string) (*core.StreamResult, error) {
	ak := m.getAnikotoProvider()
	if ak == nil {
		return nil, fmt.Errorf("anikoto provider not configured")
	}

	m.log.Info().Int("animeId", animeID).Int("episode", episode).Str("lang", lang).Msg("trying anikoto")

	anilistID := fmt.Sprintf("%d", animeID)
	source, err := ak.FindEpisodeSource(ctx, anilistID, episode, lang)
	if err != nil {
		return nil, fmt.Errorf("anikoto failed: %w", err)
	}
	if source == nil || len(source.Sources) == 0 {
		return nil, nil
	}
	source = m.withDubSubtitles(ctx, "anikoto", lang, anilistID, episode, source)

	return m.applyQualityFilter(source, quality), nil
}

func (m *Manager) getZokoProvider() *ZokoProvider {
	for _, p := range m.providers {
		if zk, ok := p.(*ZokoProvider); ok {
			return zk
		}
	}
	return nil
}

func (m *Manager) getNiNProvider() *NiNProvider {
	for _, p := range m.providers {
		if nn, ok := p.(*NiNProvider); ok {
			return nn
		}
	}
	return nil
}

func (m *Manager) getAnimeXProvider() *AnimeXProvider {
	for _, p := range m.providers {
		if ax, ok := p.(*AnimeXProvider); ok {
			return ax
		}
	}
	return nil
}

// tryAnimeX resolves an AnimeX stream (plyr API with XOR-decoded direct URLs).
func (m *Manager) tryAnimeX(ctx context.Context, animeID int, episode int, lang, quality string) (*core.StreamResult, error) {
	ax := m.getAnimeXProvider()
	if ax == nil {
		return nil, fmt.Errorf("animex provider not configured")
	}

	m.log.Info().Int("animeId", animeID).Int("episode", episode).Str("lang", lang).Msg("trying animex")

	anilistID := fmt.Sprintf("%d", animeID)
	source, err := ax.FindEpisodeSource(ctx, anilistID, episode, lang)
	if err != nil {
		return nil, fmt.Errorf("animex failed: %w", err)
	}
	if source == nil || len(source.Sources) == 0 {
		return nil, nil
	}
	source = m.withDubSubtitles(ctx, "animex", lang, anilistID, episode, source)

	return m.applyQualityFilter(source, quality), nil
}

// collectAnimeXServers maps AnimeX sources to servers. Every sub-provider
// the plyr page lists (Mochi/yuki, Chibi/neko, Kira/zuna, Lumi/beep, Anzu/loli,
// Sora, ...) that resolves becomes its own named server, first source wins
// if a sub-provider returns several. Results keep their per-provider
// Referer/UA headers (result-level), so they must map 1:1 onto servers.
func (m *Manager) collectAnimeXServers(ctx context.Context, anilistID string, episode int, lang string) []core.Server {
	var out []core.Server
	for _, prov := range m.providers {
		ax, ok := prov.(*AnimeXProvider)
		if !ok {
			continue
		}
		results, err := ax.FindAllEpisodeSources(ctx, anilistID, episode, lang)
		if err != nil && len(results) == 0 {
			m.log.Warn().Err(err).Str("provider", "animex").Str("anilistId", anilistID).
				Int("episode", episode).Str("lang", lang).Msg("servers: provider failed")
			continue
		}
		for _, sr := range results {
			if sr == nil || len(sr.Sources) == 0 {
				continue // silent skip
			}
			name := sr.ServerName
			if name == "" {
				name = "Nuri"
			}
			sr = m.withDubSubtitles(ctx, "animex", lang, anilistID, episode, sr)
			out = appendNamedServers(out, []string{name}, "animex", lang, sr)
		}
	}
	// The broad provider sweep is deliberately strict and can lose every
	// sub-provider when one plyr/API draw is challenged, even though the
	// normal first-source resolver can still return a playable source. Keep
	// that working Animex path visible instead of publishing no Animex server.
	if !hasProvider(out, "animex") {
		_, parseErr := strconv.Atoi(anilistID)
		ax := m.getAnimeXProvider()
		var sr *SourceResult
		var err error
		if parseErr == nil && ax != nil {
			sr, err = ax.FindEpisodeSource(ctx, anilistID, episode, lang)
			sr = m.withDubSubtitles(ctx, "animex", lang, anilistID, episode, sr)
		}
		if err == nil && sr != nil && len(sr.Sources) > 0 {
			name := sr.ServerName
			if name == "" {
				name = "Nuri"
			}
			out = appendNamedServers(out, []string{name}, "animex", lang, sr)
			m.log.Info().Str("provider", "animex").Msg("servers: retained primary Animex source after provider sweep miss")
		}
	}
	return out
}

// tryZoko resolves a ZokoAnime stream (frontend "zoko" -> backend ZokoAnime
// /stream/ani/{anilistId}/{ep}/{sub|dub}). The stream itself always comes
// from ZokoAnime, probe-verified + proxied, never Anikoto direct.
// Downloads are Zoko's own links only (Anikoto direct-only resolution
// carries no download links).
func (m *Manager) tryZoko(ctx context.Context, animeID int, episode int, lang, quality string) (*core.StreamResult, error) {
	zk := m.getZokoProvider()
	if zk == nil {
		return nil, fmt.Errorf("zoko provider not configured")
	}

	m.log.Info().Int("animeId", animeID).Int("episode", episode).Str("lang", lang).Msg("trying zoko")

	anilistID := fmt.Sprintf("%d", animeID)
	source, err := zk.FindEpisodeSource(ctx, anilistID, episode, lang)
	if err != nil {
		return nil, fmt.Errorf("zoko failed: %w", err)
	}
	if source == nil || len(source.Sources) == 0 {
		return nil, nil
	}
	source = m.withDubSubtitles(ctx, "zoko", lang, anilistID, episode, source)

	return m.applyQualityFilter(source, quality), nil
}

// tryNiN resolves a Supaplay stream (anistream embed lineup; provider "nin").
// Probe-verified inside the provider; hentai titles never reach it (the
// explicit switch rejects them, Supaplay 502s its API for hentai).
func (m *Manager) tryNiN(ctx context.Context, animeID int, episode int, lang, quality string) (*core.StreamResult, error) {
	nn := m.getNiNProvider()
	if nn == nil {
		return nil, fmt.Errorf("nin provider not configured")
	}

	m.log.Info().Int("animeId", animeID).Int("episode", episode).Str("lang", lang).Msg("trying nin")

	anilistID := fmt.Sprintf("%d", animeID)
	source, err := nn.FindEpisodeSource(ctx, anilistID, episode, lang)
	if err != nil {
		return nil, fmt.Errorf("nin failed: %w", err)
	}
	if source == nil || len(source.Sources) == 0 {
		return nil, nil
	}
	source = m.withDubSubtitles(ctx, "supaplay", lang, anilistID, episode, source)

	return m.applyQualityFilter(source, quality), nil
}

// tryKaa resolves a kaa.lt stream (krussdomi HLS master) for exactly the
// requested lang, strict per-lang: no dub server is listed when the en-US
// page has no players, even if sub resolves.
func (m *Manager) tryKaa(ctx context.Context, animeID int, episode int, lang, quality string) (*core.StreamResult, error) {
	ka := m.getKaaProvider()
	if ka == nil {
		return nil, fmt.Errorf("kaa provider not configured")
	}

	m.log.Info().Int("animeId", animeID).Int("episode", episode).Str("lang", lang).Msg("trying kaa")

	anilistID := fmt.Sprintf("%d", animeID)
	source, err := ka.FindEpisodeSource(ctx, anilistID, episode, lang)
	if err != nil {
		return nil, fmt.Errorf("kaa failed: %w", err)
	}
	if source == nil || len(source.Sources) == 0 {
		return nil, nil
	}
	// Dub subtitle files: Sora (animex) dub uses the nico files
	// (withDubSubtitles); every other provider keeps its defaults.
	source = m.withDubSubtitles(ctx, "kaa", lang, anilistID, episode, source)

	return m.applyQualityFilter(source, quality), nil
}

func (m *Manager) getKaaProvider() *KaaProvider {
	for _, p := range m.providers {
		if ka, ok := p.(*KaaProvider); ok {
			return ka
		}
	}
	return nil
}

// withDubSubtitles enforces the sub/dub pairing: Sora (animex) dub sources
// carry the Nico (kaa) subtitle files. Sora serves krussdomi streams, so
// Nico subs are timing-compatible; every other provider's dub keeps its
// default subtitles. kaa is fetched only for Sora dub requests; when kaa
// is unconfigured, has no match, or carries no subtitles, the dub result
// is kept as-is (best effort: subtitles must never fail playback). The
// input is never mutated: provider caches may share the pointed-to result.
func (m *Manager) withDubSubtitles(ctx context.Context, provider, lang, anilistID string, episode int, sr *SourceResult) *SourceResult {
	if !strings.EqualFold(lang, "dub") || sr == nil || len(sr.Sources) == 0 {
		return sr
	}
	if provider != "animex" || !strings.EqualFold(sr.ServerName, "sora") {
		return sr
	}
	ka := m.getKaaProvider()
	if ka == nil {
		return sr
	}
	ksub, err := ka.FindEpisodeSource(ctx, anilistID, episode, "sub")
	if err != nil || ksub == nil {
		m.log.Warn().Err(err).Str("provider", provider).Str("anilistId", anilistID).
			Int("episode", episode).Msg("dub subtitles: Nico resolve unavailable, keeping dub as-is")
		return sr
	}
	// Nico is kaa's first positional server; prefer the source actually
	// named Nico, else the first source carrying subtitle files.
	var nico []core.Subtitle
	for i := range ksub.Sources {
		if len(ksub.Sources[i].Subtitles) == 0 {
			continue
		}
		if len(nico) == 0 {
			nico = ksub.Sources[i].Subtitles
		}
		if i < len(ksub.ServerNames) && ksub.ServerNames[i] == "Nico" {
			nico = ksub.Sources[i].Subtitles
			break
		}
	}
	if len(nico) == 0 {
		return sr
	}
	out := *sr
	out.Sources = append([]core.Source(nil), sr.Sources...)
	changed := false
	for i := range out.Sources {
		if !sameSubtitleURLs(out.Sources[i].Subtitles, nico) {
			out.Sources[i].Subtitles = nico
			changed = true
		}
	}
	if !changed {
		return sr
	}
	return &out
}

// sameSubtitleURLs reports whether two subtitle lists carry the same files
// in order (tags may differ, only the file identity matters for the
// dub-uses-sub-files rule).
func sameSubtitleURLs(a, b []core.Subtitle) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].URL != b[i].URL {
			return false
		}
	}
	return true
}

// collectKaaServers maps kaa.lt sources to per-player servers (VidStreaming,
// ...). Each source already carries its player display name.
func (m *Manager) collectKaaServers(ctx context.Context, anilistID string, episode int, lang string) []core.Server {
	var out []core.Server
	for _, prov := range m.providers {
		ka, ok := prov.(*KaaProvider)
		if !ok {
			continue
		}
		sr, err := ka.FindEpisodeSource(ctx, anilistID, episode, lang)
		if err != nil {
			m.log.Warn().Err(err).Str("provider", "kaa").Str("anilistId", anilistID).
				Int("episode", episode).Str("lang", lang).Msg("servers: provider failed")
			continue
		}
		if sr == nil || len(sr.Sources) == 0 {
			continue // the provider logs why (no episode match / unplayable)
		}
		sr = m.withDubSubtitles(ctx, "kaa", lang, anilistID, episode, sr)
		out = appendNamedServers(out, []string{"Kaa"}, "kaa", lang, sr)
	}
	return out
}

func (m *Manager) getAnimeGGProvider() *AnimeGGProvider {
	for _, p := range m.providers {
		if ag, ok := p.(*AnimeGGProvider); ok {
			return ag
		}
	}
	return nil
}

func (m *Manager) getAniWavesProvider() *AniWavesProvider {
	for _, p := range m.providers {
		if aw, ok := p.(*AniWavesProvider); ok {
			return aw
		}
	}
	return nil
}

// tryAnimeGG resolves an AnimeGG direct mp4 (highest quality per mirror;
// dub below 720p never resolves, the provider hides it).
func (m *Manager) tryAnimeGG(ctx context.Context, animeID int, episode int, lang, quality string) (*core.StreamResult, error) {
	ag := m.getAnimeGGProvider()
	if ag == nil {
		return nil, fmt.Errorf("animegg provider not configured")
	}

	m.log.Info().Int("animeId", animeID).Int("episode", episode).Str("lang", lang).Msg("trying animegg")

	anilistID := fmt.Sprintf("%d", animeID)
	source, err := ag.FindEpisodeSource(ctx, anilistID, episode, lang)
	if err != nil {
		return nil, fmt.Errorf("animegg failed: %w", err)
	}
	if source == nil || len(source.Sources) == 0 {
		return nil, nil
	}
	// Dub keeps AnimeGG defaults (only Sora dub takes nico files).
	source = m.withDubSubtitles(ctx, "animegg", lang, anilistID, episode, source)

	return m.applyQualityFilter(source, quality), nil
}

// tryAniWaves resolves an AniWaves direct stream (multi-rendition HLS
// masters first, highest savedly mp4 as spare).
func (m *Manager) tryAniWaves(ctx context.Context, animeID int, episode int, lang, quality string) (*core.StreamResult, error) {
	aw := m.getAniWavesProvider()
	if aw == nil {
		return nil, fmt.Errorf("aniwaves provider not configured")
	}

	m.log.Info().Int("animeId", animeID).Int("episode", episode).Str("lang", lang).Msg("trying aniwaves")

	anilistID := fmt.Sprintf("%d", animeID)
	source, err := aw.FindEpisodeSource(ctx, anilistID, episode, lang)
	if err != nil {
		return nil, fmt.Errorf("aniwaves failed: %w", err)
	}
	if source == nil || len(source.Sources) == 0 {
		return nil, nil
	}
	// Dub keeps AniWaves defaults (only Sora dub takes nico files).
	source = m.withDubSubtitles(ctx, "aniwaves", lang, anilistID, episode, source)

	return m.applyQualityFilter(source, quality), nil
}

// collectAnimeGGServers maps AnimeGG sources to Sunny/Yolky/Eggy servers.
// The provider names its own sources positionally; the fallback guards the
// append contract and is never hit in practice.
func (m *Manager) collectAnimeGGServers(ctx context.Context, anilistID string, episode int, lang string) []core.Server {
	var out []core.Server
	for _, prov := range m.providers {
		ag, ok := prov.(*AnimeGGProvider)
		if !ok {
			continue
		}
		sr, err := ag.FindEpisodeSource(ctx, anilistID, episode, lang)
		if err != nil {
			m.log.Warn().Err(err).Str("provider", "animegg").Str("anilistId", anilistID).
				Int("episode", episode).Str("lang", lang).Msg("servers: provider failed")
			continue
		}
		if sr == nil || len(sr.Sources) == 0 {
			continue
		}
		sr = m.withDubSubtitles(ctx, "animegg", lang, anilistID, episode, sr)
		out = appendNamedServers(out, []string{"Sunny"}, "animegg", lang, sr)
	}
	return out
}

// collectAniWavesServers maps AniWaves sources to Nami/Coral/Pearl/... servers.
func (m *Manager) collectAniWavesServers(ctx context.Context, anilistID string, episode int, lang string) []core.Server {
	var out []core.Server
	for _, prov := range m.providers {
		aw, ok := prov.(*AniWavesProvider)
		if !ok {
			continue
		}
		sr, err := aw.FindEpisodeSource(ctx, anilistID, episode, lang)
		if err != nil {
			m.log.Warn().Err(err).Str("provider", "aniwaves").Str("anilistId", anilistID).
				Int("episode", episode).Str("lang", lang).Msg("servers: provider failed")
			continue
		}
		if sr == nil || len(sr.Sources) == 0 {
			continue
		}
		sr = m.withDubSubtitles(ctx, "aniwaves", lang, anilistID, episode, sr)
		out = appendNamedServers(out, []string{"Nami"}, "aniwaves", lang, sr)
	}
	return out
}

func (m *Manager) getMegaVidProvider() *MegaVidProvider {
	for _, p := range m.providers {
		if mv, ok := p.(*MegaVidProvider); ok {
			return mv
		}
	}
	return nil
}

// tryMegaVid resolves a MegaVid source and verifies its audio language
// against Anikoto's same-episode files: a proven swap is
// dropped, unverifiable titles list as-is.
func (m *Manager) tryMegaVid(ctx context.Context, animeID int, episode int, lang, quality string) (*core.StreamResult, error) {
	mv := m.getMegaVidProvider()
	if mv == nil {
		return nil, fmt.Errorf("megavid provider not configured")
	}

	m.log.Info().Int("animeId", animeID).Int("episode", episode).Str("lang", lang).Msg("trying megavid")

	anilistID := fmt.Sprintf("%d", animeID)
	source, err := mv.FindEpisodeSource(ctx, anilistID, episode, lang)
	if err != nil {
		return nil, fmt.Errorf("megavid failed: %w", err)
	}
	if source == nil || len(source.Sources) == 0 {
		return nil, nil
	}
	source = m.withDubSubtitles(ctx, "megavid", lang, anilistID, episode, source)
	servers := appendNamedServers(nil, []string{megavidServerName}, "megavid", lang, source)
	// Explicit requests skip the corroboration gate (no fan-out room to
	// consult); the three language layers still apply.
	filtered := m.verifyMegaVidLang(ctx, servers, nil, anilistID, episode, lang, true)
	if len(filtered) == 0 {
		return nil, nil
	}
	var sources []core.Source
	for _, s := range filtered {
		sources = append(sources, s.Sources...)
	}
	if len(sources) == 0 {
		return nil, nil
	}
	return m.applyQualityFilter(&SourceResult{
		Sources:   sources,
		Headers:   source.Headers,
		Downloads: source.Downloads,
		Intro:     source.Intro,
		Outro:     source.Outro,
	}, quality), nil
}

// collectMegaVidServers maps MegaVid sources to the single "Vidy" server.
// Language verification runs after the merge (verifyMegaVidLang).
func (m *Manager) collectMegaVidServers(ctx context.Context, anilistID string, episode int, lang string) []core.Server {
	var out []core.Server
	for _, prov := range m.providers {
		mv, ok := prov.(*MegaVidProvider)
		if !ok {
			continue
		}
		sr, err := mv.FindEpisodeSource(ctx, anilistID, episode, lang)
		if err != nil {
			m.log.Warn().Err(err).Str("provider", "megavid").Str("anilistId", anilistID).
				Int("episode", episode).Str("lang", lang).Msg("servers: provider failed")
			continue
		}
		if sr == nil || len(sr.Sources) == 0 {
			continue
		}
		sr = m.withDubSubtitles(ctx, "megavid", lang, anilistID, episode, sr)
		out = appendNamedServers(out, []string{megavidServerName}, "megavid", lang, sr)
	}
	return out
}

// serverFileKeys collects normalized content-identity keys for every
// source across servers.
func serverFileKeys(servers []core.Server) map[string]bool {
	out := map[string]bool{}
	for _, s := range servers {
		for _, src := range s.Sources {
			out[megavidFileKey(src.URL)] = true
		}
	}
	return out
}

// anikotoFileKeys resolves Anikoto's file keys for an episode+lang (empty
// when Anikoto carries nothing). Anikoto's own 5-minute fresh cache makes
// repeat lookups cheap.
func (m *Manager) anikotoFileKeys(ctx context.Context, anilistID string, episode int, lang string) map[string]bool {
	ak := m.getAnikotoProvider()
	if ak == nil {
		return nil
	}
	sr, err := ak.FindEpisodeSource(ctx, anilistID, episode, lang)
	if err != nil || sr == nil {
		return nil
	}
	return serverFileKeys([]core.Server{{Sources: sr.Sources}})
}

// megavidSegmentLangs resolves master -> first media playlist -> first
// segment and reads the segment's TS audio language descriptors: ground
// truth about the carried audio, independent of playlist labels (verified
// live: an unreleased "dub" stream declared jpn here). Unknown for fmp4
// or unreadable hops. Master/media bodies usually come from the VOD
// cache the probe just warmed; only the 64KB segment head is a new fetch.
func (m *Manager) megavidSegmentLangs(ctx context.Context, masterURL, referer string) (map[string]bool, bool) {
	master, ok := VODCacheGet(masterURL)
	if !ok {
		var fetched bool
		master, fetched = fetchURLCapped(ctx, m.httpClient, masterURL, referer, browserUA, 65536, 10*time.Second)
		if !fetched {
			return nil, false
		}
	}
	mediaURL := firstPlaylistURL(string(master), masterURL)
	if mediaURL == "" {
		return nil, false
	}
	media, ok := VODCacheGet(mediaURL)
	if !ok {
		var fetched bool
		media, fetched = fetchURLCapped(ctx, m.httpClient, mediaURL, referer, browserUA, 262144, 10*time.Second)
		if !fetched {
			return nil, false
		}
	}
	segURL := firstPlaylistURL(string(media), mediaURL)
	if segURL == "" {
		return nil, false
	}
	seg, ok := fetchURLCapped(ctx, m.httpClient, segURL, referer, browserUA, 65536, 12*time.Second)
	if !ok {
		return nil, false
	}
	langs := tsAudioLangs(seg)
	return langs, len(langs) > 0
}

// megavidMasterLangs returns the audio languages a master playlist
// declares across its AUDIO renditions. Unknown (false) when the master
// declares none (muxed single audio) or cannot be read, deeper layers
// decide those. Recently probed playlists come from the VOD cache, so the
// common path costs zero upstream calls.
func (m *Manager) megavidMasterLangs(ctx context.Context, masterURL, referer string) (map[string]bool, bool) {
	if body, ok := VODCacheGet(masterURL); ok {
		if langs := m3uAudioLangs(body); len(langs) > 0 {
			return langs, true
		}
		return nil, false
	}
	body, ok := fetchURLCapped(ctx, m.httpClient, masterURL, referer, browserUA, 65536, 10*time.Second)
	if !ok {
		return nil, false
	}
	VODCacheSet(masterURL, body)
	langs := m3uAudioLangs(body)
	return langs, len(langs) > 0
}

func (m *Manager) getZenbuProvider() *ZenbuProvider {
	for _, p := range m.providers {
		if zb, ok := p.(*ZenbuProvider); ok {
			return zb
		}
	}
	return nil
}

func (m *Manager) getNovuscloudProvider() *NovuscloudProvider {
	for _, p := range m.providers {
		if nv, ok := p.(*NovuscloudProvider); ok {
			return nv
		}
	}
	return nil
}

// tryNovuscloud resolves NovusCloud direct m3u8/mp4 sources.
func (m *Manager) tryNovuscloud(ctx context.Context, animeID int, episode int, lang, quality string) (*core.StreamResult, error) {
	nv := m.getNovuscloudProvider()
	if nv == nil {
		return nil, fmt.Errorf("novuscloud provider not configured")
	}

	m.log.Info().Int("animeId", animeID).Int("episode", episode).Str("lang", lang).Msg("trying novuscloud")

	anilistID := fmt.Sprintf("%d", animeID)
	source, err := nv.FindEpisodeSource(ctx, anilistID, episode, lang)
	if err != nil {
		return nil, fmt.Errorf("novuscloud failed: %w", err)
	}
	if source == nil || len(source.Sources) == 0 {
		return nil, nil
	}

	return m.applyQualityFilter(source, quality), nil
}

// tryZenbu resolves the zen-bu.cc stream index (primary + mirror edges).
func (m *Manager) tryZenbu(ctx context.Context, animeID int, episode int, lang, quality string) (*core.StreamResult, error) {
	zb := m.getZenbuProvider()
	if zb == nil {
		return nil, fmt.Errorf("zenbu provider not configured")
	}

	m.log.Info().Int("animeId", animeID).Int("episode", episode).Str("lang", lang).Msg("trying zenbu")

	anilistID := fmt.Sprintf("%d", animeID)
	source, err := zb.FindEpisodeSource(ctx, anilistID, episode, lang)
	if err != nil {
		return nil, fmt.Errorf("zenbu failed: %w", err)
	}
	if source == nil || len(source.Sources) == 0 {
		return nil, nil
	}

	return m.applyQualityFilter(source, quality), nil
}

// tryAnv resolves anv.to (first-party edge HLS, session-cookie gated).
func (m *Manager) tryAnv(ctx context.Context, animeID int, episode int, lang, quality string) (*core.StreamResult, error) {
	av := m.getAnvProvider()
	if av == nil {
		return nil, fmt.Errorf("anv provider not configured")
	}

	m.log.Info().Int("animeId", animeID).Int("episode", episode).Str("lang", lang).Msg("trying anv")

	anilistID := fmt.Sprintf("%d", animeID)
	source, err := av.FindEpisodeSource(ctx, anilistID, episode, lang)
	if err != nil {
		return nil, fmt.Errorf("anv failed: %w", err)
	}
	if source == nil || len(source.Sources) == 0 {
		return nil, nil
	}

	return m.applyQualityFilter(source, quality), nil
}

// tryAnixo resolves Anixo's anixo.buzz player relay (AniList-keyed).
func (m *Manager) tryAnixo(ctx context.Context, animeID int, episode int, lang, quality string) (*core.StreamResult, error) {
	axo := m.getAnixoProvider()
	if axo == nil {
		return nil, fmt.Errorf("anixo provider not configured")
	}

	m.log.Info().Int("animeId", animeID).Int("episode", episode).Str("lang", lang).Msg("trying anixo")

	anilistID := fmt.Sprintf("%d", animeID)
	source, err := axo.FindEpisodeSource(ctx, anilistID, episode, lang)
	if err != nil {
		return nil, fmt.Errorf("anixo failed: %w", err)
	}
	if source == nil || len(source.Sources) == 0 {
		return nil, nil
	}

	return m.applyQualityFilter(source, quality), nil
}

func (m *Manager) getAnvProvider() *AnvProvider {
	for _, p := range m.providers {
		if av, ok := p.(*AnvProvider); ok {
			return av
		}
	}
	return nil
}

func (m *Manager) getAnixoProvider() *AnixoProvider {
	for _, p := range m.providers {
		if axo, ok := p.(*AnixoProvider); ok {
			return axo
		}
	}
	return nil
}

// collectZenbuServers maps the index's primary and mirror edges to Yuzu/Ume.
func (m *Manager) collectZenbuServers(ctx context.Context, anilistID string, episode int, lang string) []core.Server {
	var out []core.Server
	for _, prov := range m.providers {
		zb, ok := prov.(*ZenbuProvider)
		if !ok {
			continue
		}
		sr, err := zb.FindEpisodeSource(ctx, anilistID, episode, lang)
		if err != nil {
			m.log.Warn().Err(err).Str("provider", "zenbu").Str("anilistId", anilistID).
				Int("episode", episode).Str("lang", lang).Msg("servers: provider failed")
			continue
		}
		if sr == nil || len(sr.Sources) == 0 {
			continue
		}
		out = appendNamedServers(out, zenbuServerNames[:], "zenbu", lang, sr)
	}
	return out
}

// collectNovuscloudServers maps NovusCloud mirror sources to their cute
// server names (Novus-hd1, Novus-hd2, Novus-hd3, Novus-hd4). FindEpisodeSource
// already resolves every mirror in parallel with per-mirror names, so we
// call it once — not once per mirror — to avoid duplicates.
func (m *Manager) collectNovuscloudServers(ctx context.Context, anilistID string, episode int, lang string) []core.Server {
	for _, prov := range m.providers {
		nv, ok := prov.(*NovuscloudProvider)
		if !ok {
			continue
		}
		sr, err := nv.FindEpisodeSource(ctx, anilistID, episode, lang)
		if err != nil {
			m.log.Warn().Err(err).Str("provider", "novuscloud").Str("anilistId", anilistID).
				Int("episode", episode).Str("lang", lang).Msg("servers: provider failed")
			continue
		}
		if sr == nil || len(sr.Sources) == 0 {
			continue
		}
		out := make([]core.Server, 0, len(sr.Sources))
		for i := range sr.Sources {
			name := sr.ServerNames[i]
			out = append(out, core.Server{
				Name:      name,
				Provider:  "novuscloud",
				Lang:      lang,
				Sources:   []core.Source{sr.Sources[i]},
				Headers:   sr.Headers,
				Downloads: sr.Downloads,
			})
		}
		return out
	}
	return nil
}

// collectAnvServers maps AnV (anv.to) sources onto Aniraku-style fruit
// names (Mikan/Nashi/Bana = the site's Orange/Pear/Banana slots; ServerNames
// carries them positionally).
func (m *Manager) collectAnvServers(ctx context.Context, anilistID string, episode int, lang string) []core.Server {
	var out []core.Server
	for _, prov := range m.providers {
		av, ok := prov.(*AnvProvider)
		if !ok {
			continue
		}
		sr, err := av.FindEpisodeSource(ctx, anilistID, episode, lang)
		if err != nil {
			m.log.Warn().Err(err).Str("provider", "anv").Str("anilistId", anilistID).
				Int("episode", episode).Str("lang", lang).Msg("servers: provider failed")
			continue
		}
		if sr == nil || len(sr.Sources) == 0 {
			continue
		}
		out = appendNamedServers(out, anvServerNames[:], "anv", lang, sr)
	}
	return out
}

// collectAnixoServers maps Anixo's single Sora-Edge slot to its own server.
func (m *Manager) collectAniPMServers(ctx context.Context, anilistID string, episode int, lang string) []core.Server {
	var out []core.Server
	for _, prov := range m.providers {
		apm, ok := prov.(*AniPMProvider)
		if !ok {
			continue
		}
		sr, err := apm.FindEpisodeSource(ctx, anilistID, episode, lang)
		if err != nil {
			m.log.Warn().Err(err).Str("provider", "anipm").Str("anilistId", anilistID).
				Int("episode", episode).Str("lang", lang).Msg("servers: provider failed")
			continue
		}
		if sr == nil || len(sr.Sources) == 0 {
			continue
		}
		out = appendNamedServers(out, []string{anipmServerName}, "anipm", lang, sr)
	}
	return out
}

// tryAniPM resolves one episode through the AniPM provider (Mochi + Daifuku
// sources) for explicit provider requests. Mirrors tryZoko: provider owns
// probing/verification, the manager applies the quality filter.
func (m *Manager) tryAniPM(ctx context.Context, animeID int, episode int, lang, quality string) (*core.StreamResult, error) {
	for _, prov := range m.providers {
		apm, ok := prov.(*AniPMProvider)
		if !ok {
			continue
		}
		m.log.Info().Int("animeId", animeID).Int("episode", episode).Str("lang", lang).Msg("trying anipm")
		source, err := apm.FindEpisodeSource(ctx, strconv.Itoa(animeID), episode, lang)
		if err != nil {
			return nil, fmt.Errorf("anipm failed: %w", err)
		}
		if source == nil || len(source.Sources) == 0 {
			return nil, nil
		}
		return m.applyQualityFilter(source, quality), nil
	}
	return nil, fmt.Errorf("anipm provider not configured")
}

func (m *Manager) collectAnixoServers(ctx context.Context, anilistID string, episode int, lang string) []core.Server {
	var out []core.Server
	for _, prov := range m.providers {
		axo, ok := prov.(*AnixoProvider)
		if !ok {
			continue
		}
		sr, err := axo.FindEpisodeSource(ctx, anilistID, episode, lang)
		if err != nil {
			m.log.Warn().Err(err).Str("provider", "anixo").Str("anilistId", anilistID).
				Int("episode", episode).Str("lang", lang).Msg("servers: provider failed")
			continue
		}
		if sr == nil || len(sr.Sources) == 0 {
			continue
		}
		out = appendNamedServers(out, []string{anixoServerName}, "anixo", lang, sr)
	}
	return out
}

// verifyMegaVidLang enforces a language audit: megavid sometimes
// serves the opposite audio for the requested lang. Three layers, first
// decisive signal wins per source:
//
//  1. m3u audio declarations: a master whose AUDIO renditions name
//     languages but not the requested one is a proven swap, dropped.
//     Masters declaring nothing (muxed audio) fall through.
//  2. segment audio descriptors: the first segment's TS PMT names the
//     carried audio (ground truth, verified live against a mislabeled
//     "dub"); a mismatch drops, unreadable segments fall through.
//  3. file identity: the decoded file path compared against Anikoto's
//     same-episode files (same MegaPlay catalog); a file proving to be
//     the other lang's encode is dropped, but only when a same-lang
//     reference exists. Without one, an other-lang match proves nothing
//     (dual-audio single file) and never hides the server.
//
// Anything unverifiable lists as-is, never drop blind. The other-lang
// reference fetch runs only when some source misses the same-lang set,
// so the common confirmed case costs zero extra upstream calls.
func (m *Manager) verifyMegaVidLang(ctx context.Context, mvServers, akServers []core.Server, anilistID string, episode int, lang string, hasOthers bool) []core.Server {
	if len(mvServers) == 0 {
		return mvServers
	}
	// Corroboration gate (operator): Vidy lists only alongside at least
	// one other provider's server for the same episode+lang. A solo
	// Vidy claim (nothing else carries the episode, e.g. an unreleased
	// dub) is hidden rather than risk a hallucinated listing.
	if !hasOthers {
		m.log.Info().Str("provider", "megavid").
			Str("anilistId", anilistID).Int("episode", episode).Str("lang", lang).
			Msg("megavid: solo claim, no corroborating provider, hiding Vidy")
		return nil
	}
	want := wantAudioLang(lang)
	other := "sub"
	if strings.EqualFold(lang, "sub") {
		other = "dub"
	}
	same := serverFileKeys(akServers)
	if len(same) == 0 {
		same = m.anikotoFileKeys(ctx, anilistID, episode, lang)
	}
	var otherSet map[string]bool
	otherFetched := false
	otherKeys := func() map[string]bool {
		if !otherFetched {
			otherFetched = true
			otherSet = m.anikotoFileKeys(ctx, anilistID, episode, other)
		}
		return otherSet
	}
	drop := func(s core.Server, reason string) {
		m.log.Warn().Str("server", s.Name).Str("provider", "megavid").Str("reason", reason).
			Str("anilistId", anilistID).Int("episode", episode).Str("lang", lang).
			Msg("megavid: proven language swap, dropping server")
	}
	var out []core.Server
	for _, s := range mvServers {
		keep := true
		for _, src := range s.Sources {
			// Layers 1-2 need a playlist: mp4 goes straight to file
			// identity below.
			if strings.EqualFold(src.Type, "hls") {
				referer := s.Headers["Referer"]
				// Layer 1: declared playlist audio (usually VOD-cached).
				if langs, known := m.megavidMasterLangs(ctx, src.URL, referer); known {
					if !langs[want] {
						drop(s, "m3u declares no "+want+" audio")
						keep = false
					}
					break
				}
				// Layer 2: segment audio descriptors (ground truth, one
				// segment head per source).
				if langs, known := m.megavidSegmentLangs(ctx, src.URL, referer); known {
					if !langs[want] {
						drop(s, "segments carry no "+want+" audio")
						keep = false
					}
					break
				}
			}
			// Layer 3: file identity against the trusted catalog, but a
			// drop needs a real same-lang reference behind it. Without
			// one (Anikoto carries nothing here), an other-lang match
			// proves nothing (dual-audio single file) and must not hide
			// the server.
			key := megavidFileKey(src.URL)
			if same[key] {
				break
			}
			if len(same) == 0 {
				break
			}
			if _, swapped := megavidVerdict(key, same, otherKeys()); swapped {
				drop(s, "file matches "+other+" encode")
				keep = false
				break
			}
		}
		if keep {
			out = append(out, s)
		}
	}
	return out
}

func (m *Manager) applyQualityFilter(result *SourceResult, quality string) *core.StreamResult {
	qualities := sourceQualities(result.Sources)
	sources := result.Sources
	if quality != "auto" && quality != "" {
		filtered := filterByQuality(sources, quality)
		if len(filtered) > 0 {
			sources = filtered
		}
	}

	return &core.StreamResult{
		Sources:   sources,
		Headers:   result.Headers,
		Qualities: qualities,
		Downloads: result.Downloads,
		Intro:     result.Intro,
		Outro:     result.Outro,
	}
}

// sourceQualities reports only provider-returned labels. Clients must never
// invent adaptive renditions: an Auto HLS source without explicit variants
// remains Auto because the native Expo player does not expose a writable level
// selector.
func sourceQualities(sources []core.Source) []string {
	seen := make(map[string]bool)
	qualities := make([]string, 0, len(sources))
	for _, source := range sources {
		quality := strings.TrimSpace(source.Quality)
		if quality == "" || seen[strings.ToLower(quality)] {
			continue
		}
		seen[strings.ToLower(quality)] = true
		qualities = append(qualities, quality)
	}
	return qualities
}

func filterByQuality(sources []core.Source, quality string) []core.Source {
	var filtered []core.Source
	q := strings.ToLower(quality)
	for _, s := range sources {
		if strings.Contains(strings.ToLower(s.Quality), q) {
			filtered = append(filtered, s)
		}
	}
	return filtered
}

// MegaVidSourceAvailable reports whether Megaplay (megavid) currently serves
// any playable source for the episode. One provider, one upstream call
// (AniList key, MAL key fallback internally) — the notifier's availability
// probe deliberately skips the full multi-provider fan-out so a scheduled
// sweep across every bookmarked show costs a couple of requests instead of
// a dozen resolves each.
func (m *Manager) MegaVidSourceAvailable(ctx context.Context, animeID, episode int, lang string) bool {
	for i := range m.providers {
		if mv, ok := m.providers[i].(*MegaVidProvider); ok {
			res, err := mv.FindEpisodeSource(ctx, strconv.Itoa(animeID), episode, lang)
			return err == nil && res != nil && len(res.Sources) > 0
		}
	}
	return false
}
