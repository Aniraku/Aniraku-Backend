package tmdb

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	TMDBAPIBase          = "https://api.themoviedb.org/3"
	TMDBImageBase        = "https://image.tmdb.org/t/p/w780"
	AnibridgeMappingsAPI = "https://mappings.anibridge.eliasbenb.dev/api/v3/mappings"
	MaxEpisodeNumbers    = 2000
	MappingResponseLimit = 100
	RequestTimeout       = 30 * time.Second
	MappingTTL           = 24 * time.Hour
	SeasonTTL            = 24 * time.Hour
	// seasonFreshTTL bounds how long a cache-bypassing season refetch
	// (stale-season healing in ResolveEpisodesWithTitle) is reused, so a
	// partially-aired season costs TMDB at most one call per 5 minutes
	// instead of one per request.
	seasonFreshTTL = 5 * time.Minute
	EpisodeTTL     = 5 * time.Minute
)

var (
	responseCache sync.Map // key -> cacheEntry
	inFlight      sync.Map // key -> chan struct{} + result
	cacheMu       sync.Mutex
)

type cacheEntry struct {
	value     any
	expiresAt time.Time
	size      int64
}

// --- Episode metadata cache (per-anime, survives across requests) ---

var episodeCache sync.Map // anilistID -> *episodeCacheEntry

type episodeCacheEntry struct {
	mu        sync.RWMutex
	episodes  map[int]*EpisodeMetadata
	fetchedAt time.Time
}

const episodeCacheTTL = 30 * time.Minute

// maxEpisodeCacheEntries bounds the per-anime episode cache: without a cap
// every anime ever browsed keeps its episode map for the process lifetime.
// Eviction only drops expired entries (identical to a TTL miss, the caller
// just refetches) or, over the cap, the stalest entry first.
const maxEpisodeCacheEntries = 2000

// entryLockWaitMax bounds every wait on an episode-cache entry lock.
// Normal critical sections (map read/merge) last microseconds; if a lock
// cannot be acquired within this budget, something is wrong and the caller
// must degrade (cache miss / dropped write) instead of blocking, a request
// path that waits on a mutex with no deadline can hang forever, ignoring
// every context timeout above it. This is the hard guarantee behind the
// Deadlock fix: the episodes endpoint stays alive even if an
// entry lock ever wedges again.
const entryLockWaitMax = 50 * time.Millisecond

// lockEntryW acquires the entry write lock with a deadline. False means
// "skip the write", dropping a cache write is always safe (the data is
// derived and refetchable), hanging a request is never acceptable.
func lockEntryW(entry *episodeCacheEntry) bool {
	waitUntil := time.Now().Add(entryLockWaitMax)
	for {
		if entry.mu.TryLock() {
			return true
		}
		if time.Now().After(waitUntil) {
			return false
		}
		time.Sleep(time.Millisecond)
	}
}

// lockEntryR acquires the entry read lock with a deadline. False means
// "treat as cache miss", the handler refetches upstream (slow for one
// anime, but alive), instead of blocking on a wedged lock.
func lockEntryR(entry *episodeCacheEntry) bool {
	waitUntil := time.Now().Add(entryLockWaitMax)
	for {
		if entry.mu.TryRLock() {
			return true
		}
		if time.Now().After(waitUntil) {
			return false
		}
		time.Sleep(time.Millisecond)
	}
}

func GetCachedEpisodes(anilistID int, nums []int) map[int]*EpisodeMetadata {
	val, ok := episodeCache.Load(anilistID)
	if !ok {
		return nil
	}
	entry := val.(*episodeCacheEntry)
	if !lockEntryR(entry) {
		return nil
	}
	defer entry.mu.RUnlock()
	if time.Since(entry.fetchedAt) > episodeCacheTTL {
		return nil
	}
	// Check if we have data for all requested numbers.
	result := make(map[int]*EpisodeMetadata, len(nums))
	for _, n := range nums {
		if ep, ok := entry.episodes[n]; ok {
			result[n] = ep
		}
	}
	if len(result) == 0 {
		return nil
	}
	return result
}

func setCachedEpisodes(anilistID int, data map[int]*EpisodeMetadata) {
	// New entries are fully initialized OFF the map and published once:
	// no reader can ever observe a half-built entry, and eviction below
	// runs with no entry lock held by this goroutine.
	val, ok := episodeCache.Load(anilistID)
	if !ok {
		entry := &episodeCacheEntry{episodes: data, fetchedAt: time.Now()}
		if _, loaded := episodeCache.LoadOrStore(anilistID, entry); !loaded {
			evictEpisodeCacheIfNeeded()
			return
		}
		val, _ = episodeCache.Load(anilistID)
	}
	entry := val.(*episodeCacheEntry)
	// Bounded write: if the lock is wedged we drop this cache write
	// (derived data, refetchable) instead of hanging the request.
	if !lockEntryW(entry) {
		return
	}
	if entry.episodes == nil {
		entry.episodes = data
	} else {
		for k, v := range data {
			entry.episodes[k] = v
		}
	}
	entry.fetchedAt = time.Now()
	entry.mu.Unlock()
	// Eviction runs AFTER the entry lock is released. Calling it under the
	// lock was the production deadlock: the Range callback takes
	// each entry's RLock, including the one this goroutine already
	// write-locks (Go's RWMutex is not reentrant), permanently poisoning
	// the entry and cascading through every later cache write.
	evictEpisodeCacheIfNeeded()
}

// evictEpisodeCacheIfNeeded drops expired entries and trims the cache to
// maxEpisodeCacheEntries, stalest first. Runs on the store (cache-miss)
// path only, so the scan never touches hot reads.
func evictEpisodeCacheIfNeeded() {
	count := 0
	type aged struct {
		key     any
		fetched time.Time
	}
	var fresh []aged
	var expired []any
	episodeCache.Range(func(k, v any) bool {
		entry, ok := v.(*episodeCacheEntry)
		if !ok {
			expired = append(expired, k)
			return true
		}
		// Never block the eviction scan on an entry lock: a locked entry
		// is in active use (hence fresh), so count it as fresh and move
		// on. Blocking here is what turned one wedged entry into a
		// cache-wide cascade.
		if !entry.mu.TryRLock() {
			count++
			return true
		}
		fetched := entry.fetchedAt
		entry.mu.RUnlock()
		if time.Since(fetched) > episodeCacheTTL {
			expired = append(expired, k)
			return true
		}
		count++
		fresh = append(fresh, aged{key: k, fetched: fetched})
		return true
	})
	for _, k := range expired {
		episodeCache.Delete(k)
	}
	if count <= maxEpisodeCacheEntries {
		return
	}
	sort.Slice(fresh, func(i, j int) bool { return fresh[i].fetched.Before(fresh[j].fetched) })
	for _, a := range fresh[:count-maxEpisodeCacheEntries] {
		episodeCache.Delete(a.key)
	}
}

// EnrichInBackground fetches TMDB episode metadata and caches it.
// Called as a fire-and-forget goroutine from the handler.
func EnrichInBackground(anilistID int, nums []int, client *http.Client, token string) {
	if client == nil {
		client = &http.Client{Timeout: RequestTimeout}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	result, err := ResolveEpisodes(ctx, client, token, anilistID, nums)
	if err != nil || result == nil {
		return
	}
	data := make(map[int]*EpisodeMetadata, len(result.Episodes))
	for _, ep := range result.Episodes {
		data[ep.Number] = ep
	}
	setCachedEpisodes(anilistID, data)
}

// CacheEpisodes stores resolved TMDB episode metadata in the persistent cache.
func CacheEpisodes(anilistID int, data map[int]*EpisodeMetadata) {
	setCachedEpisodes(anilistID, data)
}

type ResolverError struct {
	Code       string
	Message    string
	Status     int
	RetryAfter *int
}

func (e *ResolverError) Error() string { return fmt.Sprintf("%s: %s", e.Code, e.Message) }

func newResolverError(code, msg string, status int) *ResolverError {
	return &ResolverError{Code: code, Message: msg, Status: status}
}

func positiveInteger(v any) *int {
	switch x := v.(type) {
	case int:
		if x > 0 {
			return &x
		}
	case int64:
		if x > 0 {
			i := int(x)
			return &i
		}
	case float64:
		if x > 0 && x == float64(int(x)) {
			i := int(x)
			return &i
		}
	case string:
		n, err := strconv.Atoi(strings.TrimSpace(x))
		if err == nil && n > 0 {
			return &n
		}
	}
	return nil
}

func text(v any) string {
	if s, ok := v.(string); ok {
		return strings.TrimSpace(s)
	}
	return ""
}

func cacheKey(prefix string, value any) string {
	b, _ := json.Marshal(value)
	h := sha256.Sum256(b)
	return fmt.Sprintf("%s:%x", prefix, h[:8])
}

func cached(key string, ttl time.Duration, loader func() (any, error)) (any, error) {
	now := time.Now()
	if stored, ok := responseCache.Load(key); ok {
		if e, ok := stored.(cacheEntry); ok && e.expiresAt.After(now) {
			return e.value, nil
		}
		responseCache.Delete(key)
	}
	// in-flight dedup
	ch := make(chan struct{})
	actual, loaded := inFlight.LoadOrStore(key, ch)
	if loaded {
		// wait for other
		if c, ok := actual.(chan struct{}); ok {
			<-c
			if stored, ok := responseCache.Load(key); ok {
				if e, ok := stored.(cacheEntry); ok && e.expiresAt.After(time.Now()) {
					return e.value, nil
				}
			}
			return nil, fmt.Errorf("in-flight failed")
		}
	}
	defer func() {
		inFlight.Delete(key)
		close(ch)
	}()
	val, err := loader()
	if err != nil {
		return nil, err
	}
	responseCache.Store(key, cacheEntry{value: val, expiresAt: time.Now().Add(ttl), size: estimateCacheBytes(val, 12)})
	evictResponseCacheIfNeeded()
	return val, nil
}

// maxResponseCacheEntries / maxResponseCacheBytes bound the generic loader
// cache: expired keys are only deleted when re-read, and decoded TMDB season
// payloads are large, so a count cap alone still allowed hundreds of MB to
// accumulate. Eviction is behavior-preserving: a dropped entry is just a
// cache miss and the loader re-runs.
const (
	maxResponseCacheEntries = 5000
	maxResponseCacheBytes   = 64 << 20
)

// estimateCacheBytes approximates the heap footprint of decoded JSON without
// serializing it. Enough to enforce a byte budget on the shared loader cache.
func estimateCacheBytes(v any, depth int) int64 {
	if depth <= 0 {
		return 64
	}
	switch x := v.(type) {
	case nil:
		return 0
	case string:
		return int64(len(x))
	case []byte:
		return int64(len(x))
	case bool:
		return 1
	case float64, float32, int, int64, int32, uint64, uint32, json.Number:
		return 8
	case []any:
		total := int64(24)
		for _, e := range x {
			total += 16 + estimateCacheBytes(e, depth-1)
		}
		return total
	case map[string]any:
		total := int64(48)
		for k, e := range x {
			total += int64(len(k)) + 16 + estimateCacheBytes(e, depth-1)
		}
		return total
	default:
		return 128
	}
}

// evictResponseCacheIfNeeded drops expired entries and trims the cache to
// maxResponseCacheEntries / maxResponseCacheBytes, earliest-expiring first.
// Runs on the store (cache-miss) path only, so the scan never touches hot reads.
func evictResponseCacheIfNeeded() {
	count := 0
	var total int64
	now := time.Now()
	type aged struct {
		key     any
		expires time.Time
		size    int64
	}
	var fresh []aged
	var expired []any
	responseCache.Range(func(k, v any) bool {
		e, ok := v.(cacheEntry)
		if !ok {
			expired = append(expired, k)
			return true
		}
		if !e.expiresAt.After(now) {
			expired = append(expired, k)
			return true
		}
		size := e.size
		if size <= 0 {
			size = estimateCacheBytes(e.value, 12)
		}
		count++
		total += size
		fresh = append(fresh, aged{key: k, expires: e.expiresAt, size: size})
		return true
	})
	for _, k := range expired {
		responseCache.Delete(k)
	}
	if count <= maxResponseCacheEntries && total <= maxResponseCacheBytes {
		return
	}
	sort.Slice(fresh, func(i, j int) bool { return fresh[i].expires.Before(fresh[j].expires) })
	for _, a := range fresh {
		if count <= maxResponseCacheEntries && total <= maxResponseCacheBytes {
			break
		}
		responseCache.Delete(a.key)
		count--
		total -= a.size
	}
}

// --- AniZip episode metadata ---

const AniZipBase = "https://api.ani.zip"

type AniZipEpisode struct {
	Number    int               `json:"number"`
	Title     map[string]string `json:"title"`
	Thumbnail string            `json:"image"`
	Airdate   string            `json:"airdate"`
}

func (a AniZipEpisode) BestTitle() string {
	if t, ok := a.Title["en"]; ok && t != "" {
		return t
	}
	if t, ok := a.Title["x-jat"]; ok && t != "" {
		return t
	}
	if t, ok := a.Title["ja"]; ok && t != "" {
		return t
	}
	// fallback to any first available
	for _, v := range a.Title {
		if v != "" {
			return v
		}
	}
	return ""
}

type AniZipResponse struct {
	Episodes map[string]AniZipEpisode `json:"episodes"`
}

// AniZipMediaMeta carries show-level metadata from the AniZip mappings
// endpoint: the title block (english/romaji/synonyms) and episode count.
// Used as a fallback title source when AniList GraphQL is down.
type AniZipMediaMeta struct {
	English      string
	Romaji       string
	Synonyms     []string
	EpisodeCount int
}

// FetchAniZipMediaMeta fetches show-level titles + episode count from AniZip
// (same /mappings endpoint the episode fetch uses).
func FetchAniZipMediaMeta(ctx context.Context, client *http.Client, anilistID int) (*AniZipMediaMeta, error) {
	if client == nil {
		client = &http.Client{Timeout: RequestTimeout}
	}
	u := fmt.Sprintf("%s/mappings?anilist_id=%d", AniZipBase, anilistID)
	key := cacheKey("anizip-meta", anilistID)
	val, err := cached(key, EpisodeTTL, func() (any, error) {
		req, err := http.NewRequestWithContext(ctx, "GET", u, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Accept", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return nil, fmt.Errorf("anizip request failed: %w", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			return nil, fmt.Errorf("anizip returned %d: %s", resp.StatusCode, string(body))
		}
		var raw struct {
			Titles       map[string]json.RawMessage `json:"titles"`
			EpisodeCount int                        `json:"episodeCount"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
			return nil, fmt.Errorf("failed to decode anizip meta: %w", err)
		}
		out := &AniZipMediaMeta{EpisodeCount: raw.EpisodeCount}
		for k, v := range raw.Titles {
			var s string
			if err := json.Unmarshal(v, &s); err == nil && s != "" {
				switch k {
				case "english", "en":
					if out.English == "" {
						out.English = strings.TrimSpace(s)
					}
				case "romaji", "x-jat":
					if out.Romaji == "" {
						out.Romaji = strings.TrimSpace(s)
					}
				case "synonyms":
					continue
				}
				continue
			}
			// "synonyms" is a list of strings.
			if k == "synonyms" {
				var list []string
				if err := json.Unmarshal(v, &list); err == nil {
					for _, s := range list {
						if s = strings.TrimSpace(s); s != "" {
							out.Synonyms = append(out.Synonyms, s)
						}
					}
				}
			}
		}
		if out.English == "" && out.Romaji == "" {
			return nil, fmt.Errorf("anizip has no titles for anilist_id=%d", anilistID)
		}
		return out, nil
	})
	if err != nil {
		return nil, err
	}
	meta, _ := val.(*AniZipMediaMeta)
	return meta, nil
}

func FetchAniZipEpisodes(ctx context.Context, client *http.Client, anilistID int) (map[string]AniZipEpisode, error) {
	if client == nil {
		client = &http.Client{Timeout: RequestTimeout}
	}
	u := fmt.Sprintf("%s/mappings?anilist_id=%d", AniZipBase, anilistID)
	key := cacheKey("anizip", anilistID)
	val, err := cached(key, EpisodeTTL, func() (any, error) {
		req, err := http.NewRequestWithContext(ctx, "GET", u, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Accept", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return nil, fmt.Errorf("anizip request failed: %w", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			return nil, fmt.Errorf("anizip returned %d: %s", resp.StatusCode, string(body))
		}
		var data AniZipResponse
		if err := json.NewDecoder(resp.Body).Decode(&data); err != nil {
			return nil, fmt.Errorf("failed to decode anizip: %w", err)
		}
		return data.Episodes, nil
	})
	if err != nil {
		return nil, err
	}
	episodes, _ := val.(map[string]AniZipEpisode)
	return episodes, nil
}

// AniZipImage is one entry of the AniZip /mappings "images" array.
type AniZipImage struct {
	CoverType string `json:"coverType"`
	URL       string `json:"url"`
}

// FetchAniZipCover returns the best show-level cover from AniZip images
// (Poster > Fanart > Banner > any https). Used as manual thumbnail fallback
// when AniList is down and per-episode AniZip/TMDB images are missing.
// Returns "" when unavailable. No Jikan involved.
func FetchAniZipCover(ctx context.Context, client *http.Client, anilistID int) string {
	if anilistID <= 0 {
		return ""
	}
	if client == nil {
		client = &http.Client{Timeout: RequestTimeout}
	}
	u := fmt.Sprintf("%s/mappings?anilist_id=%d", AniZipBase, anilistID)
	key := cacheKey("anizip-cover", anilistID)
	val, err := cached(key, EpisodeTTL, func() (any, error) {
		req, err := http.NewRequestWithContext(ctx, "GET", u, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Accept", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("anizip returned %d", resp.StatusCode)
		}
		var raw struct {
			Images []AniZipImage `json:"images"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
			return nil, err
		}
		return pickAniZipCover(raw.Images), nil
	})
	if err != nil {
		return ""
	}
	s, _ := val.(string)
	return strings.TrimSpace(s)
}

func pickAniZipCover(images []AniZipImage) string {
	var banner, other string
	for _, img := range images {
		u := strings.TrimSpace(img.URL)
		// https-only: http images break on https frontends (mixed content).
		if u == "" || !strings.HasPrefix(u, "https://") {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(img.CoverType)) {
		case "poster":
			return u
		case "fanart":
			if other == "" {
				other = u
			}
		case "banner":
			if banner == "" {
				banner = u
			}
		default:
			if other == "" {
				other = u
			}
		}
	}
	if other != "" {
		return other
	}
	return banner
}

// FetchTmdbFallbackPoster returns a show-level TMDB poster/backdrop for the
// given anime via its AniBridge mapping. Used as the last manual thumbnail
// fallback when AniList cover + AniZip images + episode stills are all
// missing (typical hentai-outage case). Returns "" when unavailable.
func FetchTmdbFallbackPoster(ctx context.Context, client *http.Client, token string, anilistID int) string {
	if anilistID <= 0 || strings.TrimSpace(token) == "" {
		return ""
	}
	if client == nil {
		client = &http.Client{Timeout: RequestTimeout}
	}
	payload, err := getMapping(ctx, client, anilistID)
	if err != nil {
		return ""
	}
	if shows, _ := extractTmdbShowMappings(payload, anilistID); len(shows) > 0 {
		m := shows[0]
		if show, err := getTmdbShow(ctx, client, token, m.ShowID); err == nil {
			if p := strings.TrimSpace(text(show["poster_path"])); p != "" {
				if u := safeStillUrl(p); u != "" {
					return u
				}
			}
			if b := strings.TrimSpace(text(show["backdrop_path"])); b != "" {
				if u := safeStillUrl(b); u != "" {
					return u
				}
			}
		}
	}
	if movies, _ := extractTmdbMovieMappings(payload, anilistID); len(movies) > 0 {
		if movie, err := getTmdbMovie(ctx, client, token, movies[0].MovieID); err == nil {
			if p := strings.TrimSpace(text(movie["poster_path"])); p != "" {
				if u := safeStillUrl(p); u != "" {
					return u
				}
			}
			if b := strings.TrimSpace(text(movie["backdrop_path"])); b != "" {
				if u := safeStillUrl(b); u != "" {
					return u
				}
			}
		}
	}
	return ""
}

// FetchTmdbLogo returns the best title logo (wordmark) for an AniList ID,
// using the same AniList→TMDB mapping the episode fetcher relies on.
// Preference: English logo, then the textless original ("null" language),
// then any language. Empty string when there is no mapping or no logo.
func FetchTmdbLogo(ctx context.Context, client *http.Client, token string, anilistID int) string {
	if anilistID <= 0 || strings.TrimSpace(token) == "" {
		return ""
	}
	if client == nil {
		client = &http.Client{Timeout: RequestTimeout}
	}
	payload, err := getMapping(ctx, client, anilistID)
	if err != nil {
		return ""
	}
	if shows, _ := extractTmdbShowMappings(payload, anilistID); len(shows) > 0 {
		if u := pickTmdbLogo(ctx, client, token, "tv", shows[0].ShowID); u != "" {
			return u
		}
	}
	if movies, _ := extractTmdbMovieMappings(payload, anilistID); len(movies) > 0 {
		if u := pickTmdbLogo(ctx, client, token, "movie", movies[0].MovieID); u != "" {
			return u
		}
	}
	// AniBridge carries no TMDB id for many titles; the Fribb list covers
	// most of those (cached 24h as one bulk fetch).
	if fribb, ferr := getFribbMappings(ctx, client, anilistID); ferr == nil {
		for _, mp := range fribb {
			kind, id := "tv", mp.ShowID
			if mp.Type == "movie" {
				kind, id = "movie", mp.MovieID
			}
			if u := pickTmdbLogo(ctx, client, token, kind, id); u != "" {
				return u
			}
		}
	}
	return ""
}

// FetchTmdbLogoByTitle resolves a logo through a TMDB title search, for
// titles no mapping service knows yet. kind is "tv" or "movie".
func FetchTmdbLogoByTitle(ctx context.Context, client *http.Client, token, kind, title string) string {
	if strings.TrimSpace(token) == "" || strings.TrimSpace(title) == "" {
		return ""
	}
	if client == nil {
		client = &http.Client{Timeout: RequestTimeout}
	}
	if kind != "movie" {
		kind = "tv"
	}
	id := resolveTmdbIDByTitle(ctx, client, token, kind, title)
	if id <= 0 {
		return ""
	}
	return pickTmdbLogo(ctx, client, token, kind, id)
}

func pickTmdbLogo(ctx context.Context, client *http.Client, token, kind string, id int) string {
	imgs, err := getTmdbImages(ctx, client, token, kind, id)
	if err != nil {
		return ""
	}
	logos, _ := imgs["logos"].([]any)
	return safeStillUrl(pickLogoPath(logos))
}

// pickLogoPath selects the best logo file path: English first, textless
// (no language) second, then whatever comes first. Pure so it is testable
// without HTTP.
func pickLogoPath(logos []any) string {
	byEn, byNone, first := "", "", ""
	for _, raw := range logos {
		l, _ := raw.(map[string]any)
		path := text(l["file_path"])
		if path == "" {
			continue
		}
		if first == "" {
			first = path
		}
		lang := l["iso_639_1"]
		s, ok := lang.(string)
		switch {
		case ok && s == "en" && byEn == "":
			byEn = path
		case !ok && byNone == "":
			byNone = path
		}
	}
	if byEn != "" {
		return byEn
	}
	if byNone != "" {
		return byNone
	}
	return first
}

func getTmdbImages(ctx context.Context, client *http.Client, token, kind string, id int) (map[string]any, error) {
	if strings.TrimSpace(token) == "" {
		return nil, newResolverError("TMDB_NOT_CONFIGURED", "TMDB metadata is not configured.", 503)
	}
	u := fmt.Sprintf("%s/%s/%d/images?include_image_language=en,null", TMDBAPIBase, kind, id)
	key := cacheKey("tmdb-images", map[string]any{"kind": kind, "id": id})
	val, err := cached(key, SeasonTTL, func() (any, error) {
		return requestJson(ctx, client, u, map[string]string{"Accept": "application/json", "Authorization": "Bearer " + token}, "TMDB_UNAVAILABLE", "TMDB images are unavailable.")
	})
	if err != nil {
		return nil, err
	}
	return val.(map[string]any), nil
}

// ResolveEpisodesWithAnizip resolves episode metadata using AniZip + TMDB bidirectional merge.
func ResolveEpisodesWithAnizip(ctx context.Context, client *http.Client, token string, anilistID int, episodeNumbers []int) (*ResolveResult, error) {
	// Fetch TMDB metadata
	tmdbResult, tmdbErr := ResolveEpisodes(ctx, client, token, anilistID, episodeNumbers)
	// Fetch AniZip metadata
	anizipData, anizipErr := FetchAniZipEpisodes(ctx, client, anilistID)

	if tmdbErr != nil && anizipErr != nil {
		return nil, fmt.Errorf("both TMDB and AniZip failed: tmdb=%v anizip=%v", tmdbErr, anizipErr)
	}

	// Build TMDB lookup by episode number
	tmdbByNumber := map[int]*EpisodeMetadata{}
	if tmdbResult != nil {
		for _, ep := range tmdbResult.Episodes {
			tmdbByNumber[ep.Number] = ep
		}
	}

	// Merge using MergeEpisode
	merged := make([]*EpisodeMetadata, 0, len(episodeNumbers))
	for _, num := range episodeNumbers {
		anizipEp, hasAnizip := anizipData[fmt.Sprintf("%d", num)]
		var aniTitle, aniThumb string
		if hasAnizip {
			aniTitle = anizipEp.BestTitle()
			aniThumb = anizipEp.Thumbnail
		}
		tmdbMeta := tmdbByNumber[num]
		finalTitle, finalThumb := MergeEpisode(anilistID, num, aniTitle, aniThumb, tmdbMeta)

		meta := &EpisodeMetadata{
			Number: num,
			Title:  finalTitle,
		}
		if finalThumb != "" {
			meta.Thumbnail = &finalThumb
		}
		// Carry description/airdate from TMDB if available
		if tmdbMeta != nil {
			if tmdbMeta.Description != nil {
				meta.Description = tmdbMeta.Description
			}
			if tmdbMeta.Airdate != nil {
				meta.Airdate = tmdbMeta.Airdate
			}
		} else if hasAnizip && anizipEp.Airdate != "" {
			meta.Airdate = &anizipEp.Airdate
		}
		merged = append(merged, meta)
	}

	source := "anizip+tmdb"
	if tmdbErr != nil {
		source = "anizip"
	} else if anizipErr != nil {
		source = "tmdb"
	}
	return &ResolveResult{
		AnilistID:    anilistID,
		Source:       source,
		CacheSeconds: int(EpisodeTTL.Seconds()),
		Episodes:     merged,
	}, nil
}

// --- Range parsing (port of JS parseRange / mapEpisodeNumber) ---

type rng struct {
	start int
	end   *int // nil = open ended
}

func parseRange(s string) *rng {
	s = strings.TrimSpace(s)
	m := regexp.MustCompile(`^(\d+)(?:-(\d*)?)?$`).FindStringSubmatch(s)
	if m == nil {
		return nil
	}
	start, _ := strconv.Atoi(m[1])
	if start <= 0 {
		return nil
	}
	if m[2] == "" && !strings.Contains(s, "-") {
		// single number without dash? like "5" → 5-5? In JS "1" would be "1" alone? Actually parseRange("1") => start=1 end=nil? But JS expects "1-". For safety handle both.
		// The JS regex: ^(\d+)(?:-(\d*)?)?$ → "1" => start=1 end=nil (since second group undefined but dash not present? Actually group2 undefined, but we treat as nil)
		// But then map logic would treat as open ended, which is correct for "1" ?

		// However for "1" alone we want 1-1? In AniBridge mappings, single mapping like "1": "1" means entry "1" key → parseRange("1") should be 1-1? Let's see JS: text("1").match(/^(\d+)(?:-(\d*)?)?$/) → match[1]="1", match[2]=undefined → period. Then they do end = match[2] === undefined ? null : ... So "1" => end null. Then hasOpenEnded would think open ended. Might be intentional - but we will handle single as start..start if no dash?
		// To avoid break, if original string doesn't contain "-", treat end = start
		if !strings.Contains(s, "-") {
			e := start
			return &rng{start: start, end: &e}
		}
		return &rng{start: start, end: nil}
	}
	if m[2] == "" {
		// "1-" open ended
		return &rng{start: start, end: nil}
	}
	end, _ := strconv.Atoi(m[2])
	if end < start {
		return nil
	}
	return &rng{start: start, end: &end}
}

func mapEpisodeNumber(rangeMap map[string]string, anilistEpisode int) *int {
	if anilistEpisode <= 0 || rangeMap == nil {
		return nil
	}
	for srcRangeVal, targetRangeVal := range rangeMap {
		src := parseRange(srcRangeVal)
		if src == nil || anilistEpisode < src.start || (src.end != nil && anilistEpisode > *src.end) {
			continue
		}
		parts := strings.SplitN(strings.TrimSpace(targetRangeVal), "|", 2)
		if len(parts) == 2 {
			if r, err := strconv.Atoi(strings.TrimSpace(parts[1])); err == nil && r != 1 {
				return nil
			}
		}
		targetRangesStr := strings.TrimSpace(parts[0])
		offset := anilistEpisode - src.start
		for _, trStr := range strings.Split(targetRangesStr, ",") {
			tr := parseRange(strings.TrimSpace(trStr))
			if tr == nil {
				continue
			}
			var length int
			if tr.end == nil {
				length = 1 << 30 // infinity
			} else {
				length = *tr.end - tr.start + 1
			}
			if offset < length {
				v := tr.start + offset
				return &v
			}
			offset -= length
		}
		return nil
	}
	return nil
}

// --- Mapping extraction ---

type tmdbMapping struct {
	Type         string            `json:"type"` // tv or movie
	ShowID       int               `json:"showId,omitempty"`
	SeasonNumber int               `json:"seasonNumber,omitempty"`
	MovieID      int               `json:"movieId,omitempty"`
	Ranges       map[string]string `json:"ranges"`
	TmdbNumber   *int              `json:"-"`
}

func extractMappingSource(payload map[string]any, anilistID int) (map[string]any, error) {
	data, _ := payload["data"].(map[string]any)
	if data == nil {
		return nil, newResolverError("TMDB_MAPPING_NOT_FOUND", "No verified AniList-to-TMDB mapping exists for this anime.", 404)
	}
	key := fmt.Sprintf("anilist:%d", anilistID)
	src, ok := data[key].(map[string]any)
	if !ok || src == nil {
		return nil, newResolverError("TMDB_MAPPING_NOT_FOUND", "No verified AniList-to-TMDB mapping exists for this anime.", 404)
	}
	return src, nil
}

func extractTmdbShowMappings(payload map[string]any, anilistId int) ([]tmdbMapping, error) {
	src, err := extractMappingSource(payload, anilistId)
	if err != nil {
		return nil, err
	}
	re := regexp.MustCompile(`^tmdb_show:(\d+):s(\d+)$`)
	var out []tmdbMapping
	for descriptor, rangesVal := range src {
		m := re.FindStringSubmatch(descriptor)
		if m == nil {
			continue
		}
		rangesMap := toStringMap(rangesVal)
		if rangesMap == nil {
			continue
		}
		showId, _ := strconv.Atoi(m[1])
		seasonNum, _ := strconv.Atoi(m[2])
		out = append(out, tmdbMapping{Type: "tv", ShowID: showId, SeasonNumber: seasonNum, Ranges: rangesMap})
	}
	return out, nil
}

func extractTmdbMovieMappings(payload map[string]any, anilistId int) ([]tmdbMapping, error) {
	src, err := extractMappingSource(payload, anilistId)
	if err != nil {
		return nil, err
	}
	re := regexp.MustCompile(`^tmdb_movie:(\d+)$`)
	var out []tmdbMapping
	for descriptor, rangesVal := range src {
		m := re.FindStringSubmatch(descriptor)
		if m == nil {
			continue
		}
		rangesMap := toStringMap(rangesVal)
		if rangesMap == nil {
			continue
		}
		movieId, _ := strconv.Atoi(m[1])
		out = append(out, tmdbMapping{Type: "movie", MovieID: movieId, Ranges: rangesMap})
	}
	return out, nil
}

func toStringMap(v any) map[string]string {
	m, ok := v.(map[string]any)
	if !ok {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, vv := range m {
		if s, ok := vv.(string); ok {
			out[k] = s
		} else {
			out[k] = fmt.Sprintf("%v", vv)
		}
	}
	return out
}

func selectTmdbMappingForEpisode(mappings []tmdbMapping, anilistEpisode int) *tmdbMapping {
	var candidates []tmdbMapping
	for _, m := range mappings {
		n := mapEpisodeNumber(m.Ranges, anilistEpisode)
		if n != nil {
			c := m
			c.TmdbNumber = n
			candidates = append(candidates, c)
		}
	}
	if len(candidates) == 1 {
		return &candidates[0]
	}
	return nil
}

// identityAlignedContinuation reports whether every range in the map is
// identity-aligned — each source range starts at 1 and carries one constant
// source->target offset across its whole span — and returns that offset plus
// the largest verified source episode. Used to decide whether a mapping may
// be extended 1:1 past its verified frontier for episodes AniBridge has not
// verified yet. Exotic forms (multi-target comma lists, |re flags, open
// ended ranges, mid-season starts) intentionally fail this check so only
// the plain fresh-show shape ever gets extended.
func identityAlignedContinuation(rangeMap map[string]string) (offset, maxEnd int, ok bool) {
	if len(rangeMap) == 0 {
		return 0, 0, false
	}
	first := true
	for srcVal, tgtVal := range rangeMap {
		src := parseRange(srcVal)
		tgt := parseRange(strings.TrimSpace(strings.SplitN(tgtVal, "|", 2)[0]))
		if src == nil || tgt == nil || src.start != 1 || src.end == nil || tgt.end == nil {
			return 0, 0, false
		}
		off := tgt.start - src.start
		if *tgt.end-*src.end != off {
			return 0, 0, false
		}
		if first {
			offset = off
			first = false
		} else if off != offset {
			return 0, 0, false
		}
		if *src.end > maxEnd {
			maxEnd = *src.end
		}
	}
	return offset, maxEnd, true
}

func hasOpenEndedSourceRange(rangeMap map[string]string, anilistEpisode int) bool {
	if anilistEpisode <= 0 || rangeMap == nil {
		return false
	}
	for srcRangeVal := range rangeMap {
		src := parseRange(srcRangeVal)
		if src != nil && src.end == nil && anilistEpisode >= src.start {
			return true
		}
	}
	return false
}

func continuationSeasonNumbers(show map[string]any, afterSeasonNumber int) []int {
	if afterSeasonNumber <= 0 {
		return nil
	}
	seasons, _ := show["seasons"].([]any)
	set := map[int]bool{}
	for _, s := range seasons {
		m, _ := s.(map[string]any)
		if m == nil {
			continue
		}
		var n int
		switch v := m["season_number"].(type) {
		case float64:
			n = int(v)
		case int:
			n = v
		}
		if n > afterSeasonNumber {
			set[n] = true
		}
	}
	var out []int
	for k := range set {
		out = append(out, k)
	}
	sort.Ints(out)
	return out
}

func safeStillUrl(path string) string {
	p := strings.TrimSpace(path)
	// .svg included: TMDB title logos are commonly vector files.
	if matched, _ := regexp.MatchString(`^\/[A-Za-z0-9_-]+\.(?:jpg|jpeg|png|webp|svg)$`, p); !matched {
		return ""
	}
	return TMDBImageBase + p
}

func isPublishedTitle(v string) bool {
	t := strings.TrimSpace(v)
	if t == "" {
		return false
	}
	if matched, _ := regexp.MatchString(`(?i)^episode\s+\d+$`, t); matched {
		return false
	}
	if matched, _ := regexp.MatchString(`(?i)^(?:tba|tbd|untitled|unknown)$`, t); matched {
		return false
	}
	return true
}

// --- HTTP helpers ---

func requestJson(ctx context.Context, client *http.Client, url string, headers map[string]string, unavailableCode, unavailableMsg string) (map[string]any, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, newResolverError(unavailableCode, unavailableMsg, 502)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	ctx2, cancel := context.WithTimeout(ctx, RequestTimeout)
	defer cancel()
	req = req.WithContext(ctx2)
	resp, err := client.Do(req)
	if err != nil {
		if ctx2.Err() == context.DeadlineExceeded {
			return nil, newResolverError(unavailableCode, unavailableMsg+" Request timed out.", 502)
		}
		return nil, newResolverError(unavailableCode, unavailableMsg, 502)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	var payload map[string]any
	_ = json.Unmarshal(body, &payload)
	if resp.StatusCode == 429 {
		retry := 0
		if v := resp.Header.Get("Retry-After"); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				retry = n
			}
		}
		return nil, &ResolverError{Code: "TMDB_RATE_LIMITED", Message: "TMDB is busy. Please try again shortly.", Status: 429, RetryAfter: &retry}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, newResolverError(unavailableCode, unavailableMsg, 502)
	}
	if payload == nil {
		payload = map[string]any{}
		_ = json.Unmarshal(body, &payload)
		if payload == nil {
			// try generic
			var generic map[string]any
			if err := json.Unmarshal(body, &generic); err == nil {
				payload = generic
			}
		}
	}
	// Ensure we return raw JSON map; if API returned array, wrap?
	return payload, nil
}

func mappingRequestUrl(anilistID int) string {
	return fmt.Sprintf("%s?provider=anilist&id=%d&limit=%d", AnibridgeMappingsAPI, anilistID, MappingResponseLimit)
}

func getMapping(ctx context.Context, client *http.Client, anilistID int) (map[string]any, error) {
	key := cacheKey("anibridge-mapping", anilistID)
	val, err := cached(key, MappingTTL, func() (any, error) {
		return requestJson(ctx, client, mappingRequestUrl(anilistID), map[string]string{"Accept": "application/json"}, "MAPPING_UNAVAILABLE", "The verified episode mapping service is unavailable.")
	})
	if err != nil {
		return nil, err
	}
	if m, ok := val.(map[string]any); ok {
		return m, nil
	}
	return nil, fmt.Errorf("invalid mapping cache type")
}

func getTmdbSeason(ctx context.Context, client *http.Client, token string, showID, seasonNumber int) (map[string]any, error) {
	if strings.TrimSpace(token) == "" {
		return nil, newResolverError("TMDB_NOT_CONFIGURED", "TMDB episode metadata is not configured.", 503)
	}
	// include_adult=true keeps adult (hentai) entries servable; harmless for non-adult.
	u := fmt.Sprintf("%s/tv/%d/season/%d?language=en-US&include_adult=true", TMDBAPIBase, showID, seasonNumber)
	key := cacheKey("tmdb-season", map[string]int{"showId": showID, "seasonNumber": seasonNumber})
	val, err := cached(key, SeasonTTL, func() (any, error) {
		return requestJson(ctx, client, u, map[string]string{"Accept": "application/json", "Authorization": "Bearer " + token}, "TMDB_UNAVAILABLE", "TMDB episode metadata is unavailable.")
	})
	if err != nil {
		return nil, err
	}
	return val.(map[string]any), nil
}

func getTmdbShow(ctx context.Context, client *http.Client, token string, showID int) (map[string]any, error) {
	if strings.TrimSpace(token) == "" {
		return nil, newResolverError("TMDB_NOT_CONFIGURED", "TMDB episode metadata is not configured.", 503)
	}
	u := fmt.Sprintf("%s/tv/%d?language=en-US&include_adult=true", TMDBAPIBase, showID)
	key := cacheKey("tmdb-show", showID)
	val, err := cached(key, SeasonTTL, func() (any, error) {
		return requestJson(ctx, client, u, map[string]string{"Accept": "application/json", "Authorization": "Bearer " + token}, "TMDB_UNAVAILABLE", "TMDB episode metadata is unavailable.")
	})
	if err != nil {
		return nil, err
	}
	return val.(map[string]any), nil
}

// fetchTmdbSeasonFresh bypasses the 24h season read-cache (a cached season
// payload can predate episodes TMDB has since published for an airing show)
// but stores whatever it gets back under the short seasonFreshTTL, so repeat
// and concurrent requests during one episode-list build reuse the fresh
// payload instead of each paying a TMDB round trip.
func fetchTmdbSeasonFresh(ctx context.Context, client *http.Client, token string, showID, seasonNumber int) (map[string]any, error) {
	if strings.TrimSpace(token) == "" {
		return nil, newResolverError("TMDB_NOT_CONFIGURED", "TMDB episode metadata is not configured.", 503)
	}
	u := fmt.Sprintf("%s/tv/%d/season/%d?language=en-US&include_adult=true", TMDBAPIBase, showID, seasonNumber)
	key := cacheKey("tmdb-season", map[string]int{"showId": showID, "seasonNumber": seasonNumber})
	m, err := requestJson(ctx, client, u, map[string]string{"Accept": "application/json", "Authorization": "Bearer " + token}, "TMDB_UNAVAILABLE", "TMDB episode metadata is unavailable.")
	if err != nil {
		return nil, err
	}
	responseCache.Store(key, cacheEntry{value: m, expiresAt: time.Now().Add(seasonFreshTTL), size: estimateCacheBytes(m, 12)})
	return m, nil
}

func getTmdbMovie(ctx context.Context, client *http.Client, token string, movieID int) (map[string]any, error) {
	if strings.TrimSpace(token) == "" {
		return nil, newResolverError("TMDB_NOT_CONFIGURED", "TMDB episode metadata is not configured.", 503)
	}
	u := fmt.Sprintf("%s/movie/%d?language=en-US&include_adult=true", TMDBAPIBase, movieID)
	key := cacheKey("tmdb-movie", movieID)
	val, err := cached(key, SeasonTTL, func() (any, error) {
		return requestJson(ctx, client, u, map[string]string{"Accept": "application/json", "Authorization": "Bearer " + token}, "TMDB_UNAVAILABLE", "TMDB episode metadata is unavailable.")
	})
	if err != nil {
		return nil, err
	}
	return val.(map[string]any), nil
}

type EpisodeMetadata struct {
	Number      int     `json:"number"`
	Title       string  `json:"title"`
	Thumbnail   *string `json:"thumbnail"`
	Description *string `json:"description"`
	Airdate     *string `json:"airdate"`
}

func toTmdbEpisodeMetadata(entry map[string]any, anilistNumber, tmdbNumber int) *EpisodeMetadata {
	var epNum int
	switch v := entry["episode_number"].(type) {
	case float64:
		epNum = int(v)
	case int:
		epNum = v
	default:
		return nil
	}
	if epNum != tmdbNumber {
		return nil
	}
	name, _ := entry["name"].(string)
	// Placeholder names ("Episode 3") must never reach clients as titles,
	// but the entry itself still carries real air date / overview / still,
	// keep those and blank the title so the handler's generic title shows.
	if !isPublishedTitle(name) {
		name = ""
	}
	thumb := safeStillUrl(text(entry["still_path"]))
	var thumbPtr *string
	if thumb != "" {
		thumbPtr = &thumb
	}
	var descPtr *string
	if d := strings.TrimSpace(text(entry["overview"])); d != "" {
		descPtr = &d
	}
	var airPtr *string
	if a := strings.TrimSpace(text(entry["air_date"])); a != "" {
		airPtr = &a
	}
	return &EpisodeMetadata{
		Number:      anilistNumber,
		Title:       strings.TrimSpace(name),
		Thumbnail:   thumbPtr,
		Description: descPtr,
		Airdate:     airPtr,
	}
}

func toTmdbMovieMetadata(entry map[string]any, anilistNumber, tmdbNumber int) *EpisodeMetadata {
	if tmdbNumber != 1 {
		return nil
	}
	title, _ := entry["title"].(string)
	if !isPublishedTitle(title) {
		return nil
	}
	var thumb string
	if bp, _ := entry["backdrop_path"].(string); strings.TrimSpace(bp) != "" {
		thumb = safeStillUrl(bp)
	}
	if thumb == "" {
		if pp, _ := entry["poster_path"].(string); strings.TrimSpace(pp) != "" {
			thumb = safeStillUrl(pp)
		}
	}
	var thumbPtr *string
	if thumb != "" {
		thumbPtr = &thumb
	}
	var descPtr *string
	if d := strings.TrimSpace(text(entry["overview"])); d != "" {
		descPtr = &d
	}
	var airPtr *string
	if a := strings.TrimSpace(text(entry["release_date"])); a != "" {
		airPtr = &a
	}
	return &EpisodeMetadata{
		Number:      anilistNumber,
		Title:       strings.TrimSpace(title),
		Thumbnail:   thumbPtr,
		Description: descPtr,
		Airdate:     airPtr,
	}
}

type ResolveResult struct {
	AnilistID    int                `json:"anilistId"`
	Source       string             `json:"source"`
	CacheSeconds int                `json:"cacheSeconds"`
	Episodes     []*EpisodeMetadata `json:"episodes"`
	Mapped       []int              `json:"mapped"`
	Missing      []int              `json:"missing"`
	Mapping      map[string]any     `json:"mapping,omitempty"`
}

// ResolveEpisodes is the Go port of api/tmdb-episodes.js:267 resolveEpisodes
// It first tries AniBridge verified mappings, then falls back to Fribb/anime-lists exhaustive mapping for 100% coverage.
// ResolveEpisodes resolves episode metadata without a title hint (kept for
// background enrichment paths).
func ResolveEpisodes(ctx context.Context, client *http.Client, token string, anilistID int, episodeNumbers []int) (*ResolveResult, error) {
	return ResolveEpisodesWithTitles(ctx, client, token, anilistID, episodeNumbers, nil)
}

// ResolveEpisodesWithTitle resolves episode metadata with a single title
// hint. The title enables the TMDB title-search fallback when AniBridge has
// no direct tmdb_show descriptor (newly-verified shows only carry nested
// ranges).
func ResolveEpisodesWithTitle(ctx context.Context, client *http.Client, token string, anilistID int, episodeNumbers []int, title string) (*ResolveResult, error) {
	if strings.TrimSpace(title) == "" {
		return ResolveEpisodesWithTitles(ctx, client, token, anilistID, episodeNumbers, nil)
	}
	return ResolveEpisodesWithTitles(ctx, client, token, anilistID, episodeNumbers, []string{title})
}

// ResolveEpisodesWithTitles resolves episode metadata trying every title in
// order (AniList english, romaji, userPreferred) for the TMDB title-search
// fallback: TMDB frequently indexes a show under its romaji name while the
// english search misses (or vice versa), so one title is not enough.
func ResolveEpisodesWithTitles(ctx context.Context, client *http.Client, token string, anilistID int, episodeNumbers []int, titles []string) (*ResolveResult, error) {
	if client == nil {
		client = &http.Client{Timeout: RequestTimeout}
	}
	// dedup & sort & limit
	uniq := map[int]bool{}
	for _, n := range episodeNumbers {
		if n > 0 {
			uniq[n] = true
		}
	}
	var nums []int
	for k := range uniq {
		nums = append(nums, k)
	}
	sort.Ints(nums)
	if len(nums) == 0 {
		return nil, newResolverError("INVALID_EPISODES", "Provide one or more positive episode numbers.", 400)
	}
	if len(nums) > MaxEpisodeNumbers {
		return nil, newResolverError("TOO_MANY_EPISODES", fmt.Sprintf("Request at most %d episode numbers.", MaxEpisodeNumbers), 400)
	}
	payload, err := getMapping(ctx, client, anilistID)
	var mappings []tmdbMapping
	if err == nil {
		showMappings, _ := extractTmdbShowMappings(payload, anilistID)
		movieMappings, _ := extractTmdbMovieMappings(payload, anilistID)
		mappings = append([]tmdbMapping{}, showMappings...)
		mappings = append(mappings, movieMappings...)
	}
	// No direct tmdb_show/tmdb_movie descriptor: AniBridge often still
	// carries nested identity ranges (anilist:{id} -> mal:{id} -> ranges)
	// for newly-verified shows, but no TMDB id. Verified Fribb is tried
	// first below; if that yields nothing, chain the nested ranges with a
	// TMDB title search for the show id, no MAL/Jikan lookup involved.
	titleFallback := func() {
		if len(mappings) > 0 {
			return
		}
		tmdbID := 0
		for _, candidate := range titles {
			if strings.TrimSpace(candidate) == "" {
				continue
			}
			if tmdbID = resolveTmdbIDByTitle(ctx, client, token, "tv", candidate); tmdbID > 0 {
				break
			}
		}
		if tmdbID <= 0 {
			return
		}
		ranges := extractNestedRanges(payload, anilistID)
		if len(ranges) == 0 {
			ranges = make(map[string]string, len(nums))
			for _, n := range nums {
				s := strconv.Itoa(n)
				ranges[s] = s
			}
		}
		mappings = append(mappings, tmdbMapping{
			Type: "tv", ShowID: tmdbID, SeasonNumber: 1, Ranges: ranges,
		})
	}
	if len(mappings) == 0 {
		// AniBridge missing or unverified -> try Fribb fallback (exhaustive but less verified)
		if fribb, ferr := getFribbMappings(ctx, client, anilistID); ferr == nil && len(fribb) > 0 {
			mappings = fribb
		}
	}
	if len(mappings) == 0 {
		// Last resort: TMDB title search chained with AniBridge's nested
		// identity ranges (covers newly-verified shows with no tmdb id yet).
		titleFallback()
	}
	if len(mappings) == 0 {
		if err != nil {
			return nil, err
		}
		return nil, newResolverError("TMDB_MEDIA_MAPPING_NOT_FOUND", "No verified TMDB television or movie mapping exists for this anime.", 404)
	}
	requested := map[int]*tmdbMapping{}
	for _, n := range nums {
		requested[n] = selectTmdbMappingForEpisode(mappings, n)
	}
	// Airing shows: AniBridge verifies ranges incrementally as episodes
	// air, so the newest episodes of a season sit beyond every verified
	// range while TMDB already carries them (observed: AniList 206814 was
	// mapped 1-2 while TMDB served 1-4 with titles and stills). For a tv
	// mapping whose ranges are identity-aligned (source starts at 1, one
	// constant source->target offset) extend it 1:1 for requested numbers
	// strictly past the verified end. Worst case the TMDB season does not
	// have the episode yet and the number lands in Missing exactly as
	// before the extension; once AniBridge verifies the real range, it
	// wins. Mid-season-offset mappings (src 10-22 -> tgt 1-12) never
	// qualify, so verified sequel semantics are untouched.
	for _, n := range nums {
		if requested[n] != nil {
			continue
		}
		var best *tmdbMapping
		bestEnd := 0
		for i := range mappings {
			m := &mappings[i]
			if m.Type != "tv" {
				continue
			}
			_, end, ok := identityAlignedContinuation(m.Ranges)
			if !ok || n <= end {
				continue
			}
			if best == nil || end > bestEnd {
				best, bestEnd = m, end
			}
		}
		if best == nil {
			continue
		}
		offset, _, _ := identityAlignedContinuation(best.Ranges)
		target := n + offset
		if target < 1 {
			continue
		}
		// Per-episode copy of the mapping (selectTmdbMappingForEpisode
		// does the same for verified episodes): each requested number
		// carries its own target in TmdbNumber, and the RANGES MAP ITSELF
		// must be cloned — struct copy shares the map header, and writing
		// the singleton into the shared map would pollute the base
		// mapping's verified ranges, breaking identityAlignedContinuation
		// for every later number (observed: episode 4 lost its mapping
		// once episode 3's singleton landed in the shared map). The
		// copies collapse back to one season fetch via the activeMap
		// show/season dedup below.
		ext := *best
		ext.Ranges = make(map[string]string, len(best.Ranges)+1)
		for rk, rv := range best.Ranges {
			ext.Ranges[rk] = rv
		}
		ext.Ranges[strconv.Itoa(n)] = strconv.Itoa(target)
		ext.TmdbNumber = &target
		mappings = append(mappings, ext)
		requested[n] = &mappings[len(mappings)-1]
	}
	// active mappings dedup
	activeMap := map[string]tmdbMapping{}
	for _, m := range requested {
		if m == nil {
			continue
		}
		key := ""
		if m.Type == "tv" {
			key = fmt.Sprintf("tv:%d:%d", m.ShowID, m.SeasonNumber)
		} else {
			key = fmt.Sprintf("movie:%d", m.MovieID)
		}
		activeMap[key] = *m
	}
	active := make([]tmdbMapping, 0, len(activeMap))
	for _, v := range activeMap {
		active = append(active, v)
	}
	sort.Slice(active, func(i, j int) bool {
		a, b := active[i], active[j]
		if a.Type != b.Type {
			return a.Type < b.Type
		}
		if a.ShowID != b.ShowID {
			return a.ShowID < b.ShowID
		}
		return a.SeasonNumber < b.SeasonNumber
	})
	if len(active) == 0 {
		return &ResolveResult{
			AnilistID:    anilistID,
			Source:       "tmdb",
			CacheSeconds: int(EpisodeTTL.Seconds()),
			Episodes:     []*EpisodeMetadata{},
			Missing:      nums,
		}, nil
	}
	// fetch TMDB metadata
	//
	// Seasons/movies are independent of each other, and long-running shows
	// map to many TMDB seasons (One Piece: ~20). Sequential fetching made
	// cold episode lists take 10s+ (20+ HTTP round trips in a row), so fetch
	// them through a bounded worker pool, then verify/merge deterministically
	// below, same output, same error semantics, a fraction of the latency.
	type seasonResult struct {
		mapping tmdbMapping
		season  map[string]any // tv
		movie   map[string]any // movie
		err     error
	}
	results := make([]seasonResult, len(active))
	sem := make(chan struct{}, 16)
	var fetchWg sync.WaitGroup
	for i := range active {
		fetchWg.Add(1)
		go func(i int) {
			defer fetchWg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			m := active[i]
			if m.Type == "movie" {
				movie, err := getTmdbMovie(ctx, client, token, m.MovieID)
				results[i] = seasonResult{mapping: m, movie: movie, err: err}
				return
			}
			season, err := getTmdbSeason(ctx, client, token, m.ShowID, m.SeasonNumber)
			results[i] = seasonResult{mapping: m, season: season, err: err}
		}(i)
	}
	fetchWg.Wait()

	tmdbMeta := map[string]map[string]any{} // key -> entry
	for _, r := range results {
		if r.err != nil {
			return nil, r.err
		}
		if r.mapping.Type == "movie" {
			tmdbMeta[fmt.Sprintf("movie:%d:1", r.mapping.MovieID)] = r.movie
			continue
		}
		season := r.season
		// verify season_number
		var seasonNum int
		switch v := season["season_number"].(type) {
		case float64:
			seasonNum = int(v)
		case int:
			seasonNum = v
		}
		if seasonNum != r.mapping.SeasonNumber {
			return nil, newResolverError("TMDB_SEASON_MISMATCH", "TMDB returned an unexpected season for the verified mapping.", 502)
		}
		eps, _ := season["episodes"].([]any)
		for _, e := range eps {
			entry, _ := e.(map[string]any)
			if entry == nil {
				continue
			}
			var epNum int
			switch v := entry["episode_number"].(type) {
			case float64:
				epNum = int(v)
			case int:
				epNum = v
			}
			key := fmt.Sprintf("tv:%d:%d:%d", r.mapping.ShowID, r.mapping.SeasonNumber, epNum)
			tmdbMeta[key] = entry
		}
	}
	// continuation groups for open-ended
	type contGroup struct {
		showId            int
		afterSeasonNumber int
		targetNumbers     map[int]bool
	}
	contGroups := map[string]*contGroup{}
	for _, n := range nums {
		m := requested[n]
		if m == nil || m.Type != "tv" || !hasOpenEndedSourceRange(m.Ranges, n) {
			continue
		}
		directKey := fmt.Sprintf("tv:%d:%d:%d", m.ShowID, m.SeasonNumber, *m.TmdbNumber)
		if _, ok := tmdbMeta[directKey]; ok {
			continue
		}
		gk := fmt.Sprintf("%d:%d", m.ShowID, m.SeasonNumber)
		g, ok := contGroups[gk]
		if !ok {
			g = &contGroup{showId: m.ShowID, afterSeasonNumber: m.SeasonNumber, targetNumbers: map[int]bool{}}
			contGroups[gk] = g
		}
		g.targetNumbers[*m.TmdbNumber] = true
	}
	// Continuation groups are independent of each other, fetched through
	// the shared worker pool; within a group, seasons are also fetched
	// concurrently (see below).
	if len(contGroups) > 0 {
		var mu sync.Mutex
		var firstErr error
		var contWg sync.WaitGroup
		for _, g := range contGroups {
			contWg.Add(1)
			go func(g *contGroup) {
				defer contWg.Done()
				show, err := getTmdbShow(ctx, client, token, g.showId)
				if err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					return
				}
				pending := map[int]bool{}
				for k := range g.targetNumbers {
					pending[k] = true
				}
				seasonNums := continuationSeasonNumbers(show, g.afterSeasonNumber)
				// Seasons within a continuation group are independent,
				// fetch them through the shared worker pool instead of one
				// after another. The sequential early-exit saved a few
				// requests but cost seconds on long-running shows; the 24h
				// season cache absorbs the extra fetches. No semaphore is
				// taken at group level, only the inner fetches acquire
				// slots, so nesting can never deadlock the pool.
				seasonResults := make([]map[string]any, len(seasonNums))
				var innerWg sync.WaitGroup
				for si, seasonNum := range seasonNums {
					innerWg.Add(1)
					go func(si, seasonNum int) {
						defer innerWg.Done()
						sem <- struct{}{}
						defer func() { <-sem }()
						season, err := getTmdbSeason(ctx, client, token, g.showId, seasonNum)
						if err != nil {
							return
						}
						seasonResults[si] = season
					}(si, seasonNum)
				}
				innerWg.Wait()
				local := map[string]map[string]any{}
				for _, season := range seasonResults {
					if season == nil {
						continue
					}
					eps, _ := season["episodes"].([]any)
					for _, e := range eps {
						entry, _ := e.(map[string]any)
						if entry == nil {
							continue
						}
						var epNum int
						switch v := entry["episode_number"].(type) {
						case float64:
							epNum = int(v)
						case int:
							epNum = v
						}
						if !pending[epNum] {
							continue
						}
						local[fmt.Sprintf("tv:continuation:%d:%d", g.showId, epNum)] = entry
						delete(pending, epNum)
					}
				}
				mu.Lock()
				for k, v := range local {
					tmdbMeta[k] = v
				}
				mu.Unlock()
			}(g)
		}
		contWg.Wait()
		if firstErr != nil {
			return nil, firstErr
		}
	}
	// Stale-season healing: the 24h season read-cache can predate episodes
	// TMDB has since published (airing shows — a season fetched the hour
	// episode 2 aired carries no episode 3, even after the continuation
	// extension above maps it). Numbers that mapped but found nothing in
	// their season payload trigger ONE cache-bypassing refetch of that
	// season, stored under a short fresh TTL so concurrent and repeat
	// requests reuse it instead of hammering TMDB. A second miss is
	// accepted: TMDB genuinely lacks the episode (or it has not aired).
	staleSeasons := map[string]bool{}
	for _, n := range nums {
		m := requested[n]
		if m == nil || m.Type != "tv" {
			continue
		}
		if _, ok := tmdbMeta[fmt.Sprintf("tv:%d:%d:%d", m.ShowID, m.SeasonNumber, *m.TmdbNumber)]; !ok {
			staleSeasons[fmt.Sprintf("%d:%d", m.ShowID, m.SeasonNumber)] = true
		}
	}
	for key := range staleSeasons {
		var showID, seasonNum int
		if _, err := fmt.Sscanf(key, "%d:%d", &showID, &seasonNum); err != nil {
			continue
		}
		season, err := fetchTmdbSeasonFresh(ctx, client, token, showID, seasonNum)
		if err != nil || season == nil {
			continue
		}
		eps, _ := season["episodes"].([]any)
		for _, e := range eps {
			entry, _ := e.(map[string]any)
			if entry == nil {
				continue
			}
			var epNum int
			switch v := entry["episode_number"].(type) {
			case float64:
				epNum = int(v)
			case int:
				epNum = v
			}
			tmdbMeta[fmt.Sprintf("tv:%d:%d:%d", showID, seasonNum, epNum)] = entry
		}
	}
	// build episodes
	var episodes []*EpisodeMetadata
	for _, n := range nums {
		m := requested[n]
		if m == nil {
			continue
		}
		var meta *EpisodeMetadata
		if m.Type == "movie" {
			meta = toTmdbMovieMetadata(tmdbMeta[fmt.Sprintf("movie:%d:1", m.MovieID)], n, *m.TmdbNumber)
		} else {
			// try direct then continuation
			entry := tmdbMeta[fmt.Sprintf("tv:%d:%d:%d", m.ShowID, m.SeasonNumber, *m.TmdbNumber)]
			if entry == nil {
				entry = tmdbMeta[fmt.Sprintf("tv:continuation:%d:%d", m.ShowID, *m.TmdbNumber)]
			}
			meta = toTmdbEpisodeMetadata(entry, n, *m.TmdbNumber)
		}
		if meta != nil {
			episodes = append(episodes, meta)
		}
	}
	found := map[int]bool{}
	for _, e := range episodes {
		found[e.Number] = true
	}
	var mapped []int
	var missing []int
	for _, n := range nums {
		if requested[n] != nil {
			mapped = append(mapped, n)
		}
		if !found[n] {
			missing = append(missing, n)
		}
	}
	// Build mapping debug
	var segments []map[string]any
	for _, m := range active {
		if m.Type == "movie" {
			segments = append(segments, map[string]any{"type": "movie", "movieId": m.MovieID})
		} else {
			segments = append(segments, map[string]any{"type": "tv", "showId": m.ShowID, "seasonNumber": m.SeasonNumber})
		}
	}
	return &ResolveResult{
		AnilistID:    anilistID,
		Source:       "tmdb",
		CacheSeconds: int(EpisodeTTL.Seconds()),
		Episodes:     episodes,
		Mapped:       mapped,
		Missing:      missing,
		Mapping:      map[string]any{"provider": "anibridge", "segments": segments},
	}, nil
}

// --- Fribb/anime-lists fallback (exhaustive, less verified than AniBridge) ---

var fribbCache struct {
	sync.RWMutex
	entries map[int]fribbEntry
	fetched time.Time
}

type fribbEntry struct {
	AnilistID    int    `json:"anilist_id"`
	MalID        int    `json:"mal_id"`
	Type         string `json:"type"`
	ThemoviedbID struct {
		TV    any   `json:"tv"` // int or null
		Movie []int `json:"movie"`
	} `json:"themoviedb_id"`
	Season struct {
		Tmdb int `json:"tmdb"`
	} `json:"season"`
	EpisodeOffset struct {
		Tmdb int `json:"tmdb"`
	} `json:"episode_offset"`
}

func getFribbMappings(ctx context.Context, client *http.Client, anilistID int) ([]tmdbMapping, error) {
	// Load/cache full list (once per 24h)
	fribbCache.RLock()
	if fribbCache.entries != nil && time.Since(fribbCache.fetched) < 24*time.Hour {
		entries := fribbCache.entries
		fribbCache.RUnlock()
		return fribbToMappings(entries[anilistID]), nil
	}
	fribbCache.RUnlock()

	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
	}
	// Use mini version for speed (same content, no whitespace)
	url := "https://raw.githubusercontent.com/Fribb/anime-lists/master/anime-list-mini.json"
	req, _ := http.NewRequestWithContext(ctx, "GET", url, nil)
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("fribb http %d", resp.StatusCode)
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 20<<20))
	var list []fribbEntry
	if err := json.Unmarshal(body, &list); err != nil {
		return nil, err
	}
	m := make(map[int]fribbEntry, len(list))
	for _, e := range list {
		if e.AnilistID > 0 {
			m[e.AnilistID] = e
		}
	}
	fribbCache.Lock()
	fribbCache.entries = m
	fribbCache.fetched = time.Now()
	fribbCache.Unlock()

	entry, ok := m[anilistID]
	if !ok {
		return nil, fmt.Errorf("fribb: no entry for %d", anilistID)
	}
	return fribbToMappings(entry), nil
}

// AnibridgeMaxEpisode returns the highest episode number in the verified
// AniBridge mapping for an AniList id (0 when unavailable). It reads both
// flat tmdb_show descriptors and nested shapes (anilist->mal->ranges), so
// airing shows with episodes:null can derive their full cour length
// instead of the aired-only nextAiringEpisode count. Cached with the
// mapping itself (MappingTTL), so the later resolve reuses the same fetch.
func AnibridgeMaxEpisode(ctx context.Context, client *http.Client, anilistID int) int {
	payload, err := getMapping(ctx, client, anilistID)
	if err != nil || payload == nil {
		return 0
	}
	maxEp := 0
	scan := func(ranges map[string]string) {
		for k, v := range ranges {
			for _, s := range []string{k, v} {
				if r := parseRange(s); r != nil && r.end != nil && *r.end > maxEp {
					maxEp = *r.end
				}
			}
		}
	}
	data, _ := payload["data"].(map[string]any)
	src, _ := data[fmt.Sprintf("anilist:%d", anilistID)].(map[string]any)
	for _, v := range src {
		if r := toStringMap(v); looksLikeRanges(r) {
			scan(r)
			continue
		}
		if nested, ok := v.(map[string]any); ok {
			for _, nv := range nested {
				if r := toStringMap(nv); looksLikeRanges(r) {
					scan(r)
				}
			}
		}
	}
	return maxEp
}

// extractNestedRanges digs out the first range map under the anilist key,
// handling AniBridge's nested shape (anilist:{id} -> mal:{id} -> ranges).
func extractNestedRanges(payload map[string]any, anilistID int) map[string]string {
	data, _ := payload["data"].(map[string]any)
	src, _ := data[fmt.Sprintf("anilist:%d", anilistID)].(map[string]any)
	for _, v := range src {
		if r := toStringMap(v); looksLikeRanges(r) {
			return r
		}
		// one level deeper: {"mal:63367": {"1-12": "1-12"}}
		if nested, ok := v.(map[string]any); ok {
			for _, nv := range nested {
				if r := toStringMap(nv); looksLikeRanges(r) {
					return r
				}
			}
		}
	}
	return nil
}

func looksLikeRanges(m map[string]string) bool {
	if len(m) == 0 {
		return false
	}
	for k := range m {
		if parseRange(k) != nil {
			return true
		}
	}
	return false
}

// resolveTmdbIDByTitle finds a TMDB id from a human title using
// TMDB's own search API (always reachable; replaces the MAL/Jikan bridge).
// kind is "tv" or "movie" (movie results carry the name in "title", tv
// results in "name").
// Exact name match wins; a lone result is accepted; otherwise the first
// result is taken only when its name contains the query.
func resolveTmdbIDByTitle(ctx context.Context, client *http.Client, token, kind, title string) int {
	title = strings.TrimSpace(title)
	if title == "" || strings.TrimSpace(token) == "" {
		return 0
	}
	key := cacheKey("tmdb-title-search", map[string]any{"kind": kind, "title": strings.ToLower(title)})
	val, err := cached(key, MappingTTL, func() (any, error) {
		u := fmt.Sprintf("%s/search/%s?query=%s&language=en-US&page=1&include_adult=true",
			TMDBAPIBase, kind, url.QueryEscape(title))
		return requestJson(ctx, client, u,
			map[string]string{"Accept": "application/json", "Authorization": "Bearer " + token},
			"TMDB_SEARCH_UNAVAILABLE", "TMDB search is unavailable.")
	})
	if err != nil || val == nil {
		return 0
	}
	payload, _ := val.(map[string]any)
	results, _ := payload["results"].([]any)
	if len(results) == 0 {
		return 0
	}
	want := strings.ToLower(title)
	exact, contains, first := 0, 0, 0
	for i, raw := range results {
		m, _ := raw.(map[string]any)
		name := strings.ToLower(text(m["name"]))
		if name == "" {
			name = strings.ToLower(text(m["title"]))
		}
		idPtr := positiveInteger(m["id"])
		if idPtr == nil || *idPtr <= 0 {
			continue
		}
		id := *idPtr
		if first == 0 {
			first = id
		}
		if name == want {
			exact = id
			break
		}
		if contains == 0 && (strings.Contains(name, want) || strings.Contains(want, name)) {
			contains = id
		}
		_ = i
	}
	if exact > 0 {
		return exact
	}
	if len(results) == 1 {
		return first
	}
	return contains
}

func fribbToMappings(e fribbEntry) []tmdbMapping {
	var out []tmdbMapping
	// TV
	var tvID int
	switch v := e.ThemoviedbID.TV.(type) {
	case float64:
		tvID = int(v)
	case int:
		tvID = v
	case string:
		if n, err := strconv.Atoi(v); err == nil {
			tvID = n
		}
	}
	if tvID > 0 {
		season := e.Season.Tmdb
		if season == 0 {
			season = 1
		}
		offset := e.EpisodeOffset.Tmdb
		// Build range: anilist 1- => tmdb (offset+1)-
		target := "1-"
		if offset > 0 {
			target = fmt.Sprintf("%d-", offset+1)
		}
		ranges := map[string]string{"1-": target}
		out = append(out, tmdbMapping{Type: "tv", ShowID: tvID, SeasonNumber: season, Ranges: ranges})
	}
	// Movies
	for _, mid := range e.ThemoviedbID.Movie {
		if mid > 0 {
			out = append(out, tmdbMapping{Type: "movie", MovieID: mid, Ranges: map[string]string{"1": "1"}})
		}
	}
	return out
}

// InferEpisodeCount derives an episode count from verified mappings when
// AniList is down and AniZip returns an empty episode map (common for hentai,
// e.g. anilist:368 returns episodes:{}). It parses AniBridge source ranges
// like "1-6" -> 6. For open-ended ranges ("1-") it probes TMDB season length
// when a token is available. Returns 0 if nothing can be inferred.
func InferEpisodeCount(ctx context.Context, client *http.Client, token string, anilistID int) int {
	if anilistID <= 0 {
		return 0
	}
	if client == nil {
		client = &http.Client{Timeout: RequestTimeout}
	}
	// 1) AniBridge verified mappings (covers hentai missing from AniZip/Fribb).
	if payload, err := getMapping(ctx, client, anilistID); err == nil {
		if showMappings, _ := extractTmdbShowMappings(payload, anilistID); len(showMappings) > 0 {
			if n := mappingRangeCount(ctx, client, token, showMappings); n > 0 {
				return n
			}
		}
		if movieMappings, _ := extractTmdbMovieMappings(payload, anilistID); len(movieMappings) > 0 {
			if n := mappingRangeCount(ctx, client, token, movieMappings); n > 0 {
				return n
			}
		}
	}
	// 2) Fribb exhaustive fallback.
	if fribb, err := getFribbMappings(ctx, client, anilistID); err == nil && len(fribb) > 0 {
		if n := mappingRangeCount(ctx, client, token, fribb); n > 0 {
			return n
		}
	}
	return 0
}

// mappingRangeCount returns the max closed source-range end across mappings.
// Open-ended source ranges ("1-") fall back to TMDB season probing when a
// token is configured, else they are skipped.
func mappingRangeCount(ctx context.Context, client *http.Client, token string, mappings []tmdbMapping) int {
	maxEnd := 0
	needsProbe := false
	for _, m := range mappings {
		if m.Type == "movie" {
			// Movie mappings are single-episode ("1":"1").
			if maxEnd < 1 {
				maxEnd = 1
			}
			continue
		}
		for srcRangeVal := range m.Ranges {
			r := parseRange(srcRangeVal)
			if r == nil {
				continue
			}
			if r.end != nil {
				if *r.end > maxEnd {
					maxEnd = *r.end
				}
			} else {
				needsProbe = true
			}
		}
	}
	if maxEnd > 0 {
		return maxEnd
	}
	if !needsProbe {
		return 0
	}
	// All ranges open-ended (e.g. Fribb "1-"): probe TMDB season length,
	// adjusted by the target offset ("6-" means anilist 1 = tmdb 6) and
	// including continuation seasons so the count stays exact.
	if strings.TrimSpace(token) == "" {
		return 0
	}
	best := 0
	for _, m := range mappings {
		if m.Type != "tv" {
			continue
		}
		targetStart := openEndedTargetStart(m.Ranges)
		season, err := getTmdbSeason(ctx, client, token, m.ShowID, m.SeasonNumber)
		if err != nil {
			continue
		}
		eps, _ := season["episodes"].([]any)
		total := len(eps) - (targetStart - 1)
		if total < 0 {
			total = 0
		}
		// Add continuation seasons (same-show seasons after this one).
		if show, serr := getTmdbShow(ctx, client, token, m.ShowID); serr == nil {
			for _, sn := range continuationSeasonNumbers(show, m.SeasonNumber) {
				cs, cerr := getTmdbSeason(ctx, client, token, m.ShowID, sn)
				if cerr != nil {
					continue
				}
				if ceps, _ := cs["episodes"].([]any); len(ceps) > 0 {
					total += len(ceps)
				}
			}
		}
		if total > best {
			best = total
		}
		// One successful probe is enough; don't hammer TMDB.
		if best > 0 {
			break
		}
	}
	return best
}

// openEndedTargetStart returns the smallest TMDB target episode number across
// open-ended mappings (e.g. ranges {"1-":"6-"} -> 6). Defaults to 1.
func openEndedTargetStart(ranges map[string]string) int {
	start := 1
	for srcRangeVal, targetRangeVal := range ranges {
		src := parseRange(srcRangeVal)
		if src == nil || src.end != nil {
			continue
		}
		parts := strings.SplitN(strings.TrimSpace(targetRangeVal), "|", 2)
		for _, trStr := range strings.Split(strings.TrimSpace(parts[0]), ",") {
			tr := parseRange(strings.TrimSpace(trStr))
			if tr == nil || tr.end != nil {
				continue
			}
			if tr.start >= 1 && (start == 1 || tr.start < start) {
				start = tr.start
			}
		}
	}
	if start < 1 {
		return 1
	}
	return start
}

// Helper for URL encoding check
func mustParseURL(s string) *url.URL {
	u, _ := url.Parse(s)
	return u
}

var _ = mustParseURL
