package v1

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Aniraku/Aniraku-Backend/internal/api/middleware"

	"github.com/Aniraku/Aniraku-Backend/internal/core"
	"github.com/Aniraku/Aniraku-Backend/internal/netguard"
	"github.com/Aniraku/Aniraku-Backend/internal/streaming"
	"github.com/rs/zerolog"
	"golang.org/x/net/proxy"
	"golang.org/x/net/publicsuffix"
)

func (h *Handlers) Stream(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	var req core.StreamRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.respondError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	if req.AnimeID == 0 || req.Episode == 0 {
		h.respondError(w, http.StatusBadRequest, "animeId and episode are required")
		return
	}

	if req.Lang == "" {
		req.Lang = "sub"
	}
	if req.Quality == "" {
		req.Quality = "auto"
	}

	ctx := r.Context()
	if req.Refresh {
		ctx = streaming.WithRefresh(ctx)
	}
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()

	// AniList-keyed: the frontend sends AniList IDs and the Anikoto resolver
	// maps them directly. MAL IDs are normalized to AniList IDs at the search
	// boundary, never here.
	anilistID := req.AnimeID

	// Find best source for the requested provider/lang only
	result, err := h.stream.GetSourcesForProviderWithSlug(ctx, req.Episode, req.Provider, req.Lang, req.Quality, anilistID, req.Slug)

	if err != nil || result == nil || len(result.Sources) == 0 {
		h.log.Warn().Err(err).Int("animeId", req.AnimeID).Str("lang", req.Lang).Str("provider", req.Provider).Msg("streaming failed")
		if err != nil && (strings.Contains(err.Error(), "no source") || strings.Contains(err.Error(), "not found") ||
			strings.Contains(err.Error(), "no matching show") ||
			strings.Contains(err.Error(), "not available") || strings.Contains(err.Error(), "blocked") ||
			strings.Contains(err.Error(), "unreachable") || strings.Contains(err.Error(), "filtered")) {
			h.respondError(w, http.StatusNotFound, "no streaming source found")
			return
		}
		h.respondError(w, http.StatusBadGateway, "streaming source failed")
		return
	}

	h.notifyEpisode(anilistID, req.Episode)
	proxyStreamResult(r, result, req.Lang)
	h.respondJSON(w, http.StatusOK, h.mintStreamSources(r, result))
}

// proxyStreamResult makes the API response safe for browsers. Providers return
// CDN URLs, but those URLs commonly reject browser CORS requests or require
// headers that only the server-side proxy can supply. Returning them directly
// bypasses /api/v1/proxy entirely, which is why the frontend can report a CDN
// 403 even while proxy requests succeed in the backend logs.
func proxyStreamResult(r *http.Request, result *core.StreamResult, lang string) {
	if result == nil {
		return
	}
	result.Sources = proxySources(r, result.Sources, result.Headers, lang)
}

func proxySources(r *http.Request, sources []core.Source, headers map[string]string, lang string) []core.Source {
	out := make([]core.Source, len(sources))
	copy(out, sources)
	headersJSON, err := json.Marshal(headers)
	if err != nil {
		return out
	}
	headersParam := url.QueryEscape(string(headersJSON))
	proxyBase := requestPublicBaseURL(r)
	// Audio language for dual-audio masters: the proxy strips the wrong
	// AUDIO rendition at rewrite time (see stripAudioRenditions in
	// proxy_audio.go). Attached only to krussdomi/kaa HLS sources:
	// they are the only dual-audio masters in the
	// catalog; every other provider serves single-audio muxed streams
	// where the strip is a guaranteed no-op.
	wantAl := lang == "sub" || lang == "dub"
	for i := range out {
		source := &out[i]
		// Subtitle tracks always ride the proxy. Their CDNs answer
		// 403/404 without the provider's UA/Referer/cookies, and FlixCloud
		// sidecars are additionally hosted on the same datacenter-blocked
		// segment-CDN family as its video segments. Native players do not
		// reliably replay source headers on subtitle requests (the failure
		// that made direct FlixCloud subs unplayable in the app), so the
		// server must fetch them. The proxy also normalizes ASS/SRT/SSA to
		// WebVTT before the player sees them (see subtitle_vtt.go).
		// Deep copy first: out is a shallow copy, so writing through the
		// Subtitles slice would bake this request's proxyBase into the
		// provider's cached result (the bug pinned for source URLs by
		// TestProxySourcesNoCrossRequestPoison).
		if len(source.Subtitles) > 0 {
			subs := make([]core.Subtitle, 0, len(source.Subtitles))
			for _, sub := range source.Subtitles {
				// Bitmap tracks (.sup/.pgs) cannot be normalized to VTT
				// and no target player renders them; omit instead of
				// listing a track that always fails.
				if !playableSubtitle(sub.URL) {
					continue
				}
				sub.URL = wrapSubtitleProxy(proxyBase, sub.URL, headersParam)
				subs = append(subs, sub)
			}
			source.Subtitles = subs
		}
		st := strings.ToLower(source.Type)
		if (st != "hls" && st != "mp4") || source.URL == "" {
			continue
		}
		alParam := ""
		if wantAl && wantsAudioStrip(source.URL) {
			alParam = "&al=" + lang
		}
		source.URL = proxyMediaURL(proxyBase, source.URL, headersParam) + alParam
	}
	// The input slice is never mutated: provider resolve caches share their
	// SourceResult backing arrays across requests, and wrapping in place
	// baked the first request's proxyBase + al into every later response
	// (observed: local 127.0.0.1 links and al=dub served on production sub
	// requests). Callers use the returned copy.
	return out
}

// proxyMediaURL wraps one upstream media URL (video, playlist, subtitle)
// into a backend proxy link in the url= + headers= form the client already
// understands. Already-proxied URLs and anything not absolute http(s) come
// back untouched: re-wrapping a self-proxy URL would make the proxy fetch
// itself (127.0.0.1 → 403 at the allowlist), and a relative URL is not
// fetchable upstream at all.
func proxyMediaURL(proxyBase, rawURL, headersParam string) string {
	if rawURL == "" || strings.Contains(rawURL, "/api/v1/proxy?") ||
		(!strings.HasPrefix(rawURL, "http://") && !strings.HasPrefix(rawURL, "https://")) {
		return rawURL
	}
	return fmt.Sprintf("%s/api/v1/proxy?url=%s&headers=%s", proxyBase, url.QueryEscape(rawURL), headersParam)
}

// withSubtitleHint tags a proxy link minted for a subtitle track so the proxy
// sniffs/normalizes it to WebVTT even when the upstream URL has no subtitle
// extension and answers application/octet-stream (e.g. Miruro sidecars).
func withSubtitleHint(link string) string {
	if !strings.Contains(link, "/api/v1/proxy?") {
		return link
	}
	return link + "&st=1"
}

// wrapSubtitleProxy proxies a raw subtitle URL and tags the new link with the
// subtitle hint. Relative, non-http and already-proxied URLs pass through
// untouched, matching proxyMediaURL.
func wrapSubtitleProxy(proxyBase, rawURL, headersParam string) string {
	wrapped := proxyMediaURL(proxyBase, rawURL, headersParam)
	if wrapped == rawURL {
		return rawURL
	}
	return withSubtitleHint(wrapped)
}

// isKaaHLSSource reports whether an upstream URL is a krussdomi/kaa HLS
// source (hls/bl.krussdomi.com manifests, including animex-Sora's kaamx
// mirrors). Only these carry dual-audio masters, so only these qualify
// for the al=sub/dub audio strip. A false positive is harmless: the
// strip leaves playlists without a matching AUDIO group byte-identical.
func isKaaHLSSource(rawURL string) bool {
	u, err := url.Parse(rawURL)
	if err != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	return strings.Contains(host, "krussdomi") || strings.Contains(host, "kaa")
}

// isFlixcloudSource reports flixcloud HLS masters: every one is dual-audio
// (jpn "Native" + eng "English" EXT-X-MEDIA renditions), so they qualify
// for the al=sub/dub strip exactly like kaa.
func isFlixcloudSource(rawURL string) bool {
	u, err := url.Parse(rawURL)
	if err != nil {
		return false
	}
	return strings.HasSuffix(strings.ToLower(u.Hostname()), "flixcloud.cc")
}

// wantsAudioStrip reports whether this source's master carries dual audio
// the al=sub/dub strip should act on.
func wantsAudioStrip(rawURL string) bool {
	return isKaaHLSSource(rawURL) || isFlixcloudSource(rawURL)
}

// withAudioLang appends al=<lang> to a master URL so the proxy's rewrite
// strips the wrong audio rendition. Used by the k-link mint, whose sealed
// URL is the ONLY thing the proxy sees — without this the strip context is
// lost and sub/dub selections play identical (default jpn) audio.
func withAudioLang(rawURL, lang string) string {
	if lang != "sub" && lang != "dub" {
		return rawURL
	}
	if !wantsAudioStrip(rawURL) {
		return rawURL
	}
	sep := "?"
	if strings.Contains(rawURL, "?") {
		sep = "&"
	}
	return rawURL + sep + "al=" + lang
}

func (h *Handlers) LegacyEpsrc(w http.ResponseWriter, r *http.Request) {
	idStr := r.URL.Query().Get("id")
	epStr := r.URL.Query().Get("ep")
	lang := r.URL.Query().Get("lang")
	if lang == "" {
		lang = "sub"
	}

	if idStr == "" || epStr == "" {
		h.respondError(w, http.StatusBadRequest, "id and ep are required")
		return
	}

	animeID, err := strconv.Atoi(idStr)
	episode, err2 := strconv.Atoi(epStr)
	if err != nil || err2 != nil || animeID <= 0 || episode <= 0 {
		h.respondError(w, http.StatusBadRequest, "invalid id or ep")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 45*time.Second)
	defer cancel()

	// Legacy endpoint: delegate to the streaming manager (anikoto/flixcloud).
	result, err := h.stream.GetSourcesForProvider(ctx, episode, "", lang, "auto", animeID)
	if err != nil || result == nil || len(result.Sources) == 0 {
		h.respondError(w, http.StatusNotFound, "no streaming source found")
		return
	}

	proxyStreamResult(r, result, lang)
	h.respondJSON(w, http.StatusOK, h.mintStreamSources(r, result))
}

func (h *Handlers) GetServers(w http.ResponseWriter, r *http.Request) {
	idStr := r.URL.Query().Get("animeId")
	epStr := r.URL.Query().Get("episode")
	lang := r.URL.Query().Get("lang")
	genresStr := r.URL.Query().Get("genres")

	if idStr == "" || epStr == "" {
		h.respondError(w, http.StatusBadRequest, "animeId and episode are required")
		return
	}
	if lang == "" {
		lang = "sub"
	}

	animeID, err := strconv.Atoi(idStr)
	if err != nil {
		h.respondError(w, http.StatusBadRequest, "invalid animeId")
		return
	}
	episode, err := strconv.Atoi(epStr)
	if err != nil {
		h.respondError(w, http.StatusBadRequest, "invalid episode")
		return
	}

	// Parse genres from comma-separated query param (e.g. "Hentai" or "Action,Comedy").
	var genres []string
	if genresStr != "" {
		for _, g := range strings.Split(genresStr, ",") {
			g = strings.TrimSpace(g)
			if g != "" {
				genres = append(genres, g)
			}
		}
	}

	// The manager bounds lookup, fan-out, and merging to 15 seconds. Keep a
	// small handler margin for URL wrapping and JSON encoding.
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	if r.URL.Query().Get("refresh") == "1" || r.URL.Query().Get("refresh") == "true" {
		ctx = streaming.WithRefresh(ctx)
	}
	// AniList-keyed; IDs are normalized at the search boundary.
	anilistID := animeID

	servers := h.stream.FindAllServers(ctx, anilistID, episode, lang, genres)
	for i := range servers {
		servers[i].Sources = proxySources(r, servers[i].Sources, servers[i].Headers, lang)
	}
	if servers == nil {
		servers = []core.Server{}
	}
	if hasSources(servers) {
		h.notifyEpisode(anilistID, episode)
	}
	h.respondJSON(w, http.StatusOK, h.mintSourcesForClient(r, servers))
}

// blockedProxyPorts are well-known non-HTTP service ports the media proxy
// refuses to dial. Everything else is allowed: CDNs legitimately serve video
// on other ports (observed: a1.mp4upload.com:183). The authoritative SSRF
// boundary stays in the dialer's resolved-IP control hook; the port list
// only stops accidental fetches of SSH/database/mail daemons.
var blockedProxyPorts = map[string]bool{
	"21": true, "22": true, "23": true, "25": true, "53": true,
	"110": true, "143": true, "389": true, "445": true, "465": true, "587": true,
	"993": true, "995": true, "1433": true, "1521": true, "2049": true,
	"2375": true, "3306": true, "3389": true, "5432": true, "5900": true,
	"6379": true, "9200": true, "11211": true, "27017": true,
}

// isSubtitleURL matches subtitle track URLs (extensions and known caption
// endpoints) so the proxy can label them parseable instead of downloadable.
func isSubtitleURL(pathLower string) bool {
	for _, m := range []string{".vtt", ".srt", "/captions", "/subtitle", "/subs/"} {
		if strings.Contains(pathLower, m) {
			return true
		}
	}
	return false
}

// mintSourcesForClient swaps every source URL (and the server's header set)
// for an opaque /proxy?k= link when PROXY_LINK_KEY is configured. The raw
// provider URLs and the scraper-session cookies/headers never reach the
// client: they are sealed inside the token, and the visible "headers"
// fields are dropped. Without the key the responses pass through unchanged
// (legacy raw-URL behavior, app compatibility).
func (h *Handlers) mintSourcesForClient(r *http.Request, servers []core.Server) []core.Server {
	// Learn every host in the response FIRST — sealed or not, these are
	// provider-resolved playback targets and the proxy gate must accept
	// them even when the upstream rotated to an unlisted CDN (subtitle
	// hosts rotate too and the source learner only sees stream URLs).
	for _, srv := range servers {
		for _, src := range srv.Sources {
			if u, err := url.Parse(src.URL); err == nil {
				LearnHostFromPlaylist(u.Hostname())
			}
			for _, sub := range src.Subtitles {
				if u, err := url.Parse(sub.URL); err == nil {
					LearnHostFromPlaylist(u.Hostname())
				}
			}
		}
	}
	if len(proxyLinkKeyBytes) != 32 {
		return servers
	}
	out := make([]core.Server, 0, len(servers))
	for _, srv := range servers {
		srcs := make([]core.Source, 0, len(srv.Sources))
		keepHeaders := false
		for _, src := range srv.Sources {
			if src.URL == "" {
				continue
			}
			// Native app + FlixCloud: keep the server's Referer/UA
			// visible so the app can replay them on the direct video
			// segments the playlist rewrite leaves absolute. Subtitles
			// are still sealed/proxied below. Decided before src.URL
			// is sealed.
			keepHeaders = keepHeaders || keepDirectHeaders(r, srv.Provider, src.URL)
			if link, err := mintProxyLink(src.URL, srv.Headers); err == nil {
				src.URL = link
			}
			// Subtitle tracks always get their own opaque link. A raw
			// URL here would bypass the proxy and lose the sealed
			// UA/Referer the CDN requires (and the VTT normalization).
			// Deep copy: src shares the Subtitles backing array with
			// the cached server result.
			if len(src.Subtitles) > 0 {
				subs := make([]core.Subtitle, 0, len(src.Subtitles))
				for _, sub := range src.Subtitles {
					if !playableSubtitle(sub.URL) {
						continue
					}
					if link, err := mintProxyLink(sub.URL, srv.Headers); err == nil {
						sub.URL = withSubtitleHint(link)
					}
					subs = append(subs, sub)
				}
				src.Subtitles = subs
			}
			srcs = append(srcs, src)
		}
		if len(srcs) == 0 {
			continue
		}
		srv.Sources = srcs
		if !keepHeaders {
			srv.Headers = nil // scraper-session headers are sealed in the links
		}
		out = append(out, srv)
	}
	return out
}

// mintStreamSources seals a StreamResult's sources the same way.
func (h *Handlers) mintStreamSources(r *http.Request, result *core.StreamResult) *core.StreamResult {
	// Same first-learn as mintSourcesForClient: vouch every provider
	// handout (sources + subtitles) before any seal decision.
	if result != nil {
		for _, src := range result.Sources {
			if u, err := url.Parse(src.URL); err == nil {
				LearnHostFromPlaylist(u.Hostname())
			}
			for _, sub := range src.Subtitles {
				if u, err := url.Parse(sub.URL); err == nil {
					LearnHostFromPlaylist(u.Hostname())
				}
			}
		}
	}
	if len(proxyLinkKeyBytes) != 32 || result == nil {
		return result
	}
	srcs := make([]core.Source, 0, len(result.Sources))
	keepHeaders := false
	for _, src := range result.Sources {
		if src.URL == "" {
			continue
		}
		// Native app + FlixCloud: keep headers visible for the direct
		// video segments (see keepDirectHeaders). Subtitles stay
		// sealed/proxied and are normalized to WebVTT server-side.
		keepHeaders = keepHeaders || keepDirectHeaders(r, "", src.URL)
		if link, err := mintProxyLink(src.URL, result.Headers); err == nil {
			src.URL = link
		}
		if len(src.Subtitles) > 0 {
			subs := make([]core.Subtitle, 0, len(src.Subtitles))
			for _, sub := range src.Subtitles {
				if !playableSubtitle(sub.URL) {
					continue
				}
				if link, err := mintProxyLink(sub.URL, result.Headers); err == nil {
					sub.URL = withSubtitleHint(link)
				}
				subs = append(subs, sub)
			}
			src.Subtitles = subs
		}
		srcs = append(srcs, src)
	}
	if len(srcs) > 0 {
		result.Sources = srcs
		if !keepHeaders {
			result.Headers = nil // sealed in the links
		}
	}
	return result
}

func (h *Handlers) Proxy(w http.ResponseWriter, r *http.Request) { // Default: nothing here is stored. Cacheable branches below (playlists,
	// segments, subtitles, keys) overwrite this with explicit public
	// directives; errors and rejections keep no-store. Only allowlisted
	// origins are echoed, reflecting an arbitrary Origin would let any
	// website read what the proxy fetches. Unknown/absent origins get '*':
	// media here is public (allowlisted CDNs only) and no proxy request is
	// made with credentials, so '*' never breaks playback.
	w.Header().Set("Cache-Control", "no-store, private")
	origin := r.Header.Get("Origin")
	switch {
	case middleware.IsAllowedOrigin(origin):
		w.Header().Set("Access-Control-Allow-Origin", origin)
	default:
		// Absent or unknown origin: media here is public (allowlisted CDNs
		// only) and the proxy is never called with credentials, so '*' is
		// safe and keeps playback working from any origin without letting
		// untrusted sites read credentialed responses.
		w.Header().Set("Access-Control-Allow-Origin", "*")
	}

	// Opaque-link route (PROXY_LINK_KEY): the client holds /proxy?k=<token>
	// instead of raw provider URLs + scraper cookies. Resolves server-side
	// into the raw URL + sealed headers, then flows through the normal
	// path below. Legacy ?url= + headers= keep working (app compatibility).
	if kToken := r.URL.Query().Get("k"); kToken != "" {
		rawURL, sealedHeaders, err := resolveProxyLink(kToken)
		if err != nil {
			h.respondError(w, http.StatusNotFound, "expired or invalid media link")
			return
		}
		// Self-minted token: vouch the host even when the static allowlist
		// never saw it (e.g. minted by a previous process whose learned
		// file was lost, or a legacy client replaying an old k-link).
		// Same trust tier as the mint-time learn — the token only exists
		// because one of our providers resolved this URL for playback.
		if pu, perr := url.Parse(rawURL); perr == nil {
			LearnHostFromPlaylist(pu.Hostname())
		}
		h.log.Debug().Str("kroute_resolved", rawURL).Msg("proxy: opaque link resolved")
		q := r.URL.Query()
		q.Del("k")
		q.Set("url", rawURL)
		// Promote the audio-strip context: the mint seals al= INSIDE the
		// master URL (withAudioLang at mint time), but the rewrite reads it
		// from the REQUEST query — without promotion a sealed al never
		// reaches stripAudioRenditions and sub/dub play identical audio.
		if sealedURL, sErr := url.Parse(rawURL); sErr == nil {
			if alv := sealedURL.Query().Get("al"); alv != "" && q.Get("al") == "" {
				q.Set("al", alv)
			}
		}
		if len(sealedHeaders) > 0 {
			if hj, jerr := json.Marshal(sealedHeaders); jerr == nil {
				q.Set("headers", string(hj))
			}
		}
		r.URL.RawQuery = q.Encode()
	}

	targetURL := r.URL.Query().Get("url")
	if targetURL == "" {
		h.respondError(w, http.StatusBadRequest, "url parameter required")
		return
	}

	decodedURL, err := url.QueryUnescape(targetURL)
	if err != nil {
		decodedURL = targetURL
	}
	// Drop the cache-busting nonce (see rewriteHLSPlaylist) so the upstream
	// CDN never sees it.
	decodedURL = stripProxyNonce(decodedURL)

	// SSRF guard: cheap fast-fail on obviously bad hostnames. The dialer
	// Control hook (ssrfGuardControl) remains the authoritative boundary for
	// resolved-IP checks covering DNS rebinding, redirects, and alt encodings.
	parsed, err := url.Parse(decodedURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		h.respondError(w, http.StatusBadRequest, "invalid URL scheme")
		return
	}
	if port := parsed.Port(); port != "" && blockedProxyPorts[port] {
		h.respondError(w, http.StatusForbidden, "proxy target port not allowed")
		return
	}
	if host := strings.ToLower(parsed.Hostname()); isNuisanceProxyHost(host) {
		h.log.Warn().Str("proxy_host", host).Msg("proxy nuisance-ad host blocked")
		h.respondError(w, http.StatusForbidden, "proxy target blocked")
		return
	} else if validateProxyTarget(host) != nil {
		h.respondError(w, http.StatusForbidden, "proxy target not allowed")
		return
	} else if !isAllowedProxyHost(host) {
		// The dialer SSRF guard keeps private targets out; the CDN suffix
		// allowlist keeps the proxy from being a general public relay.
		h.log.Warn().Str("proxy_host", host).Msg("proxy host not on CDN allowlist")
		h.respondError(w, http.StatusForbidden, "proxy target not allowed")
		return
	}

	// Create request with proper headers
	req, err := http.NewRequestWithContext(r.Context(), "GET", decodedURL, nil)
	if err != nil {
		h.respondError(w, http.StatusBadRequest, "invalid URL")
		return
	}

	// Set headers from query param
	headersJSON := r.URL.Query().Get("headers")
	applyProxyQueryHeaders(req, headersJSON)

	// Audio language (set by proxySources from the request's lang): dual-
	// audio masters get the wrong AUDIO rendition stripped during the HLS
	// rewrite so sub/dub can never play each other's track (see
	// stripAudioRenditions). Anything other than sub/dub disables the strip.
	al := r.URL.Query().Get("al")
	if al != "sub" && al != "dub" {
		al = ""
	}

	// Short-lived VOD playlist cache (see streaming.vod_cache.go). The
	// collector's segment probe fetched this exact upstream body seconds
	// before the player asked for it, and the browser's prewarm fires HEADs
	// that would each cost another full upstream round-trip, burst traffic
	// that trips relay rate limits (krussdomi 429s the first playback
	// attempt otherwise, which the frontend reports as "blocked"). Stored
	// bytes are always RAW upstream content; the rewrite runs per request so
	// proxyBase, the al strip and the rn nonce are never shared across hits.
	// Reached only after the SSRF/allowlist gates above, so the cache can
	// never answer a request the proxy would not have fetched itself.
	cachedBody, vok := streaming.VODCacheGet(decodedURL)
	if vok && isFlixcloudSource(decodedURL) {
		// Token-bound: the master URL carries a single-use IP-bound JWT and
		// every body is wrapped in a key generation that rotates per page
		// render, so a stored copy can outlive its token or arrive wrapped
		// with a key this page no longer yields. Go upstream every time.
		vok = false
	}
	if vok {
		// Defensive: cache entries written by paths that stored raw could
		// still carry the flixcloud base64(XOR) wrapper; the decode is
		// idempotent for plaintext, so apply it unconditionally here.
		cachedBody = streaming.DecodeFlixcloudPlaylistForURL(decodedURL, cachedBody)
		if strings.Contains(strings.ToLower(parsed.Hostname()), "flixcloud.cc") &&
			!looksLikeM3u8Bytes(cachedBody) && len(cachedBody) > 32 {
			// The cached entry itself is undecodable (wrapped in a key
			// generation the key set does not cover) — drop it and fall
			// through to a fresh fetch, whose flixcloud branch carries the
			// bust+refresh retry. Serving this entry raw would feed the
			// player base64 noise forever.
			streaming.VODCacheDrop(decodedURL)
		} else {
			if r.Method == http.MethodHead {
				// No Content-Length: the GET representation is the REWRITTEN
				// playlist whose length differs from these raw bytes,
				// reporting the raw length lies to download managers.
				w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
				w.WriteHeader(http.StatusOK)
				return
			}
			h.serveRewrittenPlaylist(w, r, cachedBody, decodedURL, headersJSON, al, http.StatusOK)
			return
		}
	}

	// AnimeX CDN proxy: decode the /uwu/ token to extract the Referer header	// AnimeX CDN proxy: decode the /uwu/ token to extract the Referer header
	// that the CDN requires. The token format is base64url(xor(url\0referer\0ua, key)).
	if strings.Contains(decodedURL, "cdnx.aniwatchtv.site/uwu/") {
		_, ref, ua := streaming.DecodeAnimeXProxyURL(decodedURL)
		if ref != "" {
			req.Header.Set("Referer", ref)
		}
		if ua != "" && req.Header.Get("User-Agent") == "" {
			req.Header.Set("User-Agent", ua)
		}
		if req.Header.Get("User-Agent") == "" {
			req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36")
		}
	}

	// FlixCloud: segments (vault-N.vividcdn.top etc.) answer 403 to
	// headerless fetches, and the sealed Referer from the k-token already
	// rides on every rewritten child URI, so nothing extra is set here. The
	// m3u8 bodies on the fetch hosts are additionally wrapped in
	// base64(XOR(_, pk)); that decode happens right before classification.
	// Direct masters DO carry an IP-bound JWT in their token= query (6h
	// window, client_ip claim); the resolve cache is bounded by its exp and
	// proxy links are capped to it in mintProxyLink, so a cached link can
	// never outlive the token it wraps.

	// Forward the client's Range header for media/segment requests so the
	// video element can seek through the proxy. Without it every seek turns
	// into a fresh full-body download and playback restarts from the start.
	// Playlists and keys are excluded, their paths need full bodies (HLS
	// rewrite / key cache), and neither hls.js nor native HLS ranges them.
	// Subtitle tracks (tagged st=1 at mint time) are read whole for VTT
	// conversion even when their URL carries no subtitle extension.
	subtitleHint := r.URL.Query().Get("st") == "1"
	if rng := r.Header.Get("Range"); rng != "" {
		p := strings.ToLower(parsed.Path)
		// Subtitles are small and must be read whole for VTT conversion;
		// never forward a Range for them.
		if !subtitleHint && !strings.HasSuffix(p, ".m3u8") && !strings.HasSuffix(p, ".m3u") &&
			!strings.HasSuffix(p, ".key") && !isSubtitleURL(p) && subtitleContentKind(p, "") == "" {
			req.Header.Set("Range", rng)
		}
	}

	// Cache key responses, hls.js makes one request per unique KEY URI
	// (we append &sn=N to each per-segment KEY tag). The backend strips sn
	// from the upstream URL, so every request fetches the same CDN key URL.
	cacheKeyURL := decodedURL
	if idx := strings.IndexByte(decodedURL, '?'); idx >= 0 {
		baseQ, _ := url.ParseQuery(decodedURL[idx+1:])
		for _, skip := range []string{"sn", "iv", "t"} {
			baseQ.Del(skip)
		}
		if clean := baseQ.Encode(); clean != "" {
			cacheKeyURL = decodedURL[:idx+1] + clean
		} else {
			cacheKeyURL = decodedURL[:idx]
		}
	}
	isKey := strings.HasSuffix(strings.ToLower(parsed.Path), ".key")

	if isKey && !isFlixcloudSource(decodedURL) {
		if cached, ok := h.keyCache.Load(cacheKeyURL); ok {
			if entry, ok := cached.(keyCacheEntry); ok && time.Since(entry.fetchedAt) < 5*time.Minute {
				w.Header().Set("Content-Type", "application/octet-stream")
				cacheableMediaHeaders(w, "public, max-age=300")
				w.WriteHeader(http.StatusOK)
				w.Write(entry.data)
				return
			}
			h.keyCache.Delete(cacheKeyURL)
		}
	}

	// Emergency fill limiter (added after the OOM wedges): every
	// cache miss downstream of here holds an upstream connection for the
	// whole paced copy, so fills must be capped or an evening spike pushes
	// the 836 MB box into swap thrash. Taken AFTER all local gates (SSRF,
	// allowlist, VOD/key cache hits) so garbage URLs and cache hits never
	// consume slots, and held across the single retry below so a retry
	// cannot double-dial past the cap.
	released, limiterOK := proxyFills.acquire(r.Context())
	if !limiterOK {
		w.Header().Set("Retry-After", "3")
		h.log.Warn().Str("proxy_host", parsed.Hostname()).Msg("proxy fill limiter shed upstream fetch")
		h.respondError(w, http.StatusServiceUnavailable, "proxy busy, retry shortly")
		return
	}
	defer released()

	// Relay CDNs rate-limit bursts with 429 (krussdomi answers "slow down"
	// mid-first-playback). One quiet retry after a short pause turns that
	// blip into a success instead of a failed playback start; anything
	// still limited after the retry fails fast through the rejection below.
	// The same one-shot applies to a 403: Cloudflare challenges this egress
	// intermittently (measured: the same URL, same headers, a 200 one
	// moment and a "Just a moment" interstitial 403 the next), and without
	// the retry a single challenged segment mid-episode killed playback.
	pathLower := strings.ToLower(parsed.Path)
	resp, err := h.doRequest(req, parsed.Scheme == "https")
	if err == nil {
		resp, req, err = h.followMediaRedirect(r.Context(), req, resp)
		if err == nil && req.URL != nil {
			if final := req.URL.String(); final != decodedURL {
				decodedURL = final
				parsed = req.URL
				pathLower = strings.ToLower(parsed.Path)
			}
		}
	}
	if err == nil && r.Method == http.MethodGet {
		// One 600ms retry for bot-wall 403s and gateway blips; two
		// Retry-After-aware retries for 429s (segment CDNs rate-limit
		// bursts and a short quiet pause turns the blip into a 200).
		for attempt := 0; attempt < 2; attempt++ {
			status := resp.StatusCode
			retry := status == http.StatusForbidden || status == http.StatusTooManyRequests || status >= 500
			if !retry {
				break
			}
			delay := 600 * time.Millisecond
			if status == http.StatusTooManyRequests {
				delay = retryAfterDelay(resp)
			}
			resp.Body.Close()
			select {
			case <-r.Context().Done():
				resp, err = nil, r.Context().Err()
			case <-time.After(delay):
				resp, err = h.doRequest(req.Clone(r.Context()), parsed.Scheme == "https")
				if err == nil {
					resp, req, err = h.followMediaRedirect(r.Context(), req, resp)
					if err == nil && req.URL != nil {
						if final := req.URL.String(); final != decodedURL {
							decodedURL = final
							parsed = req.URL
							pathLower = strings.ToLower(parsed.Path)
						}
					}
				}
			}
			if err != nil {
				break
			}
			if status != http.StatusTooManyRequests {
				break
			}
		}
	}
	if err != nil {
		errStr := err.Error()
		h.log.Warn().Err(err).Str("proxy_url", decodedURL).Msg("proxy upstream connection failed")
		if strings.Contains(errStr, "connection refused") ||
			strings.Contains(errStr, "no route to host") ||
			strings.Contains(errStr, "i/o timeout") {
			h.respondError(w, http.StatusBadGateway, "CDN_BLOCKED: upstream refused connection - CDN blocks datacenter IPs")
			return
		}
		h.respondError(w, http.StatusBadGateway, "upstream request failed")
		return
	}

	// FlixCloud master token rejected (the JWT is IP-bound and the server's
	// egress can rotate): transparently re-resolve the embed and fetch the
	// fresh master. The player keeps the same k-link and never sees a 403.
	// Child playlists/segments carry no token, so the in-flight session
	// continues on the new master's children.
	if resp.StatusCode == http.StatusForbidden && isFlixcloudSource(decodedURL) &&
		strings.HasSuffix(pathLower, "master.m3u8") {
		if fresh, ok := streaming.FlixcloudReresolveMaster(r.Context(), decodedURL); ok {
			if al := r.URL.Query().Get("al"); al != "" {
				if fu, aerr := url.Parse(fresh); aerr == nil && fu.Query().Get("al") == "" {
					fresh = withAudioLang(fresh, al)
				}
			}
			req2 := req.Clone(r.Context())
			req2.URL, _ = url.Parse(fresh)
			req2.Host = ""
			if resp2, err2 := h.doRequest(req2, parsed.Scheme == "https"); err2 == nil && resp2.StatusCode == http.StatusOK {
				io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
				resp.Body.Close()
				resp = resp2
				decodedURL = fresh
				parsed, _ = url.Parse(fresh)
				pathLower = strings.ToLower(parsed.Path)
				h.log.Info().Str("proxy_url", decodedURL).Msg("flixcloud: transparent master re-resolve succeeded")
			} else {
				if err2 == nil {
					resp2.Body.Close()
				}
				// The aliased/fresh master died too: drop the alias so the
				// next attempt performs a real re-resolve.
				streaming.FlixcloudInvalidateMasterAlias(decodedURL)
			}
		}
	}
	defer resp.Body.Close()

	// ponytail: debug, log upstream status for proxy issues
	h.log.Debug().Str("proxy_url", decodedURL).Int("upstream_status", resp.StatusCode).Msg("proxy upstream response")

	// The media proxy is not a navigation relay. A 3xx response can direct a
	// native embedded session to an unreviewed interstitial or popup landing
	// page; refuse it instead of passing its Location header to the client.
	if proxyRedirectBlocked(resp.StatusCode) {
		h.log.Warn().Str("proxy_url", decodedURL).Int("upstream_status", resp.StatusCode).Msg("proxy upstream redirect blocked")
		h.respondError(w, http.StatusBadGateway, "upstream media redirect blocked")
		return
	}

	if resp.StatusCode == 403 || resp.StatusCode == 502 || resp.StatusCode == 503 || resp.StatusCode == http.StatusTooManyRequests {
		errStr := fmt.Sprintf("upstream returned %d", resp.StatusCode)
		h.log.Warn().Str("proxy_url", decodedURL).Int("upstream_status", resp.StatusCode).Msg("proxy upstream rejected")
		if resp.StatusCode == http.StatusTooManyRequests {
			// Never forward a 429 body: it is rate-limit error text, and the
			// playlist rewrite would mangle it into a fake URL that hls.js
			// fails on with a confusing parse error instead of a clean retry.
			h.respondError(w, http.StatusBadGateway, "CDN_BLOCKED: upstream rate limited (HTTP 429)")
			return
		}
		if resp.StatusCode == 502 || resp.StatusCode == 403 {
			h.respondError(w, http.StatusBadGateway, "CDN_BLOCKED: upstream rejected (HTTP "+strconv.Itoa(resp.StatusCode)+")")
			return
		}
		h.respondError(w, http.StatusBadGateway, errStr)
		return
	}

	// Learning happens where a trusted playlist names its media hosts
	// (rewriteHLSPlaylist), not here. Recording the host at this point could
	// never learn anything: this code is only reachable once the allowlist
	// gate above has already passed.

	if isKey && !isFlixcloudSource(decodedURL) && resp.StatusCode == http.StatusOK {
		// Emergency memory guard: the key read is capped so a
		// misrouted or hostile .key URL cannot be slurped into RAM in
		// full. Real keys are 16 bytes; anything at or beyond the cap
		// falls through to the generic streaming path WITHOUT caching.
		body, _ := io.ReadAll(io.LimitReader(resp.Body, keyCacheMaxRead))
		if len(body) < keyCacheMaxRead {
			resp.Body.Close()
			resp.Body = io.NopCloser(bytes.NewReader(body))
			h.keyCache.Store(cacheKeyURL, keyCacheEntry{data: body, fetchedAt: time.Now()})

			w.Header().Set("Content-Type", "application/octet-stream")
			cacheableMediaHeaders(w, "public, max-age=300")
			w.WriteHeader(http.StatusOK)
			w.Write(body)
			return
		}
		resp.Body = streamKeepCloser(bytes.NewReader(body), resp.Body)
	}

	// Check if this is an HLS playlist, use parsed path, not raw URL (query
	// params break HasSuffix). pathLower is computed once before the dial.
	// The RawQuery check covers query-suffixed masters (/cdn/<hash>?t.m3u8);
	// the body sniff below covers extension-less legs served with a cloaked
	// content type (echovideo serves everything as image/jpeg).
	contentType := resp.Header.Get("Content-Type")
	isHLS := strings.Contains(contentType, "mpegurl") || strings.Contains(contentType, "m3u8") ||
		strings.HasSuffix(pathLower, ".m3u8") || strings.HasSuffix(pathLower, ".m3u") ||
		strings.Contains(strings.ToLower(parsed.RawQuery), "m3u8")

	if isHLS {
		// Emergency memory guard: this read used to consume
		// the ENTIRE upstream body. A huge mislabeled body behind a
		// playlist-looking URL hit RAM in full, on the 836 MB box, three
		// of those are an OOM. Playlists are tens of KiB (the VOD cache
		// itself refuses bodies over vodCacheMaxBody = 256 KiB), so read
		// at most hlsMaxRead and route any remainder through a joined
		// reader when classification says media instead of playlist.
		body, err := io.ReadAll(io.LimitReader(resp.Body, hlsMaxRead))
		if err != nil {
			h.respondError(w, http.StatusBadGateway, "failed to read HLS playlist")
			return
		}
		// FlixCloud wraps every m3u8 body in base64(XOR(plaintext, pk)) where
		// pk is minted per embed-page render. Unwrap BEFORE classification —
		// the wrapped body is base64 text, not #EXTM3U, and would be rejected
		// as garbage. The URL-aware decoder uses the key bound to this URL's
		// family, then the candidate set, then recovers the key from the
		// playlist's known opening, so a generation this process never
		// resolved still decodes. Plaintext bodies pass through unchanged.
		if strings.HasSuffix(strings.ToLower(parsed.Hostname()), "flixcloud.cc") {
			body = streaming.DecodeFlixcloudPlaylistForURL(decodedURL, body)
			if !looksLikeM3u8Bytes(body) && len(body) > 32 {
				// Every known key failed on THESE bytes: Cloudflare's edge
				// serves mixed key-generations of the encrypted playlist
				// (older cache nodes hold copies wrapped by a previous
				// flixcloud build). Bust the CDN cache, refetch once, refresh
				// the key set from a live page, and decode again.
				busted := decodedURL
				if idx := strings.IndexByte(busted, '?'); idx >= 0 {
					busted += "&fcb=" + strconv.FormatInt(time.Now().UnixNano(), 36)
				} else {
					busted += "?fcb=" + strconv.FormatInt(time.Now().UnixNano(), 36)
				}
				req2 := req.Clone(r.Context())
				req2.URL, _ = url.Parse(busted)
				streaming.FlixcloudRefreshKeys(r.Context())
				if resp2, err2 := h.doRequest(req2, parsed.Scheme == "https"); err2 == nil {
					body2, err2 := io.ReadAll(io.LimitReader(resp2.Body, hlsMaxRead))
					resp2.Body.Close()
					if err2 == nil {
						body2 = streaming.DecodeFlixcloudPlaylistForURL(decodedURL, body2)
						if looksLikeM3u8Bytes(body2) {
							body = body2
							logUnwrappedFlixcloud(h, busted, "refetch-ok", body)
						} else {
							logUnwrappedFlixcloud(h, busted, "refetch-still-wrapped", body2)
						}
					}
				}
			}
			logUnwrappedFlixcloud(h, decodedURL, "fresh", body)
		}
		switch classifyPlaylistResponse(resp.StatusCode, resp.Header.Get("Content-Range"), body) {
		case playlistReject:
			// Upstream error text or a TRUNCATED playlist, running either
			// through the rewrite would mangle it into a fake URL and hls.js
			// would die on a confusing parse error. Answer with a clean
			// upstream-rejection error instead.
			h.log.Warn().Str("proxy_url", decodedURL).Int("upstream_status", resp.StatusCode).Msg("playlist upstream rejected")
			h.respondError(w, http.StatusBadGateway, "upstream returned "+strconv.Itoa(resp.StatusCode))
			return
		case playlistMedia:
			// The hint misfired (a media file whose token happens to contain
			// "m3u8"), or a ranged media body behind a playlist-looking URL:
			// never run binary through the playlist mangler. Re-attach BOTH
			// the capped head and the uncapped remainder and stream them
			// opaque below (the normal 206 passthrough echoes Content-Range
			// so seeking still works).
			resp.Body = streamKeepCloser(bytes.NewReader(body), resp.Body)
		case playlistServe:
			// The capped read cannot distinguish "exactly hlsMaxRead bytes"
			// from a playlist that continues past the cap. Serving the
			// former is fine; rewriting from a TRUNCATED playlist would
			// emit fake child URLs, so refuse it with a clean 502 instead.
			// Playlists are tens of KiB; this fires only on pathological
			// upstreams and costs nothing in the normal path.
			if len(body) >= hlsMaxRead {
				h.log.Warn().Str("proxy_url", decodedURL).Int("playlist_bytes", len(body)).Msg("playlist exceeds proxy read cap")
				h.respondError(w, http.StatusBadGateway, "upstream playlist too large")
				return
			}
			// Keep the RAW pre-rewrite body for the short VOD window: the next
			// request for this URL (any lang, any proxyBase) rewrites it fresh.
			if !isFlixcloudSource(decodedURL) {
				streaming.VODCacheSet(decodedURL, body)
			}
			h.serveRewrittenPlaylist(w, r, body, decodedURL, headersJSON, al, http.StatusOK)
			return
		}
	}
	// Extension-less playlist legs (echovideo variant/media URLs are bare
	// /cdn/<hash>, cloaked as image/jpeg): no hint fires, so sniff the
	// first bytes. Serving a playlist raw leaves its relative child URIs
	// pointing at our own domain and playback blacks out, exactly the
	// failure this guards.
	if !isHLS && resp.StatusCode == http.StatusOK {
		if peek, perr := io.ReadAll(io.LimitReader(resp.Body, 1024)); perr == nil {
			if isPlaylistBody(peek) {
				if rest, rerr := io.ReadAll(io.LimitReader(resp.Body, 1<<20)); rerr == nil {
					body := append(peek, rest...)
					if !isFlixcloudSource(decodedURL) {
						streaming.VODCacheSet(decodedURL, body)
					}
					h.serveRewrittenPlaylist(w, r, body, decodedURL, headersJSON, al, resp.StatusCode)
					return
				}
			}
			resp.Body = io.NopCloser(io.MultiReader(bytes.NewReader(peek), resp.Body))
		}
	}
	// Stream non-HLS content directly through the proxy.
	// Force correct Content-Type for TS segments, CDN lies with "image/jpeg"
	// to bypass Cloudflare media blocking.
	ct := resp.Header.Get("Content-Type")
	if ct == "" {
		ct = "application/octet-stream"
	}
	if isTSContentPath(pathLower, req) {
		ct = "video/mp2t"
	}
	if strings.HasSuffix(pathLower, ".key") {
		ct = "application/octet-stream"
	}
	// Subtitle tracks served as downloadable blobs (moe /captions answers
	// application/octet-stream): players need text/vtt to parse cues and
	// otherwise download the file. Image-based PGS/SUP subtitles stay
	// binary; they cannot be converted to text.
	if (subtitleHint || isSubtitleURL(pathLower)) && !isImageSubtitlePath(pathLower) &&
		(ct == "" || ct == "application/octet-stream" || ct == "application/binary") {
		ct = "text/vtt; charset=utf-8"
	}

	// Normalize text subtitles to WebVTT. FlixCloud sidecars are mostly
	// ASS/SSA (styled) and some SRT; the Android player and most web
	// players render those inconsistently or not at all. Converting here
	// also means the app never has to replay the CDN Referer/UA itself.
	if resp.StatusCode == http.StatusOK && !isImageSubtitlePath(pathLower) {
		kind := subtitleContentKind(pathLower, ct)
		sniff := kind == "" && (subtitleHint || isSubtitleURL(pathLower))
		if kind != "" || sniff {
			body, rerr := io.ReadAll(io.LimitReader(resp.Body, subtitleMaxRead+1))
			if rerr == nil && len(body) <= subtitleMaxRead {
				if sniff {
					kind = sniffSubtitleKind(body)
				}
				if converted, ok := subtitleToVTT(body, kind); ok {
					resp.Body.Close()
					cacheableMediaHeaders(w, "public, max-age=86400")
					w.Header().Set("Content-Type", "text/vtt; charset=utf-8")
					w.Header().Set("Content-Length", strconv.Itoa(len(converted)))
					w.WriteHeader(http.StatusOK)
					w.Write(converted)
					return
				}
			}
			// Not convertible (or too large): restore the consumed prefix
			// and fall through to the normal streaming path.
			resp.Body = io.NopCloser(io.MultiReader(bytes.NewReader(body), resp.Body))
		}
	}

	// Partial-content responses (206) from a forwarded Range: pass through
	// Content-Range and advertise Accept-Ranges so the video element knows it
	// can seek. Content-Length is echoed only for 206 to keep the response
	// non-chunked; for full-body (200) streaming we omit it so Go uses
	// chunked transfer encoding, this prevents ERR_CONTENT_LENGTH_MISMATCH
	// when the upstream CDN drops the connection or returns fewer bytes than
	// its Content-Length promised.
	if cr := resp.Header.Get("Content-Range"); cr != "" {
		w.Header().Set("Content-Range", cr)
	}
	if ar := resp.Header.Get("Accept-Ranges"); ar != "" {
		w.Header().Set("Accept-Ranges", ar)
	} else if resp.StatusCode == http.StatusPartialContent {
		w.Header().Set("Accept-Ranges", "bytes")
	}
	if resp.StatusCode == http.StatusPartialContent {
		if cl := resp.Header.Get("Content-Length"); cl != "" {
			w.Header().Set("Content-Length", cl)
		}
	}

	// Media segments are small, but a slow client reading a large one can
	// still outrun the server-wide 60s WriteTimeout; lift it for this
	// response, the request context cancels on client disconnect anyway.
	if rc := http.NewResponseController(w); rc != nil {
		_ = rc.SetWriteDeadline(time.Time{})
	}

	// VOD segments and subtitles are immutable bytes: an identical proxy URL
	// always serves identical bytes (upstream tokens live inside the url=
	// param, so a rotation is a new URL, a cached copy can never outlive
	// its token). Mark them cacheable for a year so a shared edge absorbs
	// repeat views instead of every playback re-burning EC2 egress. Only
	// full 200s get immutable; 206 ranges are cached per-range without it,
	// and errors (404/5xx) keep the no-store default. Keys keep their own
	// max-age=300 branch above.
	if isFlixcloudSource(decodedURL) {
		// Token-bound bytes: a shared edge holding these past the JWT window
		// serves a dead master to every viewer that shares the cache key.
		w.Header().Set("Cache-Control", "private, no-store")
	} else if resp.StatusCode == http.StatusOK {
		cacheableMediaHeaders(w, "public, max-age=31536000, immutable")
	} else if resp.StatusCode == http.StatusPartialContent {
		cacheableMediaHeaders(w, "public, max-age=31536000")
	}
	w.Header().Set("Content-Type", ct)
	// Forward upstream Content-Length on full 200s so Cloudflare and clients
	// can size the transfer (avoids chunked encoding and improves edge
	// delivery). 206 already carries Content-Length from the Range pass-through.
	if resp.StatusCode == http.StatusOK {
		if cl := resp.Header.Get("Content-Length"); cl != "" {
			w.Header().Set("Content-Length", cl)
		}
	}
	w.WriteHeader(resp.StatusCode)
	buf := make([]byte, 1<<20)
	if n, err := io.CopyBuffer(w, resp.Body, buf); err != nil {
		// The status line is already sent; the client will see a truncated
		// chunked response. Log it so upstream drops are distinguishable
		// from nginx/app-level truncation. Client disconnects (seek/cancel)
		// are normal playback behaviour, not upstream failures.
		ev := h.log.Warn()
		if errors.Is(err, context.Canceled) || r.Context().Err() != nil {
			ev = h.log.Debug()
		}
		ev.Err(err).Int64("bytes_copied", n).Str("proxy_url", decodedURL).Msg("proxy stream copy aborted")
	}
}

// cacheableMediaHeaders marks a public, credentialless media response so a
// shared edge cache stores ONE variant for all origins. Media here is
// public (allowlisted CDNs only) and players fetch it without credentials,
// so ACAO '*' is safe, and required, because an echoed origin would pin
// the cached variant to one site. Vary: Origin (set site-wide by the CORS
// middleware) is dropped for the same reason: keeping it fragments the
// edge cache per Origin header.
func cacheableMediaHeaders(w http.ResponseWriter, cacheControl string) {
	w.Header().Set("Cache-Control", cacheControl)
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Del("Access-Control-Allow-Credentials")
	w.Header().Del("Vary")
}

func looksLikeM3u8Bytes(body []byte) bool {
	return strings.HasPrefix(strings.TrimSpace(string(body)), "#EXTM3U")
}

// logUnwrappedFlixcloud warns ONLY when a flixcloud body still looks wrapped
// after decoding — the single signal that the XOR key set no longer covers
// what the CDN is serving (key rotation the fallback didn't capture). Healthy
// decodes stay silent so the journal stays clean.
func logUnwrappedFlixcloud(h *Handlers, decodedURL, via string, body []byte) {
	t := strings.TrimSpace(string(body))
	if strings.HasPrefix(t, "#EXTM3U") || len(body) < 32 {
		return
	}
	h.log.Warn().Str("via", via).Str("proxy_url", decodedURL).Int("bytes", len(body)).
		Msg("flixcloud playlist still wrapped after decode - key set stale?")
}

// serveRewrittenPlaylist answers a playlist request from raw upstream bytes:
// the rewrite (child-URI proxying, the al audio strip) runs on every
// request so nothing request-specific is ever shared between clients,
// both the live-fetch path and the VOD cache path answer through here.
func (h *Handlers) serveRewrittenPlaylist(w http.ResponseWriter, r *http.Request, raw []byte, decodedURL, headersJSON, al string, status int) {
	// Behind a reverse proxy, r.Host may be the loopback bind address;
	// emitting that address makes a remote browser request 127.0.0.1 on its
	// own machine.
	proxyBase := requestPublicBaseURL(r)
	rewritten := h.rewriteHLSPlaylist(string(raw), decodedURL, headersJSON, proxyBase, al, clientCanDirectSegments(r))
	if len(rewritten) < 1500 {
		h.log.Debug().Str("playlist_body", rewritten).Str("proxy_url", decodedURL).Msg("rewritten HLS playlist")
	} else {
		h.log.Debug().Str("playlist_preview", rewritten[:1500]).Str("proxy_url", decodedURL).Msg("rewritten HLS playlist (truncated)")
	}
	// Playlists are tiny but re-fetched constantly (hls.js polling, quality
	// switches, prewarm HEADs). 300s of edge is still far below the 3-4h
	// upstream token lifetime, so cached copies always carry valid tokens.
	cacheControl := "public, max-age=300"
	if isFlixcloudSource(decodedURL) {
		cacheControl = "private, no-store"
	}
	cacheableMediaHeaders(w, cacheControl)
	w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
	w.Header().Set("Content-Length", strconv.Itoa(len(rewritten)))
	w.WriteHeader(status)
	w.Write([]byte(rewritten))
}

// Download proxies a direct video download URL through the backend so the
// client never needs to handle CDN headers or CORS restrictions. Unlike the
// media Proxy endpoint, this handler streams the full file and sets
// Content-Disposition so the client can save it locally.
func (h *Handlers) Download(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store, private")

	targetURL := r.URL.Query().Get("url")
	if targetURL == "" {
		h.respondError(w, http.StatusBadRequest, "url parameter required")
		return
	}

	decodedURL, err := url.QueryUnescape(targetURL)
	if err != nil {
		decodedURL = targetURL
	}

	parsed, err := url.Parse(decodedURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		h.respondError(w, http.StatusBadRequest, "invalid URL scheme")
		return
	}
	if port := parsed.Port(); port != "" && blockedProxyPorts[port] {
		h.respondError(w, http.StatusForbidden, "download target port not allowed")
		return
	}
	if host := strings.ToLower(parsed.Hostname()); isNuisanceProxyHost(host) || validateProxyTarget(host) != nil {
		h.respondError(w, http.StatusForbidden, "download target not allowed")
		return
	} else if !isAllowedProxyHost(host) {
		// Same boundary as the media proxy: without the CDN allowlist this
		// endpoint would be a general public relay.
		h.log.Warn().Str("download_host", host).Msg("download host not on CDN allowlist")
		h.respondError(w, http.StatusForbidden, "download target not allowed")
		return
	}

	req, err := http.NewRequestWithContext(r.Context(), "GET", decodedURL, nil)
	if err != nil {
		h.respondError(w, http.StatusBadRequest, "invalid URL")
		return
	}

	headersJSON := r.URL.Query().Get("headers")
	applyProxyQueryHeaders(req, headersJSON)

	// Same shed contract as the media proxy above: downloads are full-file
	// upstream fills that outrun every other content class in both bytes
	// and held-connection wall time, so they count against the same cap.
	released, limiterOK := proxyFills.acquire(r.Context())
	if !limiterOK {
		w.Header().Set("Retry-After", "3")
		h.log.Warn().Str("download_host", parsed.Hostname()).Msg("download fill limiter shed upstream fetch")
		h.respondError(w, http.StatusServiceUnavailable, "proxy busy, retry shortly")
		return
	}
	defer released()

	resp, err := h.downloadClient.Do(req)
	if err != nil {
		h.log.Warn().Err(err).Str("download_url", decodedURL).Msg("download proxy failed")
		h.respondError(w, http.StatusBadGateway, "download source unreachable")
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 400 {
		h.respondError(w, resp.StatusCode, fmt.Sprintf("download source returned %d", resp.StatusCode))
		return
	}

	// Cap download size so one client can't hold a connection and the
	// proxy fill semaphore indefinitely with a multi-GB file.
	const downloadMaxBytes = 200 << 20 // 200 MiB
	body := io.LimitReader(resp.Body, downloadMaxBytes)

	ct := resp.Header.Get("Content-Type")
	if ct == "" {
		ct = "video/mp4"
	}

	if cl := resp.Header.Get("Content-Length"); cl != "" {
		w.Header().Set("Content-Length", cl)
	}
	if cr := resp.Header.Get("Content-Range"); cr != "" {
		w.Header().Set("Content-Range", cr)
	}
	// Full-file downloads outrun the server-wide 60s WriteTimeout; lift the
	// write deadline for this response (the request context still bounds it).
	if rc := http.NewResponseController(w); rc != nil {
		_ = rc.SetWriteDeadline(time.Time{})
	}
	w.Header().Set("Content-Type", ct)
	w.Header().Set("Content-Disposition", "attachment")
	w.WriteHeader(resp.StatusCode)
	io.CopyBuffer(w, body, make([]byte, 1<<20))
}

func requestPublicBaseURL(r *http.Request) string {
	scheme := "https"
	if r.TLS == nil && !strings.EqualFold(strings.TrimSpace(strings.Split(r.Header.Get("X-Forwarded-Proto"), ",")[0]), "https") {
		scheme = "http"
	}
	host := strings.TrimSpace(strings.Split(r.Header.Get("X-Forwarded-Host"), ",")[0])
	if host == "" {
		host = r.Host
	}
	return scheme + "://" + host
}

func proxyRedirectBlocked(status int) bool {
	return status >= http.StatusMultipleChoices && status < http.StatusBadRequest
}

// sameSiteHost reports whether two hosts belong to the same registrable
// domain. Used to allow media-CDN redirects (settlar object → media.settlar
// edge) without turning the proxy into a general-purpose redirect relay.
func sameSiteHost(a, b string) bool {
	a = strings.ToLower(strings.Trim(strings.TrimSpace(a), "[]"))
	b = strings.ToLower(strings.Trim(strings.TrimSpace(b), "[]"))
	if a == "" || b == "" {
		return false
	}
	if a == b {
		return true
	}
	ea, err := publicsuffix.EffectiveTLDPlusOne(a)
	if err != nil {
		return false
	}
	eb, err := publicsuffix.EffectiveTLDPlusOne(b)
	if err != nil {
		return false
	}
	return ea == eb
}

// followMediaRedirect follows up to three media redirects when the target
// stays on the same registrable site as the upstream host or is already on
// the learned CDN allowlist. Cross-site redirects remain blocked: the proxy
// is a scraper-session media relay, not an open redirector. Every accepted
// target is learned, so rotated edge hosts are self-healing.
func (h *Handlers) followMediaRedirect(ctx context.Context, req *http.Request, resp *http.Response) (*http.Response, *http.Request, error) {
	curReq, curResp := req, resp
	for hop := 0; hop < 3 && curResp != nil && proxyRedirectBlocked(curResp.StatusCode); hop++ {
		loc := strings.TrimSpace(curResp.Header.Get("Location"))
		if loc == "" {
			break
		}
		base := curReq.URL
		if curResp.Request != nil && curResp.Request.URL != nil {
			base = curResp.Request.URL
		}
		next, err := base.Parse(loc)
		if err != nil {
			break
		}
		if next.Scheme != "http" && next.Scheme != "https" {
			break
		}
		host := strings.ToLower(next.Hostname())
		if port := next.Port(); port != "" && blockedProxyPorts[port] {
			break
		}
		if isNuisanceProxyHost(host) || validateProxyTarget(host) != nil {
			break
		}
		if !isAllowedProxyHost(host) && !sameSiteHost(base.Hostname(), host) {
			break
		}
		LearnHostFromPlaylist(host)
		if curResp.Body != nil {
			io.Copy(io.Discard, io.LimitReader(curResp.Body, 4096))
			curResp.Body.Close()
		}
		nextReq := curReq.Clone(ctx)
		nextReq.URL = next
		nextReq.Host = ""
		curResp, err = h.doRequest(nextReq, next.Scheme == "https")
		if err != nil {
			return nil, nextReq, err
		}
		curReq = nextReq
	}
	return curResp, curReq, nil
}

// stripProxyNonce removes the legacy cache-busting "rn" query parameter from
// a proxied URL. The playlist rewrite no longer emits it (stable URLs are
// what make edge caching possible); this stays so old playlists still in
// the wild keep working. It must never reach the upstream CDN.
//
// The query is only rebuilt when "rn" is actually present, and the rebuild
// keeps the surviving params' original bytes and order. A ParseQuery+Encode
// round-trip would sort the params and append "=" to nameless ones, which
// breaks CDNs that sign the raw query verbatim, animeheaven signs
// ?<md5>&<md5> order-sensitively and answers 404 to the re-encoded form.
func stripProxyNonce(u string) string {
	idx := strings.IndexByte(u, '?')
	if idx < 0 {
		return u
	}
	raw := u[idx+1:]
	hasRN := false
	kept := make([]string, 0, 8)
	for _, part := range strings.Split(raw, "&") {
		if part == "" {
			continue
		}
		name := part
		if eq := strings.IndexByte(part, '='); eq >= 0 {
			name = part[:eq]
		}
		// rn is appended literally (&rn=<unixnano>), but accept an
		// encoded form too so a stray %72n= cannot leak upstream.
		if name == "rn" || strings.EqualFold(mustQueryUnescape(name), "rn") {
			hasRN = true
			continue
		}
		kept = append(kept, part)
	}
	if !hasRN {
		return u
	}
	if len(kept) == 0 {
		return u[:idx]
	}
	return u[:idx+1] + strings.Join(kept, "&")
}

// mustQueryUnescape decodes name for the rn comparison, falling back to the
// raw form when it is not valid percent-encoding.
func mustQueryUnescape(name string) string {
	if dec, err := url.QueryUnescape(name); err == nil {
		return dec
	}
	return name
}

// flixSegmentSuffixes are FlixCloud's rotating segment-CDN host families
// (all observed refusing datacenter egress while serving residential IPs).
var flixSegmentSuffixes = []string{
	"lostdreamland.cc", "shadowcdn.top", "polarcdn.top", "frostcdn.top",
	"yondercdn.space", "shivercdn.top", "glintcdn.top",
}

// isFlixSegmentURL reports whether a URL belongs to a FlixCloud segment
// CDN (the vault-* host family rotates, hence the prefix rule).
func isFlixSegmentURL(u *url.URL) bool {
	if u == nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	if strings.HasPrefix(host, "vault-") {
		return true
	}
	for _, sfx := range flixSegmentSuffixes {
		if host == sfx || strings.HasSuffix(host, "."+sfx) {
			return true
		}
	}
	return false
}

// isTSContentPath reports whether the response carries MPEG-TS bytes that
// the CDN mislabels as an image (.jpg/.ts and FlixCloud's disguised .png/
// .webp segments on segment-CDN hosts, including rotated host families
// matched by the FlixCloud Referer). FlixCloud sidecar subtitles live on
// the same hosts, so subtitle paths are excluded. Playlists/keys are not TS.
func isTSContentPath(pathLower string, req *http.Request) bool {
	if strings.HasSuffix(pathLower, ".m3u8") || strings.HasSuffix(pathLower, ".key") {
		return false
	}
	if isImageSubtitlePath(pathLower) || isSubtitleURL(pathLower) || subtitleContentKind(pathLower, "") != "" {
		return false
	}
	return strings.HasSuffix(pathLower, ".jpg") || strings.HasSuffix(pathLower, ".ts") || isFlixEgressURL(req)
}

// isFlixEgressURL widens the segment-egress match beyond the enumerated
// host suffixes: FlixCloud objects — video segments AND sidecar subtitle
// files (.ass/.srt on the same rotating CDNs, e.g. fernbucket.cc
// observed 2026-12-13, not in the suffix list) — rotate through fresh
// host families faster than the list grows. Any fetch carrying the
// FlixCloud Referer (applied from the sealed headers before doRequest)
// to a non-flixcloud.cc host is one of those objects; the playlist/key
// hosts (*.flixcloud.cc) serve this VPS fine and stay on the direct
// chain. Without this, fernbucket.subtitle fetches fell through to the
// blocked direct egress and 404'd while video (playlist-guarded in the
// rewriter) worked.
func isFlixEgressURL(req *http.Request) bool {
	if req == nil || req.URL == nil {
		return false
	}
	if isFlixSegmentURL(req.URL) {
		return true
	}
	host := strings.ToLower(req.URL.Hostname())
	if strings.HasSuffix(host, "flixcloud.cc") {
		return false
	}
	return strings.Contains(req.Header.Get("Referer"), "flixcloud.cc")
}

func dialContextOf(d proxy.Dialer) func(ctx context.Context, network, addr string) (net.Conn, error) {
	if cd, ok := d.(proxy.ContextDialer); ok {
		return cd.DialContext
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		type dialRes struct {
			conn net.Conn
			err  error
		}
		ch := make(chan dialRes, 1)
		go func() {
			c, err := d.Dial(network, addr)
			ch <- dialRes{c, err}
		}()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case r := <-ch:
			return r.conn, r.err
		}
	}
}

// buildSegmentProxyClient builds the egress client for FlixCloud segment
// fetches from ANIRAKU_SEGMENT_PROXY (socks5:// or http(s):// URL, pulsar
// credentials stripped from logs). Nil when unset/unsupported: segment
// fetches then use the normal direct chain (and the playlist rewriter
// leaves flixcloud segments browser-direct, see megaSegmentHost).
// segmentRelayTransport rewrites segment requests to a fetch-relay
// endpoint (a Cloudflare Worker on the operator's own account, or a
// registered public relay domain) whose egress is Cloudflare's network
// rather than this VPS. Two wire shapes:
//   - relay URL ending in "?" or "&": raw target appended (corsfix style)
//   - otherwise: ?u=<query-escaped target> (own worker style)
//
// The Origin header is always set to the public site origin (corsfix
// validates it server-side; our own worker ignores it). The secret key
// header is only sent when configured.
type segmentRelayTransport struct {
	relay string
	key   string
	base  http.RoundTripper
}

func (t *segmentRelayTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	sep := "?"
	switch {
	case strings.HasSuffix(t.relay, "?") || strings.HasSuffix(t.relay, "&"):
		sep = ""
	case strings.Contains(t.relay, "?"):
		sep = "&"
	}
	target := req.URL.String()
	var relayURL string
	if sep == "" {
		relayURL = t.relay + target
	} else {
		relayURL = t.relay + sep + "u=" + url.QueryEscape(target)
	}
	ru, err := url.Parse(relayURL)
	if err != nil {
		return nil, err
	}
	clone.URL = ru
	clone.Host = ru.Host
	clone.RequestURI = ""
	if clone.Header == nil {
		clone.Header = make(http.Header)
	}
	clone.Header.Set("Origin", "https://aniraku.tech")
	if t.key != "" {
		clone.Header.Set("X-Seg-Key", t.key)
	}
	return t.base.RoundTrip(clone)
}

// buildSegmentRelayClient builds the relay-backed segment client from
// ANIRAKU_SEGMENT_RELAY_URL (+ optional ANIRAKU_SEGMENT_RELAY_KEY).
// Returns nil when unset/invalid.
func buildSegmentRelayClient(raw, key string, log zerolog.Logger) *http.Client {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		log.Warn().Err(err).Msg("segment relay: invalid ANIRAKU_SEGMENT_RELAY_URL, ignoring")
		return nil
	}
	hostLog := u.Hostname()
	if parts := strings.Split(hostLog, "."); len(parts) > 2 {
		hostLog = "." + strings.Join(parts[len(parts)-2:], ".")
	}
	if port := u.Port(); port != "" {
		hostLog += ":" + port
	}
	log.Info().Str("scheme", u.Scheme).Str("host", hostLog).Msg("segment relay configured for flixcloud segment hosts")
	base := &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConnsPerHost:   60,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		ForceAttemptHTTP2:     true,
	}
	return &http.Client{
		Transport:     &segmentRelayTransport{relay: raw, key: strings.TrimSpace(key), base: base},
		CheckRedirect: netguard.NoRedirects,
	}
}

func buildSegmentProxyClient(raw string, log zerolog.Logger) *http.Client {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	u, err := url.Parse(raw)
	if err != nil {
		log.Warn().Err(err).Msg("segment proxy: invalid ANIRAKU_SEGMENT_PROXY, ignoring")
		return nil
	}
	tr := &http.Transport{
		MaxIdleConnsPerHost:   60,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: segmentProxyHeaderTimeout,
		// The residential proxy tunnel stalls HTTP/2 streams (33s+ header
		// waits measured 2026-12-26) while HTTP/1.1 answers in ~1-2s.
		ForceAttemptHTTP2: false,
	}
	switch u.Scheme {
	case "http", "https":
		tr.Proxy = http.ProxyURL(u)
		tr.DialContext = (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	case "socks5", "socks5h":
		var auth *proxy.Auth
		if u.User != nil {
			pw, _ := u.User.Password()
			auth = &proxy.Auth{User: u.User.Username(), Password: pw}
		}
		dialer, derr := proxy.SOCKS5("tcp", u.Host, auth, &net.Dialer{Timeout: 30 * time.Second})
		if derr != nil {
			log.Warn().Err(derr).Msg("segment proxy: SOCKS5 dialer build failed, ignoring")
			return nil
		}
		tr.DialContext = dialContextOf(dialer)
	default:
		log.Warn().Str("scheme", u.Scheme).Msg("segment proxy: unsupported scheme, ignoring")
		return nil
	}
	// Log only scheme + registrable suffix: residential-proxy URLs often
	// embed the credential in the subdomain itself, which must never land
	// in journald.
	hostLog := u.Hostname()
	if parts := strings.Split(hostLog, "."); len(parts) > 2 {
		hostLog = "." + strings.Join(parts[len(parts)-2:], ".")
	}
	if port := u.Port(); port != "" {
		hostLog += ":" + port
	}
	log.Info().Str("scheme", u.Scheme).Str("host", hostLog).Msg("segment proxy configured for flixcloud segment hosts")
	return &http.Client{Transport: tr, CheckRedirect: netguard.NoRedirects}
}

// isRetryableUpstreamStatus marks transient upstream responses worth a
// transport fallthrough / one-shot retry: bot-wall 403s, rate limits, and
// gateway/server blips (502/503/504/500). A mid-playback segment that
// hits one should recover invisibly instead of surfacing as a player
// ERR_FAILED.
const (
	// segmentProxyAttempts / segmentProxyHeaderTimeout bound the worst-case
	// stall when a residential proxy exit is unhealthy: two 15s header waits
	// (~30s) instead of three 30s waits (~90s), after which the proxy path
	// falls through to the direct chain. Normal FlixCloud fetches answer in
	// 0.3-5s.
	segmentProxyAttempts      = 2
	segmentProxyHeaderTimeout = 15 * time.Second
)

func isRetryableUpstreamStatus(code int) bool {
	switch code {
	case http.StatusForbidden, http.StatusTooManyRequests,
		http.StatusInternalServerError, http.StatusBadGateway,
		http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

// retryAfterDelay is the pause before retrying a 429. It honors the
// upstream Retry-After header (seconds or HTTP date), clamped so a hostile
// or sloppy value cannot stall the request: 500ms floor, 5s ceiling, plus
// up to 500ms of jitter so a burst of segment fetches does not retry in
// lockstep and re-trip the limiter.
func retryAfterDelay(resp *http.Response) time.Duration {
	delay := 800 * time.Millisecond
	if resp != nil {
		if v := strings.TrimSpace(resp.Header.Get("Retry-After")); v != "" {
			if secs, err := strconv.Atoi(v); err == nil && secs >= 0 {
				delay = time.Duration(secs) * time.Second
			} else if when, err := http.ParseTime(v); err == nil {
				delay = time.Until(when)
			}
		}
	}
	if delay < 500*time.Millisecond {
		delay = 500 * time.Millisecond
	}
	if delay > 5*time.Second {
		delay = 5 * time.Second
	}
	if jitter := time.Duration(time.Now().UnixNano() % int64(500*time.Millisecond)); jitter > 0 {
		delay += jitter
	}
	return delay
}

// flixSubtitleAltURL maps a FlixCloud subtitle CDN URL to its sibling host.
// FlixCloud mirrors each sidecar on two subtitle CDNs (lostdreamland.cc and
// fernbucket.cc, exposed in the embed page as subtitle_host and fallback);
// replication is per-object, so one host can 404 a file the other serves. When
// a subtitle 404s on its host, retrying the identical path on the sibling
// recovers it (measured live 2027-01-02: anime 177149 ep1 lostdreamland 404,
// fernbucket 200).
func flixSubtitleAltURL(u *url.URL) *url.URL {
	if u == nil || !strings.Contains(strings.ToLower(u.Path), "/subtitles/") {
		return nil
	}
	host := strings.ToLower(u.Hostname())
	var alt string
	switch host {
	case "lostdreamland.cc":
		alt = "fernbucket.cc"
	case "fernbucket.cc":
		alt = "lostdreamland.cc"
	default:
		return nil
	}
	c := *u
	c.Host = alt
	return &c
}

func (h *Handlers) doRequest(req *http.Request, https bool) (*http.Response, error) {
	resp, err := h.doRequestHost(req, https)
	if err == nil && resp.StatusCode == http.StatusNotFound {
		if alt := flixSubtitleAltURL(req.URL); alt != nil {
			io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			altReq := req.Clone(req.Context())
			altReq.URL = alt
			altReq.Host = ""
			return h.doRequestHost(altReq, https)
		}
	}
	return resp, err
}

func (h *Handlers) doRequestHost(req *http.Request, https bool) (*http.Response, error) {
	// The uTLS fingerprinting chain (h2 → h1 → native Go TLS) exists to get
	// past CDN bot detection. Every transport dials through baseDialer, whose
	// ssrfGuardControl re-validates the resolved IP on each connection, so
	// redirects to private targets are rejected at dial time and no client
	// follows redirects at all (noRedirects).
	if !https {
		return h.proxyHTTPClient.Do(req)
	}

	// FlixCloud segment CDNs refuse this VPS's datacenter egress (403/404
	// verified 2026-12-12 across curl/Go/python/Chrome-fingerprint fetches)
	// while serving residential IPs. When ANIRAKU_SEGMENT_PROXY is set,
	// segment fetches ride that egress (residential proxy or tunnel);
	// on any failure fall through to the normal direct chain.
	if isFlixEgressURL(req) {
		// Public free-proxy pool first (ANIRAKU_SEGMENT_FREE_POOL=1): it
		// holds only proxies that just served a real FlixCloud object, and
		// rotates round-robin so parallel segment fetches add up. On pool
		// failure the configured segment proxy is still tried below.
		if h.flixPool != nil {
			h.flixPool.noteURL(req.URL)
			if resp, err := h.flixPool.Do(req); err == nil {
				return resp, nil
			}
		}
	}
	if h.segmentProxyClient != nil && isFlixEgressURL(req) {
		// Fresh CONNECT per attempt: pooled residential exits can be
		// individually blocked/rate-limited, so a 403/404/5xx or dial
		// error retries on a new connection (likely a new exit IP)
		// before falling back to the direct chain.
		var lastErr error
		lastStatus := 0
		for attempt := 0; attempt < segmentProxyAttempts; attempt++ {
			areq := req
			if attempt > 0 {
				areq = req.Clone(req.Context())
				select {
				case <-req.Context().Done():
					return nil, req.Context().Err()
				case <-time.After(120 * time.Millisecond):
				}
			}
			resp, err := h.segmentProxyClient.Do(areq)
			if err == nil && !isRetryableUpstreamStatus(resp.StatusCode) && resp.StatusCode != http.StatusNotFound {
				return resp, nil
			}
			lastErr = err
			if err == nil {
				lastStatus = resp.StatusCode
				io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
				resp.Body.Close()
			}
		}
		h.log.Debug().Err(lastErr).Int("upstream_status", lastStatus).Str("host", req.URL.Host).
			Msg("segment proxy fetch failed, falling back to direct egress")
	}

	// A Cloudflare 403 challenge is a *successful* HTTP response, so a
	// transport that trips bot detection does not surface as an error.
	// Fall through the chain on 403/429 as well; the final fallback is a
	// plain-Go-TLS IPv4-only client whose response is returned as-is.
	chain := []struct {
		client *http.Client
		last   bool
	}{
		{h.proxyH2Client, false},
		{h.proxyH1Client, false},
		{h.proxyGoTLSClient, false},
		// ponytail: IPv4-only plain Go TLS end of chain, for hosts (e.g.
		// settlar) where Cloudflare blocks IPv6 egress outright.
		{h.proxyGoTLS4Client, true},
	}

	// Remember which transport last won for this host. Without the memo,
	// every proxied segment re-pays the losing transports' TLS handshakes
	// and 403 roundtrips before reaching the winner — playback crawls.
	host := req.URL.Host
	if entry, ok := proxyTransportMemo.Load(host); ok && time.Since(entry.(proxyTransportEntry).at) < proxyMemoTTL {
		resp, err := entry.(proxyTransportEntry).client.Do(req)
		if err == nil && !isRetryableUpstreamStatus(resp.StatusCode) {
			return resp, nil
		}
		if err == nil {
			io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
		}
		// Winner stopped working (or errored): forget it and walk the chain.
		proxyTransportMemo.Delete(host)
	}

	var lastErr error
	for _, c := range chain {
		resp, err := c.client.Do(req)
		if c.last {
			return resp, err
		}
		if err != nil {
			lastErr = err
			continue
		}
		if isRetryableUpstreamStatus(resp.StatusCode) {
			// Drain and close so the connection can be reused.
			io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			lastErr = fmt.Errorf("upstream %d on transport attempt", resp.StatusCode)
			continue
		}
		proxyTransportMemo.Store(host, proxyTransportEntry{client: c.client, at: time.Now()})
		return resp, nil
	}
	return nil, lastErr
}

const proxyMemoTTL = 10 * time.Minute

type proxyTransportEntry struct {
	client *http.Client
	at     time.Time
}

// proxyTransportMemo maps upstream host -> the transport that last got a
// clean response there. Entries expire after proxyMemoTTL or on a 403/429.
var proxyTransportMemo sync.Map

const proxyMemoMaxEntries = 1024

func pruneProxyTransportMemo() {
	now := time.Now()
	proxyTransportMemo.Range(func(k, v any) bool {
		entry, ok := v.(proxyTransportEntry)
		if !ok || now.Sub(entry.at) >= proxyMemoTTL {
			proxyTransportMemo.Delete(k)
		}
		return true
	})
	trimSyncMapCount(&proxyTransportMemo, proxyMemoMaxEntries)
}

// applyProxyQueryHeaders applies the ?headers= JSON to a proxy upstream
// request exactly as the media proxy does: filter dangerous headers, add
// the referer/UA defaults for known CDN classes, and disable compression
// (the uTLS transports don't auto-decompress; gzipped upstream bytes would
// corrupt AES-128 keys and segment data).
func applyProxyQueryHeaders(req *http.Request, headersJSON string) {
	// Disable compression, the uTLS/http2 transport doesn't auto-decompress
	// like a default http.Transport does. Upstream gzipped bytes would arrive
	// garbled, corrupting AES-128 keys and segment data.
	req.Header.Set("Accept-Encoding", "identity")

	if headersJSON != "" {
		var headers map[string]string
		if json.Unmarshal([]byte(headersJSON), &headers) == nil {
			for k, v := range headers {
				// ponytail: strip dangerous headers to prevent injection
				lower := strings.ToLower(k)
				if lower == "host" || lower == "transfer-encoding" || lower == "connection" ||
					lower == "proxy-connection" || lower == "upgrade" || lower == "te" ||
					strings.HasPrefix(lower, "x-") {
					continue
				}
				req.Header.Set(k, v)
			}
		}
	}

	// Set referer for CDNs that require it, client headers take priority where provided
	if req.Header.Get("Referer") == "" {
		u := strings.ToLower(req.URL.String())
		if strings.Contains(u, "uwucdn") || strings.Contains(u, "owocdn") || strings.Contains(u, "185.237.106.79") {
			req.Header.Set("Referer", "https://kwik.cx/")
			req.Header.Set("Origin", "https://kwik.cx")
		} else if strings.Contains(u, "flixcloud") {
			req.Header.Set("Referer", "https://flixcloud.cc/")
		} else if strings.Contains(u, "ninstream") {
			req.Header.Set("Referer", "https://ninstream.com")
		}
	}
	// Hotlink-locked file hosts always take the site referer, even over a
	// provider-default one: mp4upload answers provider referers (or
	// empty) with 403 while the site referer gets 206 for the same
	// token (measured live).
	lowerTarget := strings.ToLower(req.URL.String())
	if strings.Contains(lowerTarget, "mp4upload") {
		req.Header.Set("Referer", "https://mp4upload.com/")
	}
	// Megaplay's worker/file CDN family (same edges as the zenbu pools,
	// see zenbuCDNReferer) rejects any referer but its own player with a
	// fast 403. This covers the subtitle hosts too: hc6kp.mysubsplay.com,
	// lostproject.club and silentvoyage.space answered 403 with the
	// provider's referer and 200 with Megaplay's (measured live
	// 2026-12-15, the subtitle 5xx burst).
	megaHost := strings.Contains(lowerTarget, "mysubsplay.com") ||
		strings.Contains(lowerTarget, "lostproject.club") ||
		strings.Contains(lowerTarget, "silentvoyage.space")
	if megaHost {
		req.Header.Set("Referer", "https://megaplay.buzz/")
		req.Header.Set("Origin", "https://megaplay.buzz")
	}
	if req.Header.Get("User-Agent") == "" {
		req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36")
	}
	// The zenbu CDN family (rotating worker domains) locked its edges to
	// Megaplay's player referer on 2026-11-03: zen-bu.cc or empty referer
	// 403 in ~40ms, megaplay.buzz answers 200 (measured live). Cached
	// playlists embed the old zen-bu.cc headers in the url= param, so the
	// override happens here at fetch time, not just in the provider.
	if strings.Contains(strings.ToLower(req.Header.Get("Referer")), "zen-bu.cc") {
		req.Header.Set("Referer", "https://megaplay.buzz/")
		req.Header.Set("Origin", "https://megaplay.buzz")
	}
}

// clientCanDirectSegments reports whether this client can set a Referer
// header on segment requests (native players apply source headers to every
// request; browsers cannot override Referer). Capability signal: the
// playlist request itself carries the flixcloud Referer (native players
// send source headers on the master fetch too), or a native-player UA.
func clientCanDirectSegments(r *http.Request) bool {
	if r == nil {
		return false
	}
	if strings.Contains(r.Header.Get("Referer"), "flixcloud.cc") {
		return true
	}
	ua := r.UserAgent()
	return strings.Contains(ua, "ExoPlayer") || strings.Contains(ua, "AppleCoreMedia")
}

// clientIsNativePlayer reports whether this request comes from the native
// media app rather than a browser. The media-fetch signals
// (clientCanDirectSegments: ExoPlayer/AppleCoreMedia UA or the flixcloud
// Referer) usually only appear on playlist/segment requests, while
// /servers and /stream requests carry the app's own HTTP-client UA
// (okhttp/dalvik/aniraku — the trusted-app family the internal-token gate
// recognizes). Browsers never send these tokens, so web clients are
// never misclassified.
func clientIsNativePlayer(r *http.Request) bool {
	if r == nil {
		return false
	}
	if clientCanDirectSegments(r) {
		return true
	}
	ua := strings.ToLower(r.UserAgent())
	return strings.Contains(ua, "okhttp") || strings.Contains(ua, "dalvik") ||
		strings.Contains(ua, "aniraku")
}

// rawSourceURL unwraps a proxySources-wrapped source URL
// (<base>/api/v1/proxy?url=<raw>&headers=…) back to the raw upstream URL;
// anything else passes through unchanged.
func rawSourceURL(raw string) string {
	if u, err := url.Parse(raw); err == nil {
		if inner := u.Query().Get("url"); inner != "" {
			return inner
		}
	}
	return raw
}

// keepDirectHeaders reports whether a native app request should still see
// the provider's Referer/UA for a FlixCloud source. The video segments are
// left absolute in the rewritten playlist (the device fetches them direct
// because the VPS IP is blocked), so the player needs those headers. The
// master itself stays sealed/proxied. Subtitles do NOT use this: they are
// always fetched through the proxy and normalized to WebVTT, because native
// subtitle fetches do not reliably replay per-source headers.
func keepDirectHeaders(r *http.Request, provider, sourceURL string) bool {
	if !clientIsNativePlayer(r) {
		return false
	}
	if provider == "flixcloud" {
		return true
	}
	return isFlixcloudSource(rawSourceURL(sourceURL))
}

func (h *Handlers) rewriteHLSPlaylist(content, baseURL, headersJSON, proxyBase, al string, segDirectOpt ...bool) string {
	segDirect := len(segDirectOpt) > 0 && segDirectOpt[0]
	// Strip the wrong track from dual-audio masters BEFORE any URI rewriting:
	// dropped lines never get proxied, and the raw master keeps both
	// renditions available for the other language's request (see
	// stripAudioRenditions in proxy_audio.go).
	content = stripAudioRenditions(content, al)
	lines := strings.Split(content, "\n")

	// Only a playlist we fetched from an allowed host may vouch for the hosts
	// it references. Proxy() gates on isAllowedProxyHost before fetching, so
	// in production this holds by construction; re-checking keeps the trust
	// chain explicit and correct if this is ever called from elsewhere.
	vouching := false
	if pb, err := url.Parse(baseURL); err == nil {
		vouching = isAllowedProxyHost(strings.ToLower(pb.Hostname()))
	}
	// FlixCloud-served playlists: video segments keep the native-direct
	// treatment, but subtitle renditions stay proxied so the backend can
	// fetch the datacenter-blocked hosts and normalize ASS/SRT to VTT.
	learnPlaylistTarget := func(rawURL string) {
		if !vouching {
			return
		}
		u, err := url.Parse(rawURL)
		if err != nil {
			return
		}
		// A trusted playlist may name any media host, including extension-less
		// segment URLs (observed: p1.ipstatp.com/obj/ad-site-i18n/...). The
		// dialer SSRF guard plus static allowlist gate remain the boundary;
		// the media-path filter was dropping real segment hosts.
		LearnHostFromPlaylist(u.Hostname())
	}

	headersParam := ""
	if headersJSON != "" {
		headersParam = "&headers=" + url.QueryEscape(headersJSON)
	}
	// Sealed headers for child k-links. When PROXY_LINK_KEY is configured,
	// every rewritten child (variant, audio, segment, key) is sealed into
	// /api/v1/proxy?k=… instead of exposing the raw upstream URL + provider
	// headers in the query. The Pages media shield resolves these the same
	// way it resolves top-level source links.
	var childHeaders map[string]string
	if headersJSON != "" {
		_ = json.Unmarshal([]byte(headersJSON), &childHeaders)
	}
	// Child URIs are STABLE across sessions on purpose: identical upstream
	// bytes get identical proxy URLs, so a shared edge cache (Cloudflare)
	// serves repeat views instead of every playback re-burning EC2 egress.
	// (There used to be a per-rewrite &rn=<UnixNano> nonce here; it made
	// every session's segment URLs unique and held the edge hit ratio at
	// zero. stripProxyNonce is kept so old playlists still in the wild
	// keep working, it is stripped before dialing upstream.)
	// Propagate the audio language on every rewritten child URI so nested
	// playlist fetches keep the dual-audio strip context.
	alParam := ""
	if al != "" {
		alParam = "&al=" + al
	}

	// proxyChild wraps one child URI. k-links are preferred (opaque, sealed
	// headers); the raw ?url= form remains the fallback when PROXY_LINK_KEY
	// is not configured (tests / legacy deployments).
	proxyChild := func(rawURL string) string {
		if len(proxyLinkKeyBytes) == 32 {
			if link, err := mintProxyLink(rawURL, childHeaders); err == nil {
				return proxyBase + link + alParam
			}
		}
		return fmt.Sprintf("%s/api/v1/proxy?url=%s%s%s", proxyBase, url.QueryEscape(rawURL), headersParam, alParam)
	}

	isEncrypted := false
	encKeyURI := ""
	segmentNumRe := regexp.MustCompile(`segment-(\d+)-`)

	// alreadyProxied reports whether a URI line is itself one of our proxy
	// URLs. This happens when an upstream edge serves a stale cached copy of
	// a previously rewritten playlist. Re-wrapping would double-encode the
	// target and 403 at the proxy gate, so such URIs are passed through
	// untouched, they already carry their own headers param.
	alreadyProxied := func(u string) bool {
		return strings.Contains(u, "/api/v1/proxy?")
	}
	// megaSegmentHost matches the TikTok-CDN family megaplay hosts its video
	// segments on. Those CDNs refuse datacenter IPs (the proxy dial gets
	// rejected with CDN_BLOCKED) and prefix every response with a 252-byte
	// canary the client must strip, so they only work fetched directly from
	// the viewer's browser, exactly like megaplay's own player. Such URIs are
	// left absolute and unproxied.
	//
	// lostdreamland.cc (FlixCloud's segment CDN since their _v7 migration)
	// is the same class, verified 2026-12-12: segments on
	// /v1/<video-id>/seg-<n>-f1-v1-a0.png|.webp answer 200 with
	// Access-Control-Allow-Origin: * from residential egress but 404
	// {"error":"Item not found"} from this VPS's datacenter IP -- bare, with
	// the master JWT, with cookies, any segment, even classics like One
	// Piece ep1000 -- while fetch9/fetch10 playlist+key hosts serve the VPS
	// fine. Either their edge recently started refusing hosting ASNs or the
	// objects were never replicated for datacenter-routed requests; either
	// way the proxy cannot fetch them, so leave segment URIs absolute for
	// the browser (they need no auth or cookies). Keys/playlists stay
	// proxied (fetch9/fetch10 accept the VPS).
	megaSegmentHost := func(u string) bool {
		p, err := url.Parse(u)
		if err != nil {
			return false
		}
		host := strings.ToLower(p.Hostname())
		if strings.HasSuffix(host, "tiktokcdn.com") || strings.HasSuffix(host, "ipstatp.com") ||
			strings.HasSuffix(host, "ibyteimg.com") || host == "yoot.akirax.buzz" {
			return true
		}
		// FlixCloud segment CDNs: browser-direct only while no segment
		// egress proxy is configured, or when this client can set its
		// own Referer (native players: segDirect). With
		// ANIRAKU_SEGMENT_PROXY set and a browser client, segments are
		// sealed and fetched server-side through that egress (correct
		// Referer + working IP), which serves every client.
		if (h.segmentProxyClient != nil || h.flixPool != nil) && !segDirect {
			return false
		}
		if strings.HasSuffix(host, "lostdreamland.cc") || strings.HasSuffix(host, "shadowcdn.top") {
			return true
		}
		// FlixCloud segment rotation guard: playlists served from
		// *.flixcloud.cc carry disguised segment objects (.png/.webp,
		// /seg-<n>- paths) on a rotating cast of segment CDNs
		// (lostdreamland.cc, vault-*.shadowcdn.top, vault-*.polarcdn.top,
		// vault-*.frostcdn.top, ... -- all observed refusing datacenter
		// egress with 403/404 while serving browsers). Segment-shaped
		// URIs in a flixcloud-served playlist go browser-direct
		// regardless of host; keys/playlists (fetch9/fetch10) stay proxied.
		if pb, berr := url.Parse(baseURL); berr == nil &&
			strings.HasSuffix(strings.ToLower(pb.Hostname()), "flixcloud.cc") {
			pth := strings.ToLower(p.Path)
			if strings.HasSuffix(pth, ".png") || strings.HasSuffix(pth, ".webp") ||
				strings.Contains(pth, "/seg-") {
				return true
			}
		}
		return false
	}

	for i, line := range lines {
		original := strings.TrimSpace(line)

		// Handle any HLS tag with URI="..." attribute (#EXT-X-KEY, #EXT-X-MAP, #EXT-X-MEDIA, etc.)
		if strings.HasPrefix(original, "#") && strings.Contains(original, "URI=") {
			re := regexp.MustCompile(`URI="([^"]+)"`)
			rewritten := re.ReplaceAllStringFunc(original, func(match string) string {
				parts := strings.SplitN(match, "=", 2)
				if len(parts) != 2 {
					return match
				}
				uri := strings.Trim(parts[1], "\"")
				absoluteURL := resolveURL(uri, baseURL)
				if alreadyProxied(absoluteURL) {
					return match
				}
				// Subtitle renditions stay proxied even for native
				// clients: the backend fetches the blocked sidecar
				// hosts and converts ASS/SRT to WebVTT.
				learnPlaylistTarget(absoluteURL)
				if !megaSegmentHost(absoluteURL) && (needsProxyRewrite(absoluteURL) || headersJSON != "") {
					return fmt.Sprintf("URI=\"%s\"", proxyChild(absoluteURL))
				}
				return fmt.Sprintf("URI=\"%s\"", absoluteURL)
			})
			if strings.Contains(original, "METHOD=AES-128") {
				isEncrypted = true
				if match := regexp.MustCompile(`URI="([^"]+)"`).FindStringSubmatch(rewritten); len(match) >= 2 {
					encKeyURI = match[1]
				}
			}
			lines[i] = rewritten
			continue
		}

		// #EXTINF and other non-URI HLS tags, left unchanged
		if strings.HasPrefix(original, "#") {
			continue
		}

		// Skip empty lines
		if original == "" {
			continue
		}

		// Resolve child URLs exactly like a player (RFC 3986 against the
		// playlist URL): root-relative (/cdn/x), relative (seg.ts),
		// protocol-relative and absolute forms.
		absoluteURL := resolveURL(original, baseURL)
		if alreadyProxied(absoluteURL) {
			lines[i] = original
			continue
		}
		learnPlaylistTarget(absoluteURL)

		// If encrypted, insert per-segment KEY tag with file-number-based IV
		// ponytail: CDN uses file number as IV (not MEDIA-SEQUENCE), and the
		// playlist skips segments 2-3, so hls.js default MEDIA-SEQ IV is wrong.
		if isEncrypted && encKeyURI != "" {
			if matches := segmentNumRe.FindStringSubmatch(original); len(matches) >= 2 {
				num, _ := strconv.ParseInt(matches[1], 10, 64)
				iv := fmt.Sprintf("0x%032x", num)
				// hls.js indexes LevelKey by URI, same URI skips IV update.
				// Append segment number to force a separate LevelKey per segment.
				keyTag := fmt.Sprintf(`#EXT-X-KEY:METHOD=AES-128,URI="%s&sn=%d",IV=%s`, encKeyURI, num, iv)
				if megaSegmentHost(absoluteURL) {
					lines[i] = keyTag + "\n" + absoluteURL
				} else if headersJSON != "" || needsProxyRewrite(absoluteURL) {
					lines[i] = keyTag + "\n" + proxyChild(absoluteURL)
				} else {
					lines[i] = keyTag + "\n" + absoluteURL
				}
				continue
			}
		}

		// Subtitle segment lines always stay proxied (see the rendition
		// branch above): the backend must fetch the blocked sidecar hosts
		// and normalize ASS/SRT to WebVTT before the player sees them.
		lowerChild := strings.ToLower(absoluteURL)
		subtitleLeg := isSubtitleURL(lowerChild) || subtitleContentKind(lowerChild, "") != ""
		if !subtitleLeg && megaSegmentHost(absoluteURL) {
			lines[i] = absoluteURL
		} else if headersJSON != "" || needsProxyRewrite(absoluteURL) || subtitleLeg {
			lines[i] = proxyChild(absoluteURL)
		} else {
			lines[i] = absoluteURL
		}
	}

	result := strings.Join(lines, "\n")

	// VOD playlists without #EXT-X-ENDLIST cause hls.js to loop re-fetching.
	// Append it if missing, the CDN already returned the full segment list.
	if strings.Contains(result, "#EXT-X-PLAYLIST-TYPE:VOD") && !strings.Contains(result, "#EXT-X-ENDLIST") {
		result += "\n#EXT-X-ENDLIST"
	}

	return result
}

func needsProxyRewrite(rawURL string) bool {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return false
	}
	return !isAllowedProxyHost(parsed.Hostname()) || hasKnownRewriteKeys(rawURL)
}

// hasKnownRewriteKeys returns true for CDN hostnames that must be proxied even
// if they're on the allowlist, these are hosts where the player's direct
// request would be rejected at the CDN without custom headers or transport
// (e.g. uTLS-required hosts).
func hasKnownRewriteKeys(rawURL string) bool {
	lower := strings.ToLower(rawURL)
	return strings.Contains(lower, "flixcloud") ||
		strings.Contains(lower, "ninstream") ||
		strings.Contains(lower, "uwucdn") ||
		strings.Contains(lower, "owocdn") ||
		strings.Contains(lower, "kotocdn") ||
		strings.Contains(lower, "vivibebe") ||
		strings.Contains(lower, "wixmp") ||
		strings.Contains(lower, "anidb") ||
		strings.Contains(lower, "animegg") ||
		strings.Contains(lower, "nekostream") ||
		strings.Contains(lower, "watching.onl") ||
		strings.Contains(lower, "krussdomi") ||
		strings.Contains(lower, "mewstream") ||
		strings.Contains(lower, "megaplay") ||
		strings.Contains(lower, "fast4speed") ||
		strings.Contains(lower, "ans-bio-video") ||
		strings.Contains(lower, "185.237.106.79")
}

// resolveURL absolutizes a playlist child URI against the playlist URL
// per RFC 3986 (ResolveReference): root-relative (/cdn/x), relative
// (seg.ts), protocol-relative (//h/x) and absolute forms all resolve like
// a player resolves them. String concatenation got root-relative legs wrong
// (echovideo variant legs /cdn/<hash> became host/cdn//cdn/<hash>).
// isPlaylistBody reports whether raw bytes open with an HLS playlist
// signature. The proxy uses it to catch playlist legs that no URL or
// content-type hint identifies (query-suffixed masters, extension-less
// variant URLs, cloaked image/jpeg types), and to keep binary that trips
// a hint (token containing "m3u8") out of the playlist rewriter.
func isPlaylistBody(b []byte) bool {
	return bytes.HasPrefix(bytes.TrimSpace(b), []byte("#EXTM3U"))
}

// playlistAction is how the isHLS branch must treat one upstream response.
type playlistAction int

const (
	// playlistServe: a whole playlist, cache the raw bytes and rewrite.
	playlistServe playlistAction = iota
	// playlistMedia: a media body behind a playlist-looking URL, stream it
	// through the normal opaque media path instead.
	playlistMedia
	// playlistReject: error text or a truncated playlist, clean 502.
	playlistReject
)

// classifyPlaylistResponse decides the fate of an upstream response inside
// the HLS branch.
//
// The important case is 206: extension-less playlist legs (ReCloud's
// /p?t=...) don't match the ".m3u8" Range-forwarding exclusion, so a player
// that ranges every request gets its ranged playlist upstream-answered with
// 206. bytes=0- carries the COMPLETE playlist and must be served, answering
// 502 here (the old behavior) failed every ranged playlist fetch the moment
// the 45 s VOD cache went cold and stopped playback mid-video. Anything
// short of the full file is never rewritten: half a playlist would produce
// fake URLs, and a media body falls through to the 206 passthrough.
func classifyPlaylistResponse(status int, contentRange string, body []byte) playlistAction {
	switch {
	case status == http.StatusPartialContent:
		if !isPlaylistBody(body) {
			return playlistMedia
		}
		if partialCoversWhole(contentRange, len(body)) {
			return playlistServe
		}
		return playlistReject
	case status != http.StatusOK:
		return playlistReject
	case !isPlaylistBody(body):
		return playlistMedia
	default:
		return playlistServe
	}
}

// partialCoversWhole reports whether a 206 Content-Range describes the whole
// resource: "bytes 0-1088/1089" with start 0, end n-1 and total n equal to
// the received length. Only such a response may be cached and rewritten as a
// full playlist.
func partialCoversWhole(contentRange string, n int) bool {
	spec, ok := strings.CutPrefix(contentRange, "bytes ")
	if !ok {
		return false
	}
	span, total, ok := strings.Cut(spec, "/")
	if !ok {
		return false
	}
	start, end, ok := strings.Cut(span, "-")
	if !ok {
		return false
	}
	totalN, err := strconv.Atoi(total)
	if err != nil || totalN != n {
		return false
	}
	startN, err := strconv.Atoi(start)
	if err != nil || startN != 0 {
		return false
	}
	endN, err := strconv.Atoi(end)
	return err == nil && endN == n-1
}

func resolveURL(uri, baseURL string) string {
	if strings.HasPrefix(uri, "http") {
		return uri
	}
	if strings.HasPrefix(uri, "//") {
		return "https:" + uri
	}
	base, err := url.Parse(baseURL)
	if err != nil {
		return uri
	}
	if ref, err := url.Parse(uri); err == nil {
		return base.ResolveReference(ref).String()
	}
	return uri
}
