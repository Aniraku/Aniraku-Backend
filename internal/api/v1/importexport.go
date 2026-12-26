package v1

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Aniraku/Aniraku-Backend/internal/auth"
)

// Import / Export of library lists between Aniraku and the user's
// connected MAL / AniList accounts. Both directions reuse the OAuth
// tokens stored by the sync feature (Settings → Library Sync).
//
//	import = pull provider list → Aniraku bookmarks + watch_history +
//	         episode_ratings (progress, status and scores are merged in:
//	         provider episodes advance Aniraku's max episode and RECONCILE
//	         import-synthesized rows down to the provider's count, a
//	         re-import makes local progress exactly match the source,
//	         provider scores only fill titles with no local ratings)
//	export = push Aniraku favorites → provider library, writing progress
//	         (num_watched_episodes), list status (all six AniList states:
//	         CURRENT/PLANNING/COMPLETED/PAUSED/DROPPED/REPEATING, MAL's
//	         closest mapping) and score in a single per-title write.
//
// Statuses live on the bookmark row (`status` column, canonical
// uppercase): import persists the provider's status per title, local
// watch events advance it (PLANNING → CURRENT → COMPLETED, post-
// completion watches → REPEATING), and export writes it back, so a
// round trip preserves the user's list phases exactly. Rows predating
// the column fall back to the legacy derivation (completed from watch
// history, else watching/CURRENT).
// Planning-only titles import as bookmarks with no watch rows.
//
// All endpoints are idempotent (upsert) and capped so a single request
// stays well inside provider rate limits and the platform's timeout.

const (
	importExportCap = 150 // max titles per request
	importBatchSize = 200 // supabase rows per POST
	// importWatchBatch / importMaxWatchRows size the watch-history
	// synthesis: one POST carries up to 500 rows and a single import may
	// create up to 8000. The old 2000-row budget was smaller than one
	// large title plus a modest list (One Piece alone is ~1100 rows), so
	// the whole-loop break starved the remaining titles, in random map
	// order, of episode progress AND scores. Budget exhaustion now only
	// stops row synthesis; every title still gets its score processed,
	// and a re-run continues from each title's real local max.
	importWatchBatch   = 500
	importMaxWatchRows = 8000
	// watchPageSize / watchIDChunk bound each watch-history GET: rows for
	// at most watchIDChunk titles (an anime_id=in.(...) filter keeps the
	// URL far under header limits) per page, watchPageSize rows a page,
	// paged with a cursor until a page comes back empty. Supabase clamps
	// any single response, and the old shared timestamp-descending window
	// silently dropped every title outside it, those titles then exported
	// progress 0 and never advanced the provider.
	watchPageSize  = 1000
	watchIDChunk   = 400
	exportWriteCap = 60 // max provider writes per export (bounds request time)
	// exportTimeBudget hard-stops an export's write loop so the JSON response
	// is always on its way well before Cloudflare's 100s proxied-request
	// ceiling (api.aniraku.tech sits behind Cloudflare). The old 150s budget
	// could outlive the edge timeout, producing an HTML 524 with no CORS
	// headers; the browser then reported a generic "Export failed". Past the
	// budget the handler responds with limited=true and the client re-runs to
	// continue where it left off.
	exportTimeBudget = 45 * time.Second
	// exportPrefetchBudget bounds the parallel pre-write fetches (id
	// mapping/meta, watch history, scores, remote list state). Before this,
	// the sequential pre-fetch ran unbounded outside the write budget: a
	// slow MAL list paging or watch-history scan ate the whole 45s, the
	// write loop exited with exported=0/limited=true, and the client's
	// re-run repeated the identical pre-fetch forever. Optional fetches
	// that miss the deadline degrade to their existing fallbacks (partial
	// remote state, watch flags).
	exportPrefetchBudget = 15 * time.Second
	// malRemoteCacheTTL bounds reuse of a fetched MAL remote-list snapshot
	// across the client's chunked re-runs (same title set every chunk).
	// Successful writes update the cached entry in place, so later chunks
	// diff against our own writes without re-paging the whole MAL list.
	malRemoteCacheTTL  = 60 * time.Second
	viewerIDCacheTTL   = 30 * time.Minute
	fullEpisodeSeconds = 1440 // synthetic progress/duration for imported eps (24 min)
	// AniList now enforces 30 req/min per token/IP. Exports stay at 10
	// requests/min (one request every 6s, 3x headroom under the ceiling)
	// with up to exportAniListBatchSize title mutations packed into each
	// write request via GraphQL aliases, up to ~100 titles/min of
	// throughput while spending only 10 req/min of the budget.
	exportAniListRequestInterval = 6 * time.Second
	exportAniListBatchSize       = 10
)

// requireProviderToken returns the user's stored token for a provider,
// refreshing it first if it is near expiry. The refreshed token is
// persisted so callers never operate on stale credentials.
func (h *Handlers) requireProviderToken(ctx context.Context, userID, provider string) (syncProviderToken, error) {
	tokens, err := h.loadSyncTokens(ctx, userID)
	if err != nil {
		return syncProviderToken{}, err
	}
	token, ok := tokens[provider]
	if !ok || token.AccessToken == "" {
		return syncProviderToken{}, fmt.Errorf("%s is not connected, connect it in Settings first", provider)
	}

	// Refresh when the token is within 5 minutes of expiring or already stale.
	if token.ExpiresAt > 0 && time.Now().Unix() > token.ExpiresAt-300 {
		var refreshed syncProviderToken
		switch provider {
		case "mal":
			refreshed, err = h.refreshMALToken(ctx, token)
		case "anilist":
			refreshed, err = h.refreshAniListToken(ctx, token)
		}
		if err == nil {
			token = refreshed
			_ = h.saveSyncToken(ctx, userID, provider, refreshed)
		} else {
			h.log.Warn().Err(err).Str("provider", provider).Msg("import/export: token refresh failed, using stored token")
		}
	}
	return token, nil
}

// importFavoriteDiff inserts only the ids not already in the user's
// bookmarks, returning (newly inserted, already present, fresh ids).
// Import stays idempotent while the UI can show what actually changed.
// Fresh rows carry their provider status (statuses map, canonical);
// existing rows keep whatever status they already have (status backfill
// for those lives in runProviderImport).
func (h *Handlers) importFavoriteDiff(ctx context.Context, userID string, ids []int, statuses map[int]string) (int, int, []int, error) {
	if len(ids) == 0 {
		return 0, 0, nil, nil
	}
	existing, err := h.loadUserFavorites(ctx, userID)
	if err != nil {
		return 0, 0, nil, err
	}
	have := make(map[int]bool, len(existing))
	for _, id := range existing {
		have[id] = true
	}
	fresh := make([]int, 0, len(ids))
	already := 0
	for _, id := range ids {
		if have[id] {
			already++
		} else {
			fresh = append(fresh, id)
		}
	}
	meta, err := h.fetchMediaMeta(ctx, fresh)
	if err != nil {
		h.log.Warn().Err(err).Msg("import: media metadata fetch failed, importing with fallback titles")
	}
	inserted, err := h.insertBookmarks(ctx, userID, fresh, meta, statuses)
	if err != nil {
		return 0, already, fresh, err
	}
	return inserted, already, fresh, nil
}

// mediaMeta holds the display fields the UI needs for a bookmarked title.
type mediaMeta struct {
	title    string
	image    string
	episodes int  // known total episode count, 0 = unknown
	finished bool // AniList says the series ended (status FINISHED)
}

// providerEntry is a normalized provider list entry, keyed by AniList ID.
// Canonical list statuses (AniList vocabulary, uppercase). providerEntry
// and anilistListState carry these; provider wire formats convert at the
// edges (normalize* on read, statusFor* on write).
const (
	listCurrent   = "CURRENT"
	listPlanning  = "PLANNING"
	listCompleted = "COMPLETED"
	listPaused    = "PAUSED"
	listDropped   = "DROPPED"
	listRepeating = "REPEATING"
)

// Status is canonical (CURRENT | PLANNING | COMPLETED | PAUSED |
// DROPPED | REPEATING).
type providerEntry struct {
	AnimeID  int
	Progress int
	Score    int // 1-10, 0 = no score
	Status   string
	Total    int // known total episodes, 0 = unknown
}

func normalizeMALStatus(s string) string {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "completed":
		return listCompleted
	case "watching":
		return listCurrent
	case "on_hold":
		return listPaused
	case "dropped":
		return listDropped
	case "plan_to_watch":
		return listPlanning
	default:
		return listCurrent
	}
}

func normalizeAniListStatus(s string) string {
	// REPEATING is preserved (not folded into CURRENT) so rewatch state
	// survives import → export round trips.
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case listCompleted:
		return listCompleted
	case listRepeating:
		return listRepeating
	case listCurrent:
		return listCurrent
	case listPaused:
		return listPaused
	case listDropped:
		return listDropped
	case listPlanning:
		return listPlanning
	default:
		return listCurrent
	}
}

// statusForMAL maps a canonical status to the MAL my_list_status value
// (MAL has no rewatching flag, REPEATING rides as `watching` with the
// episode progress intact).
func statusForMAL(status string) string {
	switch status {
	case listCompleted:
		return "completed"
	case listPaused:
		return "on_hold"
	case listDropped:
		return "dropped"
	case listPlanning:
		return "plan_to_watch"
	default:
		return "watching"
	}
}

// anilistScoreToTen converts an AniList MediaList.score value (which is
// formatted per the viewer's scoreFormat) to a 1-10 Aniraku score.
// Returns 0 when there is no score.
func anilistScoreToTen(score float64, format string) int {
	if score <= 0 {
		return 0
	}
	var ten float64
	switch strings.ToUpper(strings.TrimSpace(format)) {
	case "POINT_100":
		ten = score / 10
	case "POINT_5":
		ten = score * 2
	case "POINT_3":
		ten = score * 10 / 3
	default: // POINT_10, POINT_10_DECIMAL, unknown
		ten = score
	}
	s := int(ten + 0.5)
	if s < 1 {
		s = 1
	}
	if s > 10 {
		s = 10
	}
	return s
}

// animeWatchProgress is the per-title fold of a user's watch_history rows.
type animeWatchProgress struct {
	Episode     int  // highest FINISHED episode, the count MAL/AniList store as watched
	Progress    int  // seconds watched on the newest row (display/debug)
	Completed   bool // the newest row itself was fully watched
	MaxRow      int  // highest episode row present, finished or not (import merge guard)
	RealEpisode int  // highest FINISHED episode with real player evidence (import rows are exactly 1440/1440)
}

// fetchMediaMeta resolves AniList IDs to title + cover image + episode
// total in batched GraphQL round trips so imported rows render properly
// in the UI and completion can be derived from the episode total. Batches
// run in parallel: at the 150-title export cap this is 3 chunks instead of
// 3 sequential round trips.
func (h *Handlers) fetchMediaMeta(ctx context.Context, anilistIDs []int) (map[int]mediaMeta, error) {
	meta, _, err := h.fetchMediaMetaAndMALIDs(ctx, anilistIDs)
	return meta, err
}

// fetchMediaMetaAndMALIDs fetches, in ONE parallel-batched Page query per
// 50 titles, both the media meta fetchMediaMeta returns and the
// AniList→MAL ID mapping resolveAniListIDsToMAL used to fetch separately.
// ExportMAL previously paid for both (6 sequential round trips at cap);
// the merged fetch pays 3 parallel ones and, via anilistClient's 5-minute
// response cache, near-zero on the client's chunked re-runs.
func (h *Handlers) fetchMediaMetaAndMALIDs(ctx context.Context, anilistIDs []int) (map[int]mediaMeta, map[int]int, error) {
	meta := make(map[int]mediaMeta, len(anilistIDs))
	mapped := make(map[int]int, len(anilistIDs))
	if len(anilistIDs) == 0 {
		return meta, mapped, nil
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type batchResult struct {
		meta map[int]mediaMeta
		mal  map[int]int
		err  error
	}
	ch := make(chan batchResult, len(anilistIDs)/50+1)
	launched := 0
	for start := 0; start < len(anilistIDs); start += 50 {
		end := start + 50
		if end > len(anilistIDs) {
			end = len(anilistIDs)
		}
		launched++
		go func(ids []int) {
			query := `query ($ids: [Int]) {
				Page(perPage: 50) {
					media(id_in: $ids, type: ANIME) {
						id
						idMal
						episodes
						status
						title { romaji english }
						coverImage { medium }
					}
				}
			}`
			raw, err := h.anilistClient.do(ctx, query, map[string]any{"ids": ids})
			if err != nil {
				ch <- batchResult{err: err}
				return
			}
			var out struct {
				Data struct {
					Page struct {
						Media []struct {
							ID       int    `json:"id"`
							IDMal    int    `json:"idMal"`
							Episodes *int   `json:"episodes"`
							Status   string `json:"status"`
							Title    struct {
								Romaji  string `json:"romaji"`
								English string `json:"english"`
							} `json:"title"`
							CoverImage struct {
								Medium string `json:"medium"`
							} `json:"coverImage"`
						} `json:"media"`
					} `json:"Page"`
				} `json:"data"`
			}
			if err := json.Unmarshal(raw, &out); err != nil {
				ch <- batchResult{err: err}
				return
			}
			bm := make(map[int]mediaMeta, len(out.Data.Page.Media))
			bmal := make(map[int]int, len(out.Data.Page.Media))
			for _, m := range out.Data.Page.Media {
				if m.ID <= 0 {
					continue
				}
				title := m.Title.English
				if title == "" {
					title = m.Title.Romaji
				}
				if title == "" {
					title = fmt.Sprintf("Anime %d", m.ID)
				}
				total := 0
				if m.Episodes != nil && *m.Episodes > 0 {
					total = *m.Episodes
				}
				bm[m.ID] = mediaMeta{
					title:    title,
					image:    m.CoverImage.Medium,
					episodes: total,
					finished: strings.EqualFold(m.Status, "FINISHED"),
				}
				if m.IDMal > 0 {
					bmal[m.ID] = m.IDMal
				}
			}
			ch <- batchResult{meta: bm, mal: bmal}
		}(anilistIDs[start:end])
	}
	var firstErr error
	for i := 0; i < launched; i++ {
		r := <-ch
		if r.err != nil {
			if firstErr == nil {
				firstErr = r.err
				cancel()
			}
			continue
		}
		for id, m := range r.meta {
			meta[id] = m
		}
		for id, mid := range r.mal {
			mapped[id] = mid
		}
	}
	if firstErr != nil {
		return nil, nil, firstErr
	}
	return meta, mapped, nil
}

// insertBookmarks upserts bookmark rows with their canonical list status
// and known episode total. Projects predating the `status` /
// `total_episodes` columns answer the first write with a column error,
// fall back to the legacy shape so import still lands (statuses apply on
// the next import after the column migration).
func (h *Handlers) insertBookmarks(ctx context.Context, userID string, ids []int, meta map[int]mediaMeta, statuses map[int]string) (int, error) {
	inserted := 0
	for start := 0; start < len(ids); start += importBatchSize {
		end := start + importBatchSize
		if end > len(ids) {
			end = len(ids)
		}
		rows := make([]map[string]any, 0, end-start)
		legacy := make([]map[string]any, 0, end-start)
		for _, id := range ids[start:end] {
			m := meta[id]
			title := m.title
			if title == "" {
				title = fmt.Sprintf("Anime %d", id)
			}
			status := statuses[id]
			if !isCanonicalStatus(status) {
				status = listCurrent
			}
			base := map[string]any{
				"user_id":  userID,
				"anime_id": id,
				"title":    title,
				"image":    m.image,
				"added_at": time.Now().UnixMilli(),
			}
			legacy = append(legacy, base)
			full := map[string]any{
				"user_id":        userID,
				"anime_id":       id,
				"title":          title,
				"image":          m.image,
				"added_at":       base["added_at"],
				"status":         status,
				"total_episodes": m.episodes,
			}
			rows = append(rows, full)
		}
		if err := h.postBookmarkRows(ctx, rows); err != nil {
			if !isMissingColumnMessage(err) {
				return inserted, err
			}
			if lerr := h.postBookmarkRows(ctx, legacy); lerr != nil {
				return inserted, lerr
			}
		}
		inserted += end - start
	}
	return inserted, nil
}

func (h *Handlers) postBookmarkRows(ctx context.Context, rows []map[string]any) error {
	raw, _ := json.Marshal(rows)
	resp, err := h.supabaseRequest(ctx, "POST",
		"/rest/v1/bookmarks?on_conflict=user_id,anime_id",
		bytes.NewReader(raw),
		map[string]string{"Prefer": "resolution=merge-duplicates,return=minimal"})
	if err != nil {
		return err
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return fmt.Errorf("bookmarks insert returned %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	return nil
}

// isMissingColumnMessage reports a PostgREST unknown-column failure so
// callers can retry against the legacy schema.
func isMissingColumnMessage(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "column") &&
		(strings.Contains(msg, "does not exist") ||
			strings.Contains(msg, "could not find") ||
			strings.Contains(msg, "pgrst204"))
}

func isCanonicalStatus(s string) bool {
	switch s {
	case listCurrent, listPlanning, listCompleted, listPaused, listDropped, listRepeating:
		return true
	default:
		return false
	}
}

func (h *Handlers) loadUserFavorites(ctx context.Context, userID string) ([]int, error) {
	resp, err := h.supabaseRequest(ctx, "GET",
		"/rest/v1/bookmarks?select=anime_id&user_id=eq."+encodePath(userID)+"&limit=500",
		nil, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("bookmarks fetch returned %s", resp.Status)
	}
	var rows []struct {
		AnimeID int `json:"anime_id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&rows); err != nil {
		return nil, err
	}
	ids := make([]int, 0, len(rows))
	seen := map[int]bool{}
	for _, r := range rows {
		if r.AnimeID > 0 && !seen[r.AnimeID] {
			seen[r.AnimeID] = true
			ids = append(ids, r.AnimeID)
		}
	}
	return ids, nil
}

// loadUserBookmarkStatus returns the stored canonical list status and the
// stored episode total per anime. The totals give exports a fallback when
// the live AniList meta has none (episodes: null on airing shows).
// Unknown rows (and projects predating the `status` / `total_episodes`
// columns) are absent, callers fall back to watch-derived targeting.
// Never fails the export: schema errors yield empty maps.
func (h *Handlers) loadUserBookmarkStatus(ctx context.Context, userID string) (map[int]string, map[int]int) {
	resp, err := h.supabaseRequest(ctx, "GET",
		"/rest/v1/bookmarks?select=anime_id,status,total_episodes&user_id=eq."+encodePath(userID)+"&limit=2000",
		nil, nil)
	if err != nil {
		return map[int]string{}, map[int]int{}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return map[int]string{}, map[int]int{}
	}
	var rows []struct {
		AnimeID       int     `json:"anime_id"`
		Status        *string `json:"status"`
		TotalEpisodes *int    `json:"total_episodes"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&rows); err != nil {
		return map[int]string{}, map[int]int{}
	}
	statuses := make(map[int]string, len(rows))
	totals := make(map[int]int, len(rows))
	for _, r := range rows {
		if r.AnimeID <= 0 {
			continue
		}
		if r.Status != nil && isCanonicalStatus(*r.Status) {
			statuses[r.AnimeID] = *r.Status
		}
		if r.TotalEpisodes != nil && *r.TotalEpisodes > 0 {
			totals[r.AnimeID] = *r.TotalEpisodes
		}
	}
	return statuses, totals
}

// noEvidencePlanningFix reports whether a provider row with no local
// evidence (never watched, no stored status) should be re-planned instead
// of skipped: "watching with zero episodes" is the exact artifact old
// Aniraku exports left on every favorited title (status watching, episode
// count omitted), watching-through always carries at least episode 1.
func noEvidencePlanningFix(remoteStatus string, remoteProgress int, wantStatus string) bool {
	return remoteStatus == listCurrent && remoteProgress == 0 && wantStatus == listPlanning
}

// exportProgress resolves the episode count an export may write for a
// title, and whether it needs writing at all.
//
//   - PLANNING always exports 0: planning means nothing has been watched,
//     so a provider carrying a count on a planning entry is stale export
//     damage (the plan_to_watch-with-full-progress artifact).
//   - No local rows, or rows but nothing finished: Aniraku has no finished
//     evidence, keep the provider's own progress untouched (write=false).
//   - Local count above the provider's: only REAL player evidence may RAISE
//     a provider. Import-synthesized rows are mirrors of whatever the
//     provider said once, pushing them back up would re-inflate a
//     provider that is now correct (the 12/12-over-your-correct-6 bug).
//   - Otherwise the local count stands: a reconciled import makes local
//     history the curated truth, which is how a corrupted provider count
//     (MAL inflated by old exports) is healed back down.
func exportProgress(state animeWatchProgress, stored string, remote int) (num int, write bool) {
	if stored == listPlanning {
		return 0, true
	}
	if state.MaxRow == 0 || state.Episode == 0 {
		return remote, false
	}
	if state.Episode > remote {
		if state.RealEpisode > remote {
			return state.RealEpisode, true
		}
		return remote, false
	}
	return state.Episode, true
}

// wantExportStatus resolves the export target: the stored bookmark status
// when present, else watch-derived targeting, finished the whole series
// → COMPLETED, watched anything but not finished → CURRENT, favorited but
// never watched → PLANNING. The old fallback marked every unwatched
// favorite CURRENT, which rewrote MAL plan_to_watch entries to watching.
func wantExportStatus(stored string, state animeWatchProgress, done bool) string {
	if isCanonicalStatus(stored) {
		return stored
	}
	if done {
		return listCompleted
	}
	if state.MaxRow > 0 {
		return listCurrent
	}
	return listPlanning
}

// watchHistoryRow is one watch_history record as read by fetchWatchProgress.
type watchHistoryRow struct {
	AnimeID  int     `json:"anime_id"`
	Episode  int     `json:"episode_number"`
	Progress float64 `json:"progress"`
	Duration float64 `json:"duration"`
}

// watchHistoryPath builds one page of a user's watch rows for a slice of
// titles. The ordering is part of the contract: anime_id ASC,
// episode_number DESC makes (anime_id, episode_number) a unique, fully
// deterministic sort key, so offset paging can never skip or repeat rows,
// even while the user keeps watching.
func watchHistoryPath(userID string, ids []int, offset int) string {
	strs := make([]string, 0, len(ids))
	for _, id := range ids {
		if id > 0 {
			strs = append(strs, strconv.Itoa(id))
		}
	}
	return "/rest/v1/watch_history?select=anime_id,episode_number,progress,duration&user_id=eq." +
		encodePath(userID) + "&anime_id=in.(" + strings.Join(strs, ",") +
		")&order=anime_id.asc,episode_number.desc&limit=" + strconv.Itoa(watchPageSize) +
		"&offset=" + strconv.Itoa(offset)
}

// foldWatchRows folds rows into acc. Row order does not matter: MaxRow is
// a max, Progress/Completed always describe the row at MaxRow, and Episode
// is the highest row that finished (>=95% of duration). Episode is what
// providers count as "episodes watched", a title the user merely opened
// (say, jumped into episode 50 for ten seconds) must not export progress
// 50 when only episodes 1-11 are actually finished.
func foldWatchRows(acc map[int]animeWatchProgress, rows []watchHistoryRow) {
	for _, row := range rows {
		if row.AnimeID <= 0 || row.Episode <= 0 {
			continue
		}
		finished := row.Duration > 0 && row.Progress >= row.Duration*0.95
		// Import-synthesized rows are written as exactly
		// fullEpisodeSeconds/fullEpisodeSeconds; real player rows carry
		// media-derived float durations and a real watched position.
		synthetic := row.Progress == fullEpisodeSeconds && row.Duration == fullEpisodeSeconds
		st := acc[row.AnimeID] // zero value = unseen; seen titles always have MaxRow >= 1
		if row.Episode > st.MaxRow {
			st.MaxRow = row.Episode
			st.Progress = int(row.Progress)
			st.Completed = finished
		}
		if finished && row.Episode > st.Episode {
			st.Episode = row.Episode
		}
		if finished && !synthetic && row.Episode > st.RealEpisode {
			st.RealEpisode = row.Episode
		}
		acc[row.AnimeID] = st
	}
}

// fetchWatchProgress reads the watch rows of exactly the given titles and
// folds them per title (see foldWatchRows). The old loaders read one shared
// timestamp-descending window across ALL titles, Supabase clamps a single
// response, so every title outside the newest window silently exported
// progress 0 and imports re-synthesized rows over real history.
// Import uses MaxRow to only ever advance local history; export uses
// Episode/Completed as the provider-facing progress. Any fetch failure
// returns an error, import then skips progress entirely (a blind upsert
// would overwrite real rows) and export reports it and continues without.
func (h *Handlers) fetchWatchProgress(ctx context.Context, userID string, ids []int) (map[int]animeWatchProgress, error) {
	out := make(map[int]animeWatchProgress, len(ids))
	seen := make(map[int]bool, len(ids))
	uniq := make([]int, 0, len(ids))
	for _, id := range ids {
		if id > 0 && !seen[id] {
			seen[id] = true
			uniq = append(uniq, id)
		}
	}
	if len(uniq) == 0 {
		return out, nil
	}
	// Paging runs per 50-title group in parallel (concurrency capped): the
	// groups partition the ID set, so local folds merge by assignment with
	// no overlap semantics to reconcile. Cursor paging inside a group
	// still advances by rows actually returned, so a server-side clamp
	// smaller than watchPageSize cannot skip rows. Sequential paging of a
	// full chunk serialized every page of every title (One Piece alone is
	// ~1100 rows) behind one request at a time.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type chunkResult struct {
		progress map[int]animeWatchProgress
		err      error
	}
	sem := make(chan struct{}, 4)
	ch := make(chan chunkResult, len(uniq)/50+1)
	launched := 0
	for start := 0; start < len(uniq); start += 50 {
		end := start + 50
		if end > len(uniq) {
			end = len(uniq)
		}
		launched++
		go func(chunk []int) {
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				ch <- chunkResult{err: ctx.Err()}
				return
			}
			local := make(map[int]animeWatchProgress, len(chunk))
			offset := 0
			for {
				resp, err := h.supabaseRequest(ctx, "GET", watchHistoryPath(userID, chunk, offset), nil, nil)
				if err != nil {
					ch <- chunkResult{err: err}
					return
				}
				if resp.StatusCode != http.StatusOK {
					resp.Body.Close()
					ch <- chunkResult{err: fmt.Errorf("watch history fetch returned %s", resp.Status)}
					return
				}
				var rows []watchHistoryRow
				err = json.NewDecoder(resp.Body).Decode(&rows)
				resp.Body.Close()
				if err != nil {
					ch <- chunkResult{err: err}
					return
				}
				foldWatchRows(local, rows)
				if len(rows) == 0 {
					break
				}
				offset += len(rows)
			}
			ch <- chunkResult{progress: local}
		}(uniq[start:end])
	}
	var firstErr error
	for i := 0; i < launched; i++ {
		r := <-ch
		if r.err != nil {
			if firstErr == nil {
				firstErr = r.err
				cancel()
			}
			continue
		}
		for id, st := range r.progress {
			out[id] = st
		}
	}
	if firstErr != nil {
		return nil, firstErr
	}
	return out, nil
}

// trimSyntheticWatchRows deletes import-synthesized watch rows (exactly
// fullEpisodeSeconds progress AND duration) above the provider's current
// episode count. Real player rows carry media-derived values and are
// never touched. Returns how many rows were removed.
func (h *Handlers) trimSyntheticWatchRows(ctx context.Context, userID string, animeID, keep int) (int, error) {
	resp, err := h.supabaseRequest(ctx, "DELETE",
		"/rest/v1/watch_history?user_id=eq."+encodePath(userID)+
			"&anime_id=eq."+strconv.Itoa(animeID)+
			"&episode_number=gt."+strconv.Itoa(keep)+
			"&progress=eq."+strconv.Itoa(fullEpisodeSeconds)+
			"&duration=eq."+strconv.Itoa(fullEpisodeSeconds),
		nil, map[string]string{"Prefer": "return=representation"})
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
		return 0, fmt.Errorf("watch history trim returned %s", resp.Status)
	}
	var rows []struct {
		Episode int `json:"episode_number"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&rows) // 204 = nothing deleted
	return len(rows), nil
}

// maxWatchEpisode returns the highest episode number still present for a
// title after a trim, so the merge continues from the real remaining
// history. ok=false means the refresh failed (caller keeps the old max).
func (h *Handlers) maxWatchEpisode(ctx context.Context, userID string, animeID int) (int, bool) {
	resp, err := h.supabaseRequest(ctx, "GET",
		"/rest/v1/watch_history?select=episode_number&user_id=eq."+encodePath(userID)+
			"&anime_id=eq."+strconv.Itoa(animeID)+
			"&order=episode_number.desc&limit=1", nil, nil)
	if err != nil {
		return 0, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, false
	}
	var rows []struct {
		Episode int `json:"episode_number"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&rows); err != nil {
		return 0, false
	}
	if len(rows) == 0 {
		return 0, true // every row for this title is gone
	}
	return rows[0].Episode, true
}

// insertWatchHistoryRows upserts synthetic fully-watched episode rows
// (progress == duration, so exports read them back as completed).
func (h *Handlers) insertWatchHistoryRows(ctx context.Context, userID string, rows []map[string]any) error {
	for start := 0; start < len(rows); start += importWatchBatch {
		end := start + importWatchBatch
		if end > len(rows) {
			end = len(rows)
		}
		raw, _ := json.Marshal(rows[start:end])
		resp, err := h.supabaseRequest(ctx, "POST",
			"/rest/v1/watch_history?on_conflict=user_id,anime_id,episode_number",
			bytes.NewReader(raw),
			map[string]string{"Prefer": "resolution=merge-duplicates,return=minimal"})
		if err != nil {
			return err
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
			return fmt.Errorf("watch history insert returned %s", resp.Status)
		}
	}
	return nil
}

// loadRatedAnime returns the set of anime IDs that already have at least
// one episode rating, so imports fill scores without overwriting locals.
func (h *Handlers) loadRatedAnime(ctx context.Context, userID string, animeIDs []int) (map[int]bool, error) {
	rated := map[int]bool{}
	if len(animeIDs) == 0 {
		return rated, nil
	}
	strIDs := make([]string, 0, len(animeIDs))
	for _, id := range animeIDs {
		if id > 0 {
			strIDs = append(strIDs, strconv.Itoa(id))
		}
	}
	for start := 0; start < len(strIDs); start += 100 {
		end := start + 100
		if end > len(strIDs) {
			end = len(strIDs)
		}
		resp, err := h.supabaseRequest(ctx, "GET",
			"/rest/v1/episode_ratings?select=anime_id&user_id=eq."+encodePath(userID)+
				"&anime_id=in.("+strings.Join(strIDs[start:end], ",")+")&limit=5000",
			nil, nil)
		if err != nil {
			return rated, err
		}
		var rows []struct {
			AnimeID int `json:"anime_id"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&rows); err != nil {
			resp.Body.Close()
			return rated, err
		}
		resp.Body.Close()
		for _, r := range rows {
			if r.AnimeID > 0 {
				rated[r.AnimeID] = true
			}
		}
	}
	return rated, nil
}

func (h *Handlers) insertEpisodeRatings(ctx context.Context, userID string, rows []map[string]any) error {
	for start := 0; start < len(rows); start += importBatchSize {
		end := start + importBatchSize
		if end > len(rows) {
			end = len(rows)
		}
		raw, _ := json.Marshal(rows[start:end])
		resp, err := h.supabaseRequest(ctx, "POST",
			"/rest/v1/episode_ratings?on_conflict=user_id,anime_id,episode_number",
			bytes.NewReader(raw),
			map[string]string{"Prefer": "resolution=merge-duplicates,return=minimal"})
		if err != nil {
			return err
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
			return fmt.Errorf("episode ratings insert returned %s", resp.Status)
		}
	}
	return nil
}

// loadUserAnimeScores averages per-episode ratings into a 1-10 anime
// score per title so exports can write scores alongside progress. Scoped
// to the requested titles and paged (same windowing problem as watch
// history: one shared limit= window dropped scores of older titles, so
// their ratings never reached the provider).
func (h *Handlers) loadUserAnimeScores(ctx context.Context, userID string, ids []int) (map[int]int, error) {
	scores := map[int]int{}
	seen := make(map[int]bool, len(ids))
	uniq := make([]int, 0, len(ids))
	for _, id := range ids {
		if id > 0 && !seen[id] {
			seen[id] = true
			uniq = append(uniq, id)
		}
	}
	if len(uniq) == 0 {
		return scores, nil
	}
	// Chunks page in parallel (capped concurrency); chunks partition the
	// ID set, so per-chunk averages merge by assignment.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type chunkResult struct {
		averages map[int]int
		err      error
	}
	sem := make(chan struct{}, 4)
	ch := make(chan chunkResult, len(uniq)/100+1)
	launched := 0
	for start := 0; start < len(uniq); start += 100 {
		end := start + 100
		if end > len(uniq) {
			end = len(uniq)
		}
		chunk := uniq[start:end]
		launched++
		go func() {
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				ch <- chunkResult{err: ctx.Err()}
				return
			}
			strIDs := make([]string, 0, len(chunk))
			for _, id := range chunk {
				strIDs = append(strIDs, strconv.Itoa(id))
			}
			sum := map[int]int{}
			count := map[int]int{}
			offset := 0
			for {
				resp, err := h.supabaseRequest(ctx, "GET",
					"/rest/v1/episode_ratings?select=anime_id,score&user_id=eq."+encodePath(userID)+
						"&anime_id=in.("+strings.Join(strIDs, ",")+")&limit="+strconv.Itoa(watchPageSize)+
						"&offset="+strconv.Itoa(offset),
					nil, nil)
				if err != nil {
					ch <- chunkResult{err: err}
					return
				}
				if resp.StatusCode != http.StatusOK {
					resp.Body.Close()
					ch <- chunkResult{err: fmt.Errorf("ratings fetch returned %s", resp.Status)}
					return
				}
				var rows []struct {
					AnimeID int `json:"anime_id"`
					Score   int `json:"score"`
				}
				err = json.NewDecoder(resp.Body).Decode(&rows)
				resp.Body.Close()
				if err != nil {
					ch <- chunkResult{err: err}
					return
				}
				for _, r := range rows {
					if r.AnimeID > 0 && r.Score >= 1 && r.Score <= 10 {
						sum[r.AnimeID] += r.Score
						count[r.AnimeID]++
					}
				}
				if len(rows) == 0 {
					break
				}
				offset += len(rows)
			}
			averages := make(map[int]int, len(count))
			for id, n := range count {
				avg := (sum[id] + n/2) / n
				if avg < 1 {
					avg = 1
				}
				if avg > 10 {
					avg = 10
				}
				averages[id] = avg
			}
			ch <- chunkResult{averages: averages}
		}()
	}
	var firstErr error
	for i := 0; i < launched; i++ {
		r := <-ch
		if r.err != nil {
			if firstErr == nil {
				firstErr = r.err
				cancel()
			}
			continue
		}
		for id, avg := range r.averages {
			scores[id] = avg
		}
	}
	if firstErr != nil {
		return map[int]int{}, firstErr
	}
	return scores, nil
}

// runProviderImport merges normalized provider entries into Aniraku:
// bookmarks for every title, watch_history rows that advance the local
// max episode and reconcile import-synthesized rows down to the
// provider's count, and scores only for titles with no local ratings.
// Returns (imported, already, episodesAdded, scoresAdded, statuses,
// statusesUpdated, syntheticRowsTrimmed, limited).
func (h *Handlers) runProviderImport(ctx context.Context, userID string, entries []providerEntry, meta map[int]mediaMeta) (int, int, int, int, map[string]int, int, int, bool) {
	// De-duplicate: keep the best entry per title (most progress wins,
	// completed beats other statuses on ties, then highest score).
	best := make(map[int]providerEntry, len(entries))
	rank := func(e providerEntry) (int, int, int) {
		completed := 0
		if e.Status == listCompleted {
			completed = 1
		}
		return e.Progress, completed, e.Score
	}
	for _, e := range entries {
		if e.AnimeID <= 0 {
			continue
		}
		if !isCanonicalStatus(e.Status) {
			e.Status = listCurrent
		}
		cur, ok := best[e.AnimeID]
		if !ok {
			best[e.AnimeID] = e
			continue
		}
		ap, ac, as := rank(e)
		bp, bc, bs := rank(cur)
		if ap > bp || (ap == bp && (ac > bc || (ac == bc && as > bs))) {
			best[e.AnimeID] = e
		}
	}

	ids := make([]int, 0, len(best))
	statuses := make(map[string]int, len(best))
	statusByID := make(map[int]string, len(best))
	for id, e := range best {
		ids = append(ids, id)
		statuses[e.Status]++
		statusByID[id] = e.Status
	}
	imported, already, fresh, err := h.importFavoriteDiff(ctx, userID, ids, statusByID)
	if err != nil {
		h.log.Warn().Err(err).Msg("import: favorites insert failed")
	}
	freshSet := make(map[int]bool, len(fresh))
	for _, id := range fresh {
		freshSet[id] = true
	}
	// Fill display meta for the watch-history rows (bookmarks already
	// fetched their own copy inside importFavoriteDiff).
	if len(meta) == 0 {
		if m, merr := h.fetchMediaMeta(ctx, ids); merr == nil {
			meta = m
		} else {
			h.log.Warn().Err(merr).Msg("import: media metadata fetch failed, importing with fallback titles")
			meta = map[int]mediaMeta{}
		}
	}

	// Scoped, paged fetch of this import's titles only, every title's
	// real local max, regardless of how old it is.
	watch, err := h.fetchWatchProgress(ctx, userID, ids)
	historyOK := err == nil
	if err != nil {
		// Fail safe: without the existing history we cannot merge, and a
		// blind upsert would overwrite real per-episode progress rows.
		h.log.Warn().Err(err).Msg("import: watch history fetch failed, skipping progress import")
		watch = map[int]animeWatchProgress{}
	}
	rated, err := h.loadRatedAnime(ctx, userID, ids)
	scoresOK := err == nil
	if err != nil {
		// Fail safe: without the existing ratings we cannot tell which
		// titles are unrated, and upserting would overwrite local scores.
		h.log.Warn().Err(err).Msg("import: ratings fetch failed, skipping score import")
		rated = map[int]bool{}
	}

	// Status backfill for already-favorited rows: fresh inserts above
	// carried their provider status, but pre-existing rows (including
	// everything bookmarked before the `status` column migration) keep
	// whatever they have. Update a stored status only when it is missing
	// (never set) or when there is no local watch progress at all, local
	// watch-advanced state (CURRENT/COMPLETED/REPEATING earned in-app)
	// always wins over the provider snapshot.
	statusesUpdated := 0
	{
		stored, _ := h.loadUserBookmarkStatus(ctx, userID)
		updates := []map[string]any{}
		for id, e := range best {
			if freshSet[id] {
				continue // just inserted with the provider status
			}
			cur, ok := stored[id]
			if ok && cur == e.Status {
				continue
			}
			if ok && (!historyOK || watch[id].MaxRow > 0) {
				continue // real local state, provider must not clobber it
			}
			row := map[string]any{
				"user_id":  userID,
				"anime_id": id,
				"status":   e.Status,
			}
			if m := meta[id]; m.episodes > 0 {
				row["total_episodes"] = m.episodes
			}
			updates = append(updates, row)
		}
		for start := 0; start < len(updates); start += importBatchSize {
			end := start + importBatchSize
			if end > len(updates) {
				end = len(updates)
			}
			if uerr := h.postBookmarkRows(ctx, updates[start:end]); uerr != nil {
				h.log.Warn().Err(uerr).Msg("import: status backfill failed")
				break
			}
			statusesUpdated += end - start
		}
	}

	now := time.Now().UnixMilli()
	watchRows := []map[string]any{}
	ratingRows := []map[string]any{}
	episodesAdded, scoresAdded, trimmedRows := 0, 0, 0
	limited := false
	for _, e := range best {
		m := meta[e.AnimeID]
		title := m.title
		if title == "" {
			title = fmt.Sprintf("Anime %d", e.AnimeID)
		}
		want := e.Progress
		if e.Status == listCompleted && want <= 0 {
			// Provider says completed but reports no count: fall back to
			// the known episode total so the title still lands completed.
			if e.Total > 0 {
				want = e.Total
			} else if m.episodes > 0 {
				want = m.episodes
			}
		}
		if total := e.Total; total > 0 && want > total {
			want = total
		} else if total := m.episodes; total > 0 && want > total {
			want = total
		}
		// Merge-only: rows are only ever appended after the real history.
		// If the existing history could not be read we skip progress
		// entirely instead of blind-upserting over real rows.
		if historyOK && !limited {
			// Reconcile down: rows synthesized by an earlier import mirror
			// an older provider snapshot, once written they used to be
			// permanent, so a wrong count imported once (old export damage,
			// a provider glitch) survived every later import and was
			// re-exported forever. Trim synthetic rows (exactly
			// fullEpisodeSeconds progress AND duration, real player rows
			// carry media-derived values) down to the provider's current
			// count so a re-import makes local progress EXACTLY match the
			// source being imported.
			if watch[e.AnimeID].MaxRow > want {
				trimmed, terr := h.trimSyntheticWatchRows(ctx, userID, e.AnimeID, want)
				if terr != nil {
					h.log.Warn().Err(terr).Int("anime_id", e.AnimeID).
						Msg("import: synthetic-row reconcile failed")
				} else if trimmed > 0 {
					trimmedRows += trimmed
					if maxEp, ok := h.maxWatchEpisode(ctx, userID, e.AnimeID); ok {
						w := watch[e.AnimeID]
						w.MaxRow = maxEp
						watch[e.AnimeID] = w
					}
					// Refresh failed: keep the old higher MaxRow, `from`
					// lands past `want` and this run appends nothing. Safe;
					// the next import finishes the reconcile.
				}
			}
			from := watch[e.AnimeID].MaxRow + 1
			if from < 1 {
				from = 1
			}
			for ep := from; ep <= want; ep++ {
				if len(watchRows) >= importMaxWatchRows {
					// Budget exhausted: stop synthesizing rows, but keep
					// looping so the remaining titles still get their
					// scores, map order must not decide which titles
					// starve. A re-run continues from each title's real
					// local max (merge-only upsert).
					limited = true
					break
				}
				// Backdate merged rows (1h apart, oldest first) so a bulk
				// import never outranks genuine recent watches in history /
				// continue-watching ordering.
				ts := now - int64(want-ep+1)*3600000
				watchRows = append(watchRows, map[string]any{
					"user_id":        userID,
					"anime_id":       e.AnimeID,
					"anime_title":    title,
					"anime_image":    m.image,
					"episode_number": ep,
					"progress":       fullEpisodeSeconds,
					"duration":       fullEpisodeSeconds,
					"timestamp":      ts,
				})
				episodesAdded++
			}
		}
		if !scoresOK {
			continue
		}
		if e.Score >= 1 && e.Score <= 10 && !rated[e.AnimeID] {
			rated[e.AnimeID] = true // one score row per title
			ep := want
			if ep <= 0 {
				ep = 1
			}
			ratingRows = append(ratingRows, map[string]any{
				"user_id":        userID,
				"anime_id":       e.AnimeID,
				"episode_number": ep,
				"score":          e.Score,
				"created_at":     time.Now().UTC().Format(time.RFC3339),
			})
			scoresAdded++
		}
	}
	if len(watchRows) > 0 {
		if err := h.insertWatchHistoryRows(ctx, userID, watchRows); err != nil {
			h.log.Warn().Err(err).Msg("import: watch history insert failed")
			episodesAdded = 0
		}
	}
	if len(ratingRows) > 0 {
		if err := h.insertEpisodeRatings(ctx, userID, ratingRows); err != nil {
			h.log.Warn().Err(err).Msg("import: ratings insert failed")
			scoresAdded = 0
		}
	}
	return imported, already, episodesAdded, scoresAdded, statuses, statusesUpdated, trimmedRows, limited
}

// ────────────────────────────────────────────────────────────────
// Import: provider list → Aniraku favorites
// ────────────────────────────────────────────────────────────────

// ImportMAL pulls the user's own MyAnimeList anime list (needs the MAL
// account connected in Settings) and merges it into Aniraku: bookmarks
// for every title, watch_history advanced to the provider's episode
// count, and scores filled in where Aniraku has none.
func (h *Handlers) ImportMAL(w http.ResponseWriter, r *http.Request) {
	liftExportWriteDeadline(w)
	userID := auth.GetUserID(r.Context())
	if userID == "" {
		h.respondError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !h.syncConfigured("mal") {
		h.respondError(w, http.StatusNotImplemented, "MAL sync is not configured on this server")
		return
	}
	token, err := h.requireProviderToken(r.Context(), userID, "mal")
	if err != nil {
		h.respondError(w, http.StatusConflict, err.Error())
		return
	}

	// Fetch the connected user's list, paginated by offset. list_status
	// carries the per-title status, score (0-10, 0 = unset) and watched
	// episode count that the old favorites-only import threw away.
	type malEntry struct {
		MALID    int
		Status   string
		Score    int
		Progress int
		Total    int
	}
	byMAL := map[int]*malEntry{}
	malIDs := []int{}
	offset := 0
	// num_episodes carries each title's total so completed-with-no-count
	// entries synthesize the right rows even if the follow-up meta fetch
	// fails. If a particular API build rejects the field (400), degrade to
	// list_status only, losing totals must never break the whole import.
	fields := "num_episodes,list_status"
	for offset < 1000 {
		u := fmt.Sprintf("https://api.myanimelist.net/v2/users/@me/animelist?limit=100&offset=%d&fields=%s", offset, fields)
		req, err := http.NewRequestWithContext(r.Context(), "GET", u, nil)
		if err != nil {
			break
		}
		req.Header.Set("Authorization", "Bearer "+token.AccessToken)
		resp, err := h.h2Client.Do(req)
		if err != nil {
			h.respondError(w, http.StatusBadGateway, "could not reach MyAnimeList, try again")
			return
		}
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
		resp.Body.Close()
		if resp.StatusCode == http.StatusBadRequest && fields != "list_status" {
			fields = "list_status"
			continue // same offset, degraded field list
		}
		if resp.StatusCode != http.StatusOK {
			h.log.Warn().Msg("mal import: list fetch failed " + resp.Status)
			h.respondError(w, http.StatusBadGateway, "MyAnimeList rejected the request, reconnect the account in Settings")
			return
		}
		var page struct {
			Data []struct {
				Node struct {
					ID          int `json:"id"`
					NumEpisodes int `json:"num_episodes"`
				} `json:"node"`
				ListStatus struct {
					Status             string `json:"status"`
					Score              int    `json:"score"`
					NumEpisodesWatched int    `json:"num_episodes_watched"`
				} `json:"list_status"`
			} `json:"data"`
		}
		if err := json.Unmarshal(raw, &page); err != nil {
			h.respondError(w, http.StatusBadGateway, "could not read the MyAnimeList response")
			return
		}
		if len(page.Data) == 0 {
			break
		}
		for _, e := range page.Data {
			if e.Node.ID <= 0 {
				continue
			}
			if _, ok := byMAL[e.Node.ID]; !ok {
				malIDs = append(malIDs, e.Node.ID)
				byMAL[e.Node.ID] = &malEntry{MALID: e.Node.ID}
			}
			en := byMAL[e.Node.ID]
			if e.Node.NumEpisodes > en.Total {
				en.Total = e.Node.NumEpisodes
			}
			// Keep the best row on duplicates: most progress wins.
			if e.ListStatus.NumEpisodesWatched > en.Progress {
				en.Progress = e.ListStatus.NumEpisodesWatched
				en.Status = e.ListStatus.Status
				en.Score = e.ListStatus.Score
			} else if en.Status == "" {
				en.Status = e.ListStatus.Status
				en.Score = e.ListStatus.Score
			}
		}
		offset += len(page.Data)
	}

	anilistIDs, err := h.resolveMalIDsToAniList(r.Context(), malIDs)
	if err != nil {
		h.log.Warn().Err(err).Msg("mal import: id mapping failed")
		h.respondError(w, http.StatusBadGateway, "could not map your list to Aniraku IDs")
		return
	}
	entries := make([]providerEntry, 0, len(malIDs))
	unmapped := 0
	for _, malID := range malIDs {
		anID, ok := anilistIDs[malID]
		if !ok {
			unmapped++
			continue
		}
		en := byMAL[malID]
		score := 0
		if en.Score >= 1 && en.Score <= 10 {
			score = en.Score
		}
		progress := en.Progress
		if progress < 0 {
			progress = 0
		}
		entries = append(entries, providerEntry{
			AnimeID:  anID,
			Progress: progress,
			Score:    score,
			Status:   normalizeMALStatus(en.Status),
			Total:    en.Total,
		})
	}

	imported, already, episodes, scores, statuses, statusesUpdated, trimmed, limited := h.runProviderImport(r.Context(), userID, entries, nil)
	h.respondJSON(w, http.StatusOK, map[string]any{
		"status":           "ok",
		"provider":         "mal",
		"imported":         imported,
		"already":          already,
		"episodes":         episodes,
		"scores":           scores,
		"total":            len(entries),
		"unmapped":         unmapped,
		"limited":          limited,
		"statuses":         statuses,
		"statuses_updated": statusesUpdated,
		"trimmed":          trimmed,
	})
}

// ImportAniList pulls the user's AniList anime list (needs the AniList
// account connected in Settings) and merges it into Aniraku: bookmarks
// for every title, watch_history advanced to the provider's progress,
// and scores filled in where Aniraku has none.
func (h *Handlers) ImportAniList(w http.ResponseWriter, r *http.Request) {
	liftExportWriteDeadline(w)
	userID := auth.GetUserID(r.Context())
	if userID == "" {
		h.respondError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !h.syncConfigured("anilist") {
		h.respondError(w, http.StatusNotImplemented, "AniList sync is not configured on this server")
		return
	}
	token, err := h.requireProviderToken(r.Context(), userID, "anilist")
	if err != nil {
		h.respondError(w, http.StatusConflict, err.Error())
		return
	}

	// score comes back in the viewer's own scoreFormat, so fetch the
	// format alongside the entries to normalize everything to 1-10.
	// Media carries title/cover/total inline, no follow-up meta fetch.
	// The viewer ID is resolved first and passed explicitly: a null
	// userId does not reliably default to the viewer (400).
	// Imports keep the direct (unpaged) call: two requests total.
	direct := func(ctx context.Context, query string, vars map[string]any) ([]byte, error) {
		return h.anilistAuthedWithRetry(ctx, token.AccessToken, query, vars)
	}
	viewerID, err := h.fetchAniListViewerID(r.Context(), token.AccessToken, direct)
	if err != nil {
		switch {
		case isAniListAuthError(err):
			h.respondError(w, http.StatusUnauthorized, "AniList token is invalid, reconnect the account in Settings")
		case isRetryableAniListError(err):
			h.respondError(w, http.StatusBadGateway, "AniList is rate-limiting requests, wait a minute and try again")
		default:
			h.log.Warn().Err(err).Msg("anilist import: viewer lookup failed")
			h.respondError(w, http.StatusBadGateway, "AniList request failed ("+err.Error()+"), try again")
		}
		return
	}
	query := `query ($userId: Int) {
		Viewer {
			id
			mediaListOptions { scoreFormat }
		}
		MediaListCollection(userId: $userId, type: ANIME) {
			lists {
				entries {
					mediaId
					status
					progress
					score
					media {
						episodes
						title { romaji english }
						coverImage { medium }
					}
				}
			}
		}
	}`
	raw, err := h.anilistAuthedWithRetry(r.Context(), token.AccessToken, query, map[string]any{"userId": viewerID})
	if err != nil {
		switch {
		case isAniListAuthError(err):
			h.respondError(w, http.StatusUnauthorized, "AniList token is invalid, reconnect the account in Settings")
		case isRetryableAniListError(err):
			h.log.Warn().Err(err).Msg("anilist import: rate-limited or unavailable")
			h.respondError(w, http.StatusBadGateway, "AniList is rate-limiting requests, wait a minute and try again")
		default:
			h.log.Warn().Err(err).Msg("anilist import: query failed")
			h.respondError(w, http.StatusBadGateway, "AniList request failed ("+err.Error()+"), try again")
		}
		return
	}
	var out struct {
		Data struct {
			Viewer struct {
				ID               int `json:"id"`
				MediaListOptions struct {
					ScoreFormat string `json:"scoreFormat"`
				} `json:"mediaListOptions"`
			} `json:"Viewer"`
			MediaListCollection struct {
				Lists []struct {
					Entries []struct {
						MediaID  int     `json:"mediaId"`
						Status   string  `json:"status"`
						Progress int     `json:"progress"`
						Score    float64 `json:"score"`
						Media    struct {
							Episodes *int `json:"episodes"`
							Title    struct {
								Romaji  string `json:"romaji"`
								English string `json:"english"`
							} `json:"title"`
							CoverImage struct {
								Medium string `json:"medium"`
							} `json:"coverImage"`
						} `json:"media"`
					} `json:"entries"`
				} `json:"lists"`
			} `json:"MediaListCollection"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		h.respondError(w, http.StatusBadGateway, "could not read the AniList response")
		return
	}
	entries := []providerEntry{}
	meta := map[int]mediaMeta{}
	for _, list := range out.Data.MediaListCollection.Lists {
		for _, e := range list.Entries {
			if e.MediaID <= 0 {
				continue
			}
			total := 0
			if e.Media.Episodes != nil && *e.Media.Episodes > 0 {
				total = *e.Media.Episodes
			}
			title := e.Media.Title.English
			if title == "" {
				title = e.Media.Title.Romaji
			}
			if title == "" {
				title = fmt.Sprintf("Anime %d", e.MediaID)
			}
			if _, ok := meta[e.MediaID]; !ok {
				meta[e.MediaID] = mediaMeta{title: title, image: e.Media.CoverImage.Medium, episodes: total}
			}
			progress := e.Progress
			if progress < 0 {
				progress = 0
			}
			entries = append(entries, providerEntry{
				AnimeID:  e.MediaID,
				Progress: progress,
				Score:    anilistScoreToTen(e.Score, out.Data.Viewer.MediaListOptions.ScoreFormat),
				Status:   normalizeAniListStatus(e.Status),
				Total:    total,
			})
		}
	}
	if len(entries) == 0 && out.Data.Viewer.ID == 0 {
		h.respondError(w, http.StatusUnauthorized, "AniList token is invalid, reconnect the account in Settings")
		return
	}
	imported, already, episodes, scores, statuses, statusesUpdated, trimmed, limited := h.runProviderImport(r.Context(), userID, entries, meta)
	h.respondJSON(w, http.StatusOK, map[string]any{
		"status":           "ok",
		"provider":         "anilist",
		"imported":         imported,
		"already":          already,
		"episodes":         episodes,
		"scores":           scores,
		"total":            len(entries),
		"limited":          limited,
		"statuses":         statuses,
		"statuses_updated": statusesUpdated,
		"trimmed":          trimmed,
	})
}

// ────────────────────────────────────────────────────────────────
// Export: Aniraku favorites → provider library
// ────────────────────────────────────────────────────────────────

// exportCompleted reports whether Aniraku considers a title finished.
// A known episode total is authoritative: Episode counts FINISHED
// episodes, so Episode >= total. With no total the series must show it
// ended (AniList status FINISHED) AND the newest row must be fully
// watched. The old unknown-total rule ("newest row full → completed")
// mass-completed seasonal watch lists: airing shows carry episodes: null
// on AniList, so watching every aired episode to the end marked the whole
// show completed the moment it exported.
func exportCompleted(state animeWatchProgress, total int, seriesFinished bool) bool {
	if total > 0 {
		return state.Episode >= total
	}
	return seriesFinished && state.Completed && state.Episode > 0
}

// liftExportWriteDeadline clears the server-wide 60s WriteTimeout for this
// request. A full export (favorites/watch-history/scores pre-fetch + media
// meta + up to exportWriteCap provider writes at rate-limit pace) routinely
// runs past 60s; without the lift the response write fails after the
// deadline, the connection is closed before a single header is sent, nginx
// answers 502, and because nginx's own error page carries no
// Access-Control-Allow-Origin, browsers surface it as a CORS error even
// though CORS is configured correctly. The exportTimeBudget loop cap keeps
// the total under nginx's 180s proxy_read_timeout.
func liftExportWriteDeadline(w http.ResponseWriter) {
	if rc := http.NewResponseController(w); rc != nil {
		_ = rc.SetWriteDeadline(time.Time{})
	}
}

// anilistExportPacer spaces one export's AniList requests to at most one
// per interval (10/min against AniList's 30 req/min ceiling). A pacer is
// created per export request and shared by every AniList call that export
// makes, pre-fetch reads and batched writes alike, so the whole export
// stays inside the budget with headroom to spare.
type anilistExportPacer struct {
	mu       sync.Mutex
	last     time.Time
	interval time.Duration
}

func newAnilistExportPacer(interval time.Duration) *anilistExportPacer {
	return &anilistExportPacer{interval: interval}
}

// wait blocks until interval has passed since the previous request. The
// first call proceeds immediately.
func (p *anilistExportPacer) wait(ctx context.Context) error {
	p.mu.Lock()
	d := time.Until(p.last.Add(p.interval))
	p.mu.Unlock()
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// mark records that a request was just sent.
func (p *anilistExportPacer) mark() {
	p.mu.Lock()
	p.last = time.Now()
	p.mu.Unlock()
}

// anilistCall sends one AniList GraphQL request with a user token.
type anilistCall func(ctx context.Context, query string, variables map[string]any) ([]byte, error)

// anilistExportCall is the only way export code talks to AniList: it paces
// the request through the export's pacer, sends it with Retry-After-aware
// retries, then records the send time for the next call's spacing.
func (h *Handlers) anilistExportCall(ctx context.Context, pacer *anilistExportPacer, accessToken, query string, variables map[string]any) ([]byte, error) {
	if err := pacer.wait(ctx); err != nil {
		return nil, err
	}
	raw, err := h.anilistAuthedWithRetry(ctx, accessToken, query, variables)
	pacer.mark()
	return raw, err
}

// anilistExportWrite is one title update queued for the batched export.
type anilistExportWrite struct {
	MediaID   int
	Progress  int
	Status    string  // "CURRENT" or "COMPLETED"
	Score     float64 // scoreRaw; 0 = omit
	WantScore int     // 1..10, 0 = none (counts scoresSent on success)
}

// buildAniListBulkMutation packs a batch of title updates into a single
// GraphQL request using field aliases (m0, m1, ...). All values are ints
// from our own DB or fixed enum strings, so inlining them is safe, and one
// request carrying exportAniListBatchSize mutations spends 1 req/min of the
// AniList budget instead of 10.
func buildAniListBulkMutation(writes []anilistExportWrite) string {
	var b strings.Builder
	b.WriteString("mutation {")
	for i, w := range writes {
		fmt.Fprintf(&b, " m%d: SaveMediaListEntry(mediaId: %d, progress: %d, status: %s", i, w.MediaID, w.Progress, w.Status)
		if w.Score > 0 {
			fmt.Fprintf(&b, ", scoreRaw: %g", w.Score)
		}
		b.WriteString(") { id }")
	}
	b.WriteString(" }")
	return b.String()
}

// parseAniListBulkResult maps a bulk-mutation response back onto its
// aliases: an alias with a non-null entry id succeeded; aliases named in a
// GraphQL error path, or missing/null in data, failed. ok has one entry
// per requested alias, in order.
func parseAniListBulkResult(raw []byte, aliases int) (ok []bool, firstErr string) {
	ok = make([]bool, aliases)
	var out struct {
		Data map[string]struct {
			ID *int `json:"id"`
		} `json:"data"`
		Errors []struct {
			Message string `json:"message"`
			Path    []any  `json:"path"`
		} `json:"errors"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return ok, "AniList returned an unreadable response"
	}
	bad := map[string]bool{}
	for _, e := range out.Errors {
		if firstErr == "" && e.Message != "" {
			firstErr = e.Message
		}
		if len(e.Path) > 0 {
			if alias, isStr := e.Path[0].(string); isStr {
				bad[alias] = true
			}
		}
	}
	for i := range ok {
		alias := fmt.Sprintf("m%d", i)
		entry, present := out.Data[alias]
		ok[i] = present && !bad[alias] && entry.ID != nil
	}
	if firstErr == "" {
		for _, good := range ok {
			if !good {
				firstErr = "AniList rejected the update"
				break
			}
		}
	}
	return ok, firstErr
}

// ExportMAL pushes Aniraku favorites into the user's connected MyAnimeList
// library, writing progress (num_watched_episodes), status
// (watching/completed) and score in a single per-title write.
//
// Prefetch (ID mapping + episode totals, watch history, scores, bookmark
// statuses, remote MAL state) runs in parallel under exportPrefetchBudget;
// the previous sequential, unbounded pre-fetch could consume the whole
// exportTimeBudget before the first write, so every chunk returned
// exported=0/limited=true and the client's re-run repeated the same
// pre-fetch forever. The write loop paces and caps actual writes only:
// exact-match skips are free.
func (h *Handlers) ExportMAL(w http.ResponseWriter, r *http.Request) {
	liftExportWriteDeadline(w)
	start := time.Now()
	userID := auth.GetUserID(r.Context())
	if userID == "" {
		h.respondError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !h.syncConfigured("mal") {
		h.respondError(w, http.StatusNotImplemented, "MAL sync is not configured on this server")
		return
	}
	token, err := h.requireProviderToken(r.Context(), userID, "mal")
	if err != nil {
		h.respondError(w, http.StatusConflict, err.Error())
		return
	}
	anilistIDs, err := h.loadUserFavorites(r.Context(), userID)
	if err != nil {
		h.respondError(w, http.StatusBadGateway, "could not read your favorites")
		return
	}
	favoriteCount := len(anilistIDs)
	if len(anilistIDs) > importExportCap {
		anilistIDs = anilistIDs[:importExportCap]
	}

	prefetchCtx, prefetchCancel := context.WithTimeout(r.Context(), exportPrefetchBudget)
	defer prefetchCancel()

	// AniList IDs → MAL IDs + episode totals in one parallel-batched fetch.
	totals, malIDs, merr := h.fetchMediaMetaAndMALIDs(prefetchCtx, anilistIDs)
	if merr != nil {
		h.log.Warn().Err(merr).Msg("mal export: id mapping failed")
		h.respondError(w, http.StatusBadGateway, "could not map your favorites to MAL IDs")
		return
	}
	needed := make(map[int]bool, len(malIDs))
	for _, mid := range malIDs {
		needed[mid] = true
	}

	// Independent prefetches in parallel, all bounded by the prefetch
	// deadline. Remote state reads status + progress + score per title:
	// exact-match skips and the never-regress progress guard keep MAL
	// writes both minimal and safe. A cached snapshot from an earlier
	// chunk (same title set) is reused; writes update it in place.
	var bookmarkStatus map[int]string
	var bookmarkTotals map[int]int
	var watchProgress map[int]animeWatchProgress
	var progressErr error
	var scores map[int]int
	var scoresErr error
	var remote map[int]malListState
	var remoteEntry *malRemoteCacheEntry
	var remoteFetchErr error
	var wg sync.WaitGroup
	wg.Add(4)
	go func() {
		defer wg.Done()
		bookmarkStatus, bookmarkTotals = h.loadUserBookmarkStatus(prefetchCtx, userID)
	}()
	go func() {
		defer wg.Done()
		watchProgress, progressErr = h.fetchWatchProgress(prefetchCtx, userID, anilistIDs)
	}()
	go func() {
		defer wg.Done()
		scores, scoresErr = h.loadUserAnimeScores(prefetchCtx, userID, anilistIDs)
	}()
	go func() {
		defer wg.Done()
		if v, ok := malRemoteCache.Load(userID); ok {
			e := v.(*malRemoteCacheEntry)
			if e.usableFor(needed) {
				remote = e.snapshot()
				remoteEntry = e
				return
			}
		}
		fetched, complete, ferr := h.fetchMALListStateFor(prefetchCtx, token.AccessToken, needed)
		remoteFetchErr = ferr
		remote = fetched
		stored := make(map[int]malListState, len(fetched))
		for k, v := range fetched {
			stored[k] = v
		}
		remoteEntry = &malRemoteCacheEntry{at: time.Now(), complete: complete, state: stored}
		malRemoteCache.Store(userID, remoteEntry)
		pruneMALRemoteCache()
	}()
	wg.Wait()
	if progressErr != nil {
		h.log.Warn().Err(progressErr).Msg("mal export: watch history fetch failed, exporting without progress")
		watchProgress = map[int]animeWatchProgress{}
	}
	if scoresErr != nil {
		h.log.Warn().Err(scoresErr).Msg("mal export: ratings fetch failed, exporting without scores")
		scores = map[int]int{}
	}
	if bookmarkStatus == nil {
		bookmarkStatus = map[int]string{}
	}
	if bookmarkTotals == nil {
		bookmarkTotals = map[int]int{}
	}
	if remote == nil {
		remote = map[int]malListState{}
	}
	if remoteFetchErr != nil {
		h.log.Warn().Err(remoteFetchErr).Msg("mal export: remote list fetch failed, exporting all")
	}

	exported, skipped, failed, scoresSent, writes := 0, 0, 0, 0, 0
	exportedByStatus := map[string]int{}
	limited := favoriteCount > importExportCap
	rateLimited := false
	for _, anilistID := range anilistIDs {
		malID, ok := malIDs[anilistID]
		if !ok {
			continue
		}
		state := watchProgress[anilistID]
		m := totals[anilistID]
		total := m.episodes
		if total == 0 {
			// Live meta unknown (airing shows carry episodes: null),
			// fall back to the total stored on the bookmark at import.
			total = bookmarkTotals[anilistID]
		}
		done := exportCompleted(state, total, m.finished)
		stored, hasStored := bookmarkStatus[anilistID]
		wantStatus := wantExportStatus(stored, state, done)
		wantScore := scores[anilistID]
		if wantScore < 1 || wantScore > 10 {
			wantScore = 0
		}
		rem, hasRemote := remote[malID]
		remoteStatus := ""
		if hasRemote {
			remoteStatus = normalizeMALStatus(rem.Status)
		}
		if remoteStatus == listCompleted && wantStatus != listCompleted && state.MaxRow == 0 {
			// MAL says COMPLETED and Aniraku has no watch row for the
			// title: a bare favorite carries no evidence, so it must not
			// downgrade MAL's completed state to watching.
			skipped++
			continue
		}
		if !hasStored && state.MaxRow == 0 && hasRemote &&
			!noEvidencePlanningFix(remoteStatus, rem.Progress, wantStatus) {
			// No local evidence at all (never watched, no stored status):
			// a bare favorite must not rewrite what MAL already says,
			// plan_to_watch stays plan_to_watch, watching with real
			// episodes stays watching. The only shape rewritten is
			// "watching with zero episodes": the artifact old Aniraku
			// exports left on every favorite (see noEvidencePlanningFix).
			// Titles MAL doesn't have yet are still added as PLANNING.
			skipped++
			continue
		}
		remoteProgress := 0
		if hasRemote {
			remoteProgress = rem.Progress
		}
		num, numWrite := exportProgress(state, stored, remoteProgress)
		if hasRemote {
			// Exact-match skip: same status AND same target progress AND
			// same score. REPEATING counts as MAL's own "watching" (MAL
			// has no rewatch flag, a write would send exactly what is
			// already stored).
			statusOK := remoteStatus == wantStatus ||
				(wantStatus == listRepeating && remoteStatus == listCurrent)
			progressOK := !numWrite || rem.Progress == num
			scoreOK := wantScore == 0 || rem.Score == wantScore
			if statusOK && progressOK && scoreOK {
				skipped++
				continue
			}
		}
		// An actual write: enforce the write cap and the wall-clock budget
		// here (only writes consume either), then pace like MAL expects.
		if writes >= exportWriteCap {
			limited = true
			break
		}
		if time.Since(start) >= exportTimeBudget {
			limited = true
			break
		}
		if writes > 0 && writes%3 == 0 {
			select {
			case <-time.After(1100 * time.Millisecond):
			case <-r.Context().Done():
				h.respondError(w, http.StatusGatewayTimeout, "export interrupted")
				return
			}
		}
		writes++
		form := url.Values{}
		// Progress rules live in exportProgress: PLANNING pushes 0, no
		// finished local evidence leaves MAL's own count alone, and only
		// real player watches may raise a count (synthetic import rows
		// can never inflate a provider again).
		if numWrite {
			form.Set("num_watched_episodes", fmt.Sprintf("%d", num))
		}
		form.Set("status", statusForMAL(wantStatus))
		if wantScore >= 1 && wantScore <= 10 {
			form.Set("score", fmt.Sprintf("%d", wantScore))
		}
		req, err := http.NewRequestWithContext(r.Context(), "PUT",
			fmt.Sprintf("https://api.myanimelist.net/v2/anime/%d/my_list_status", malID),
			strings.NewReader(form.Encode()))
		if err != nil {
			continue
		}
		req.Header.Set("Authorization", "Bearer "+token.AccessToken)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		wctx, wcancel := context.WithTimeout(r.Context(), 10*time.Second)
		req = req.WithContext(wctx)
		resp, err := h.h2Client.Do(req)
		if err != nil {
			wcancel()
			failed++
			h.log.Warn().Err(err).Int("malID", malID).Msg("mal export: write failed")
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<10))
		resp.Body.Close()
		wcancel()
		if resp.StatusCode == http.StatusOK {
			exported++
			exportedByStatus[wantStatus]++
			if s := scores[anilistID]; s >= 1 && s <= 10 {
				scoresSent++
			}
			if remoteEntry != nil {
				prog := remoteProgress
				if numWrite {
					prog = num
				}
				sc := rem.Score
				if wantScore >= 1 && wantScore <= 10 {
					sc = wantScore
				}
				remoteEntry.update(malID, malListState{Status: statusForMAL(wantStatus), Progress: prog, Score: sc})
			}
		} else if resp.StatusCode == http.StatusTooManyRequests {
			// Pause the chunk; the client re-runs and the
			// exact-match diff skips everything already exported.
			h.log.Warn().Int("malID", malID).Str("body", string(body)).Msg("mal export: rate limited, pausing chunk")
			rateLimited = true
			limited = true
			break
		} else {
			failed++
			h.log.Warn().Int("malID", malID).Int("status", resp.StatusCode).Str("body", string(body)).Msg("mal export: write rejected")
		}
	}
	h.log.Info().Int("exported", exported).Int("skipped", skipped).Int("failed", failed).
		Bool("limited", limited).Bool("rate_limited", rateLimited).
		Int64("duration_ms", time.Since(start).Milliseconds()).Msg("mal export: done")
	h.respondJSON(w, http.StatusOK, map[string]any{
		"status":       "ok",
		"provider":     "mal",
		"exported":     exported,
		"skipped":      skipped,
		"failed":       failed,
		"scores":       scoresSent,
		"total":        len(anilistIDs),
		"limited":      limited,
		"rate_limited": rateLimited,
		"statuses":     exportedByStatus,
	})
}

// ExportAniList pushes Aniraku favorites into the user's connected AniList
// library, writing progress, list status (all six states) and score
// (scoreRaw) in a single per-title write. Titles whose remote status +
// progress + score already match are skipped (exact-match, not merely
// "completed").
func (h *Handlers) ExportAniList(w http.ResponseWriter, r *http.Request) {
	liftExportWriteDeadline(w)
	start := time.Now()
	userID := auth.GetUserID(r.Context())
	if userID == "" {
		h.respondError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !h.syncConfigured("anilist") {
		h.respondError(w, http.StatusNotImplemented, "AniList sync is not configured on this server")
		return
	}
	token, err := h.requireProviderToken(r.Context(), userID, "anilist")
	if err != nil {
		h.respondError(w, http.StatusConflict, err.Error())
		return
	}
	ids, err := h.loadUserFavorites(r.Context(), userID)
	if err != nil {
		h.respondError(w, http.StatusBadGateway, "could not read your favorites")
		return
	}
	favoriteCount := len(ids)
	if favoriteCount > importExportCap {
		ids = ids[:importExportCap]
	}

	// Independent DB prefetches in parallel: watch history (paged),
	// stored bookmark statuses/totals and scores no longer serialize.
	// Stored statuses drive per-title targeting (import-saved or
	// watch-advanced); absent rows fall back to watch-derived targeting.
	// Stored totals back completion when AniList has no episode count yet.
	var watchProgress map[int]animeWatchProgress
	var progressErr error
	var bookmarkStatus map[int]string
	var bookmarkTotals map[int]int
	var scores map[int]int
	var scoresErr error
	var prefetchWG sync.WaitGroup
	prefetchWG.Add(3)
	go func() {
		defer prefetchWG.Done()
		watchProgress, progressErr = h.fetchWatchProgress(r.Context(), userID, ids)
	}()
	go func() {
		defer prefetchWG.Done()
		bookmarkStatus, bookmarkTotals = h.loadUserBookmarkStatus(r.Context(), userID)
	}()
	go func() {
		defer prefetchWG.Done()
		scores, scoresErr = h.loadUserAnimeScores(r.Context(), userID, ids)
	}()
	prefetchWG.Wait()
	if progressErr != nil {
		h.log.Warn().Err(progressErr).Msg("anilist export: watch history fetch failed, exporting without progress")
		watchProgress = map[int]animeWatchProgress{}
	}
	if bookmarkStatus == nil {
		bookmarkStatus = map[int]string{}
	}
	if bookmarkTotals == nil {
		bookmarkTotals = map[int]int{}
	}
	if scoresErr != nil {
		h.log.Warn().Err(scoresErr).Msg("anilist export: ratings fetch failed, exporting without scores")
		scores = map[int]int{}
	}
	// Everything AniList-facing below shares one pacer and one deadline:
	// at most one request every 6s (10 batched req/min of AniList's
	// 30 req/min ceiling), and the export stops taking new requests at the
	// time budget so the JSON response still beats nginx's timeout.
	exportCtx, cancel := context.WithTimeout(r.Context(), exportTimeBudget)
	defer cancel()
	pacer := newAnilistExportPacer(exportAniListRequestInterval)
	paced := func(ctx context.Context, query string, vars map[string]any) ([]byte, error) {
		return h.anilistExportCall(ctx, pacer, token.AccessToken, query, vars)
	}

	totals := map[int]mediaMeta{}
	// The meta lookup uses the public client, which on the VPS is the
	// collocated mirror (localMirror): unlimited local reads that must not
	// burn a 6s pacer slot of the 45s budget. Against the official endpoint
	// it stays paced, separated from the authed burst by one interval.
	localMeta := h.anilistClient != nil && h.anilistClient.localMirror
	if !localMeta {
		if err := pacer.wait(exportCtx); err != nil {
			h.respondError(w, http.StatusGatewayTimeout, "export interrupted")
			return
		}
	}
	if m, merr := h.fetchMediaMeta(exportCtx, ids); merr == nil {
		totals = m
	} else {
		h.log.Warn().Err(merr).Msg("anilist export: episode totals unavailable, using watch flags")
	}
	if !localMeta {
		pacer.mark()
	}
	// Diff-then-write: fetch the provider's current state once and only
	// write titles that actually differ. This collapses repeat exports to
	// a couple of reads, and the paced batched writes below stay inside
	// AniList's 30 req/min ceiling.
	remote, err := h.fetchAniListListState(exportCtx, token.AccessToken, paced)
	if err != nil {
		h.log.Warn().Err(err).Msg("anilist export: remote state fetch failed, exporting all")
		remote = map[int]anilistListState{}
	}

	exported, skipped, failed, scoresSent := 0, 0, 0, 0
	exportedByStatus := map[string]int{}
	limited := favoriteCount > importExportCap
	rateLimitedStop := false
	var firstExportErr error

	// Phase 1, diff: collect the titles that actually need writing.
	// Skipped titles cost nothing; only pending titles consume the cap.
	var pending []anilistExportWrite
	for _, id := range ids {
		if len(pending) >= exportWriteCap {
			limited = true
			break
		}
		wp := watchProgress[id]
		m := totals[id]
		total := m.episodes
		if total == 0 {
			// Live meta unknown (airing shows carry episodes: null),
			// fall back to the total stored on the bookmark at import.
			total = bookmarkTotals[id]
		}
		done := exportCompleted(wp, total, m.finished)
		stored, hasStored := bookmarkStatus[id]
		wantStatus := wantExportStatus(stored, wp, done)
		wantScore := scores[id]
		if wantScore < 1 || wantScore > 10 {
			wantScore = 0
		}
		remoteProgress := 0
		if cur, ok := remote[id]; ok {
			remoteProgress = cur.Progress
		}
		// Progress rules live in exportProgress: PLANNING pushes 0, no
		// finished local evidence keeps AniList's own count, and only real
		// player watches may raise a count, import-synthesized rows can
		// never inflate AniList (protecting the correct side of a
		// provider-disagreement until a reconciling import lands).
		num, numWrite := exportProgress(wp, stored, remoteProgress)
		if cur, ok := remote[id]; ok {
			if cur.Status == listCompleted && wantStatus != listCompleted && wp.MaxRow == 0 {
				// AniList says COMPLETED and Aniraku has no watch row for
				// the title: a bare favorite carries no evidence, so it
				// must not downgrade AniList's completed state.
				skipped++
				continue
			}
			if !hasStored && wp.MaxRow == 0 &&
				!noEvidencePlanningFix(cur.Status, cur.Progress, wantStatus) {
				// No local evidence at all (never watched, no stored
				// status): a bare favorite must not rewrite what AniList
				// already says, except the "watching with zero episodes"
				// artifact old Aniraku exports left behind.
				skipped++
				continue
			}
			progressOK := !numWrite || cur.Progress == num
			// Exact-match skip: same status AND same target progress
			// AND same score. A remote COMPLETED with a different local
			// target (e.g. REPEATING after a rewatch) is rewritten, not
			// skipped, statuses round-trip exactly.
			statusOK := cur.Status == wantStatus
			scoreOK := wantScore == 0 || cur.Score == wantScore
			if progressOK && statusOK && scoreOK {
				skipped++
				continue
			}
		}
		w := anilistExportWrite{MediaID: id, Progress: num, Status: wantStatus, WantScore: wantScore}
		if wantScore != 0 {
			w.Score = float64(wantScore) * 10
		}
		pending = append(pending, w)
	}

	// Phase 2, write in batches of exportAniListBatchSize mutations per
	// request, one request per 6s (10 batched req/min). The budget check
	// before each batch guarantees the JSON response still goes out.
	for off := 0; off < len(pending); off += exportAniListBatchSize {
		if time.Since(start) >= exportTimeBudget {
			limited = true
			break
		}
		end := off + exportAniListBatchSize
		if end > len(pending) {
			end = len(pending)
		}
		batch := pending[off:end]
		raw, err := h.anilistExportCall(exportCtx, pacer, token.AccessToken, buildAniListBulkMutation(batch), nil)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				limited = true
				break
			}
			if isAniListRateLimitError(err) {
				// The retry helper already waited out full Retry-After
				// windows and the limit still holds: pause here and let
				// the client re-run, diff-then-write skips what's done.
				h.log.Warn().Err(err).Int("remaining", len(pending)-off).
					Msg("anilist export: rate limit persists, pausing for re-run")
				limited, rateLimitedStop = true, true
				break
			}
			if firstExportErr == nil {
				firstExportErr = err
			}
			failed += len(batch)
			continue
		}
		ok, msg := parseAniListBulkResult(raw, len(batch))
		if msg != "" && firstExportErr == nil {
			firstExportErr = fmt.Errorf("%s", msg)
		}
		for i, good := range ok {
			if !good {
				failed++
				continue
			}
			exported++
			exportedByStatus[batch[i].Status]++
			if batch[i].WantScore != 0 {
				scoresSent++
			}
		}
	}
	// Every write rejected on credentials is an auth problem, not 36
	// individual failures, say so instead of reporting "N failed".
	// Otherwise report the first error verbatim so the cause is visible.
	// A rate-limit pause is not a failure: it answers 200 with
	// limited=true (+rate_limited) so the client re-runs and resumes,
	// diff-then-write skips everything already exported.
	if exported == 0 && failed > 0 && !rateLimitedStop {
		if isAniListAuthError(firstExportErr) {
			h.respondError(w, http.StatusUnauthorized, "AniList token is invalid, reconnect the account in Settings")
			return
		}
		if firstExportErr != nil {
			h.respondError(w, http.StatusBadGateway, "AniList export failed ("+firstExportErr.Error()+")")
			return
		}
	}
	h.log.Info().Int("exported", exported).Int("skipped", skipped).Int("failed", failed).
		Bool("limited", limited).Bool("rate_limited", rateLimitedStop).
		Int64("duration_ms", time.Since(start).Milliseconds()).Msg("anilist export: done")
	h.respondJSON(w, http.StatusOK, map[string]any{
		"status":       "ok",
		"provider":     "anilist",
		"exported":     exported,
		"skipped":      skipped,
		"failed":       failed,
		"scores":       scoresSent,
		"total":        len(ids),
		"limited":      limited,
		"rate_limited": rateLimitedStop,
		"statuses":     exportedByStatus,
	})
}

// fetchAniListViewerID resolves the token owner's user ID. Collection
// queries take it explicitly: a null userId does not reliably default
// to the viewer and AniList answers such calls with a 400. call is how the
// request is sent, the plain retry helper for imports, the paced export
// call for exports.
// anilistViewerIDCache caches Viewer IDs per token: the ID is stable for a
// token's lifetime, and resolving it costs one paced (6s) AniList request
// on every export chunk otherwise.
var anilistViewerIDCache sync.Map // accessToken -> viewerIDCacheEntry

const anilistViewerIDMaxEntries = 2048

type viewerIDCacheEntry struct {
	id int
	at time.Time
}

func pruneAnilistViewerIDCache() {
	now := time.Now()
	anilistViewerIDCache.Range(func(k, v any) bool {
		entry, ok := v.(viewerIDCacheEntry)
		if !ok || now.Sub(entry.at) >= viewerIDCacheTTL {
			anilistViewerIDCache.Delete(k)
		}
		return true
	})
	trimSyncMapCount(&anilistViewerIDCache, anilistViewerIDMaxEntries)
}

func (h *Handlers) fetchAniListViewerID(ctx context.Context, accessToken string, call anilistCall) (int, error) {
	if v, ok := anilistViewerIDCache.Load(accessToken); ok {
		if e, ok := v.(viewerIDCacheEntry); ok && e.id > 0 && time.Since(e.at) < viewerIDCacheTTL {
			return e.id, nil
		}
	}
	raw, err := call(ctx, `query { Viewer { id } }`, map[string]any{})
	if err != nil {
		return 0, err
	}
	var out struct {
		Data struct {
			Viewer struct {
				ID int `json:"id"`
			} `json:"Viewer"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return 0, err
	}
	if out.Data.Viewer.ID <= 0 {
		return 0, fmt.Errorf("AniList returned no viewer for this token")
	}
	anilistViewerIDCache.Store(accessToken, viewerIDCacheEntry{id: out.Data.Viewer.ID, at: time.Now()})
	return out.Data.Viewer.ID, nil
}

// anilistListState is a provider-side entry normalized like providerEntry.
type anilistListState struct {
	Progress int
	Status   string // completed | watching | planning | paused | dropped
	Score    int    // 1-10, 0 = none
}

// fetchAniListListState returns the user's current AniList entries
// (progress, status, normalized score) in a single query so exports can
// diff-then-write instead of blindly rewriting every title.
func (h *Handlers) fetchAniListListState(ctx context.Context, accessToken string, call anilistCall) (map[int]anilistListState, error) {
	// The viewer ID is resolved first and passed explicitly: a null
	// userId does not reliably default to the viewer (400).
	viewerID, err := h.fetchAniListViewerID(ctx, accessToken, call)
	if err != nil {
		return nil, err
	}
	query := `query ($userId: Int) {
		Viewer { mediaListOptions { scoreFormat } }
		MediaListCollection(userId: $userId, type: ANIME) {
			lists { entries { mediaId status progress score } }
		}
	}`
	raw, err := call(ctx, query, map[string]any{"userId": viewerID})
	if err != nil {
		return nil, err
	}
	var out struct {
		Data struct {
			Viewer struct {
				MediaListOptions struct {
					ScoreFormat string `json:"scoreFormat"`
				} `json:"mediaListOptions"`
			} `json:"Viewer"`
			MediaListCollection struct {
				Lists []struct {
					Entries []struct {
						MediaID  int     `json:"mediaId"`
						Status   string  `json:"status"`
						Progress int     `json:"progress"`
						Score    float64 `json:"score"`
					} `json:"entries"`
				} `json:"lists"`
			} `json:"MediaListCollection"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	format := out.Data.Viewer.MediaListOptions.ScoreFormat
	state := map[int]anilistListState{}
	for _, list := range out.Data.MediaListCollection.Lists {
		for _, e := range list.Entries {
			if e.MediaID <= 0 {
				continue
			}
			progress := e.Progress
			if progress < 0 {
				progress = 0
			}
			cur, ok := state[e.MediaID]
			next := anilistListState{
				Progress: progress,
				Status:   normalizeAniListStatus(e.Status),
				Score:    anilistScoreToTen(e.Score, format),
			}
			// Duplicate rows across lists: keep the furthest progress.
			if !ok || next.Progress > cur.Progress {
				state[e.MediaID] = next
			}
		}
	}
	return state, nil
}

// fetchAniListCompletedSet returns the set of AniList ids the user has
// already marked completed.
func (h *Handlers) fetchAniListCompletedSet(ctx context.Context, accessToken string) (map[int]bool, error) {
	query := `query ($userId: Int, $status: MediaListStatus) {
		Viewer {
			mediaListCollection(userId: $userId, type: ANIME, status: $status) {
				lists { entries { mediaId } }
			}
		}
	}`
	raw, err := h.anilistAuthed(ctx, accessToken, query, map[string]any{"status": "COMPLETED"})
	if err != nil {
		return nil, err
	}
	var out struct {
		Data struct {
			Viewer struct {
				MediaListCollection struct {
					Lists []struct {
						Entries []struct {
							MediaID int `json:"mediaId"`
						} `json:"entries"`
					} `json:"lists"`
				} `json:"mediaListCollection"`
			} `json:"Viewer"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	completed := map[int]bool{}
	for _, list := range out.Data.Viewer.MediaListCollection.Lists {
		for _, e := range list.Entries {
			if e.MediaID > 0 {
				completed[e.MediaID] = true
			}
		}
	}
	return completed, nil
}

// resolveAniListIDsToMAL maps AniList IDs to MAL IDs in batched GraphQL
// round trips. IDs without a mapping are omitted.
func (h *Handlers) resolveAniListIDsToMAL(ctx context.Context, anilistIDs []int) (map[int]int, error) {
	mapped := map[int]int{}
	for start := 0; start < len(anilistIDs); start += 50 {
		end := start + 50
		if end > len(anilistIDs) {
			end = len(anilistIDs)
		}
		query := `query ($ids: [Int]) { Page(perPage: 50) { media(id_in: $ids, type: ANIME) { id idMal } } }`
		raw, err := h.anilistClient.do(ctx, query, map[string]any{"ids": anilistIDs[start:end]})
		if err != nil {
			return nil, err
		}
		var out struct {
			Data struct {
				Page struct {
					Media []struct {
						ID    int `json:"id"`
						IDMal int `json:"idMal"`
					} `json:"media"`
				} `json:"Page"`
			} `json:"data"`
		}
		if err := json.Unmarshal(raw, &out); err != nil {
			return nil, err
		}
		for _, m := range out.Data.Page.Media {
			if m.ID > 0 && m.IDMal > 0 {
				mapped[m.ID] = m.IDMal
			}
		}
	}
	return mapped, nil
}

// malListState is one title's remote MAL list row (my_list_status).
type malListState struct {
	Status   string
	Score    int // 0 = unset
	Progress int // num_episodes_watched
}

// fetchMALListState pages the user's MAL list and returns status, score
// and watched-episode count per title. It is the MAL counterpart of the
// AniList export's remote-state fetch: it powers the exact-match skip and
// the never-regress progress guard. Partial results are returned with the
// error so a mid-list failure still covers the pages read so far, callers
// fall back to writing any title the diff could not confirm.
func (h *Handlers) fetchMALListState(ctx context.Context, accessToken string) (map[int]malListState, error) {
	remote, _, err := h.fetchMALListStateFor(ctx, accessToken, nil)
	return remote, err
}

// fetchMALListStateFor is fetchMALListState with an early exit: when
// needed (the MAL IDs this export will write) is non-nil, paging stops as
// soon as every needed title has been seen. complete reports whether the
// scan reached the end of the list (empty page) rather than the early
// exit, an error, or the 1000-entry safety cap; the remote-state cache
// uses it to decide whether a cached snapshot covers future needed sets.
func (h *Handlers) fetchMALListStateFor(ctx context.Context, accessToken string, needed map[int]bool) (map[int]malListState, bool, error) {
	remote := map[int]malListState{}
	remaining := len(needed)
	type pageEntry struct {
		id       int
		status   string
		score    int
		progress int
	}
	fetchPage := func(pageCtx context.Context, offset int) ([]pageEntry, error) {
		u := fmt.Sprintf("https://api.myanimelist.net/v2/users/@me/animelist?limit=100&offset=%d&fields=list_status", offset)
		req, err := http.NewRequestWithContext(pageCtx, "GET", u, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+accessToken)
		resp, err := h.h2Client.Do(req)
		if err != nil {
			return nil, err
		}
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("mal list fetch returned %s", resp.Status)
		}
		var page struct {
			Data []struct {
				Node struct {
					ID int `json:"id"`
				} `json:"node"`
				ListStatus struct {
					Status             string `json:"status"`
					Score              int    `json:"score"`
					NumEpisodesWatched int    `json:"num_episodes_watched"`
				} `json:"list_status"`
			} `json:"data"`
		}
		if err := json.Unmarshal(raw, &page); err != nil {
			return nil, err
		}
		entries := make([]pageEntry, 0, len(page.Data))
		for _, e := range page.Data {
			if e.Node.ID > 0 {
				entries = append(entries, pageEntry{
					id:       e.Node.ID,
					status:   e.ListStatus.Status,
					score:    e.ListStatus.Score,
					progress: e.ListStatus.NumEpisodesWatched,
				})
			}
		}
		return entries, nil
	}
	apply := func(entries []pageEntry) {
		for _, e := range entries {
			remote[e.id] = malListState{Status: e.status, Score: e.score, Progress: e.progress}
			if needed[e.id] {
				remaining--
			}
		}
	}
	// First page sequential: needed titles often surface early, and a
	// short first page means the whole list fits in one fetch.
	first, err := fetchPage(ctx, 0)
	if err != nil {
		return remote, false, err
	}
	apply(first)
	if len(first) == 0 {
		return remote, true, nil
	}
	if needed != nil && remaining <= 0 {
		return remote, false, nil
	}
	if len(first) < 100 {
		return remote, true, nil
	}
	// Remaining pages (offsets 100..900) fetch in parallel, capped at 4
	// in flight. MAL pages are independent; sequential paging of a
	// 1000-entry list cost ~10 serial round trips on the first chunk
	// (later chunks reuse the remote-state cache). The child context is
	// cancelled as soon as every needed title is found or a page fails.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type pageResult struct {
		entries []pageEntry
		err     error
	}
	sem := make(chan struct{}, 4)
	ch := make(chan pageResult, 9)
	launched := 0
	for offset := 100; offset < 1000; offset += 100 {
		launched++
		go func(off int) {
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				ch <- pageResult{err: ctx.Err()}
				return
			}
			entries, ferr := fetchPage(ctx, off)
			ch <- pageResult{entries: entries, err: ferr}
		}(offset)
	}
	complete := false
	var firstErr error
	for i := 0; i < launched; i++ {
		r := <-ch
		if r.err != nil {
			if firstErr == nil {
				firstErr = r.err
				cancel()
			}
			continue
		}
		apply(r.entries)
		if len(r.entries) < 100 {
			complete = true
		}
		if needed != nil && remaining <= 0 {
			cancel()
			break
		}
	}
	if firstErr != nil {
		return remote, false, firstErr
	}
	return remote, complete, nil
}

// malRemoteCacheEntry is one user's cached MAL remote-list snapshot.
// Chunks of a single export re-run the same title set, so reusing the
// snapshot for malRemoteCacheTTL (with write-through updates below) turns
// every chunk after the first from a full MAL list paging into a map read.
type malRemoteCacheEntry struct {
	mu       sync.Mutex
	at       time.Time
	complete bool
	state    map[int]malListState
}

func (e *malRemoteCacheEntry) snapshot() map[int]malListState {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make(map[int]malListState, len(e.state))
	for k, v := range e.state {
		out[k] = v
	}
	return out
}

// usableFor reports whether the snapshot is fresh and covers every needed
// MAL ID (a complete scan covers any set; a partial/early-exit scan only
// covers sets whose titles were all seen).
func (e *malRemoteCacheEntry) usableFor(needed map[int]bool) bool {
	if time.Since(e.at) >= malRemoteCacheTTL {
		return false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.complete {
		return true
	}
	for id := range needed {
		if _, ok := e.state[id]; !ok {
			return false
		}
	}
	return true
}

func (e *malRemoteCacheEntry) update(malID int, st malListState) {
	e.mu.Lock()
	e.state[malID] = st
	e.mu.Unlock()
}

var malRemoteCache sync.Map // userID -> *malRemoteCacheEntry

const malRemoteCacheMaxEntries = 64

// pruneMALRemoteCache drops expired per-user list snapshots and caps the
// cache by oldest snapshot. Each value is a full MAL list map, so this is the
// most expensive unbounded cache to leave around.
func pruneMALRemoteCache() {
	now := time.Now()
	type aged struct {
		key any
		at  time.Time
	}
	entries := make([]aged, 0, 64)
	malRemoteCache.Range(func(k, v any) bool {
		e, ok := v.(*malRemoteCacheEntry)
		if !ok {
			malRemoteCache.Delete(k)
			return true
		}
		if now.Sub(e.at) >= malRemoteCacheTTL {
			malRemoteCache.Delete(k)
			return true
		}
		entries = append(entries, aged{key: k, at: e.at})
		return true
	})
	if len(entries) <= malRemoteCacheMaxEntries {
		return
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].at.Before(entries[j].at) })
	for _, a := range entries[:len(entries)-malRemoteCacheMaxEntries] {
		malRemoteCache.Delete(a.key)
	}
}

// anilistHTTPError is a non-200 GraphQL response. It carries the status code
// and the server's Retry-After so rate-limited callers can wait out the
// window instead of burning retries inside it. Error() preserves the
// historical "anilist returned %d: %s" text that isRetryableAniListError /
// isAniListAuthError string-match on.
type anilistHTTPError struct {
	status     int
	retryAfter time.Duration
	body       string
}

func (e *anilistHTTPError) Error() string {
	return fmt.Sprintf("anilist returned %d: %s", e.status, e.body)
}

// waitAfter429 is how long to pause after this error when it is a rate
// limit: the server's Retry-After, defaulting to one full minute when the
// header is missing (AniList's limit resets per minute; observed responses
// carry "Retry-After: 60"). Returns 0 for non-429 errors.
func (e *anilistHTTPError) waitAfter429() time.Duration {
	if e.status != http.StatusTooManyRequests {
		return 0
	}
	if e.retryAfter <= 0 {
		return 60 * time.Second
	}
	return e.retryAfter
}

// parseRetryAfter reads a Retry-After header given in delta-seconds form.
// HTTP-date form and garbage both yield 0 ("no server preference").
func parseRetryAfter(v string) time.Duration {
	secs, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil || secs <= 0 {
		return 0
	}
	return time.Duration(secs) * time.Second
}

// isAniListRateLimitError reports whether err is an AniList HTTP 429 (typed
// or matched by text, covering GraphQL-200 error payloads too).
func isAniListRateLimitError(err error) bool {
	if err == nil {
		return false
	}
	var httpErr *anilistHTTPError
	if errors.As(err, &httpErr) {
		return httpErr.status == http.StatusTooManyRequests
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "429") || strings.Contains(msg, "too many")
}

// anilistAuthed POSTs a GraphQL request to AniList with a user token.
// ALWAYS the official API: the offline mirror is read-only (it rejects
// mutations like SaveMediaListEntry) and carries no user data, so every
// authenticated call, imports, exports, list-state reads, belongs here.
func (h *Handlers) anilistAuthed(ctx context.Context, accessToken, query string, variables map[string]any) ([]byte, error) {
	payload, _ := json.Marshal(map[string]any{"query": query, "variables": variables})
	req, err := http.NewRequestWithContext(ctx, "POST", "https://graphql.anilist.co", bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+accessToken)
	resp, err := h.h2Client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if resp.StatusCode != http.StatusOK {
		return nil, &anilistHTTPError{
			status:     resp.StatusCode,
			retryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
			body:       truncate(raw, 300),
		}
	}
	return raw, nil
}

// anilistAuthedWithRetry retries transient transport, rate-limit, and server
// failures. AniList can return HTTP 200 with a GraphQL errors array, so those
// responses are inspected as well instead of being reported as success.
// Rate limits (HTTP 429) are honored, not hammered: the wait follows the
// server's Retry-After header (default one full minute, AniList's window
// resets per minute), so a retry lands after the window instead of inside it.
func (h *Handlers) anilistAuthedWithRetry(ctx context.Context, accessToken, query string, variables map[string]any) ([]byte, error) {
	const maxAttempts = 4
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		raw, err := h.anilistAuthed(ctx, accessToken, query, variables)
		if err == nil {
			var out struct {
				Errors []struct {
					Message string `json:"message"`
				} `json:"errors"`
			}
			if json.Unmarshal(raw, &out) == nil && len(out.Errors) == 0 {
				return raw, nil
			}
			message := "AniList rejected the request"
			if len(out.Errors) > 0 && out.Errors[0].Message != "" {
				message = out.Errors[0].Message
			}
			lastErr = fmt.Errorf("%s", message)
		} else {
			lastErr = err
		}
		if attempt == maxAttempts-1 || !isRetryableAniListError(lastErr) {
			break
		}
		wait := time.Duration(500*(1<<attempt)) * time.Millisecond
		if isAniListRateLimitError(lastErr) {
			wait = 60 * time.Second
			var httpErr *anilistHTTPError
			if errors.As(lastErr, &httpErr) {
				if w := httpErr.waitAfter429(); w > 0 {
					wait = w
				}
			}
			h.log.Warn().Err(lastErr).Dur("wait", wait).
				Msg("anilist rate-limited, honoring retry window")
		}
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return nil, lastErr
}

// isAniListAuthError reports whether an AniList call failed on credentials
// (HTTP 401/403 or an Unauthorized GraphQL error) as opposed to a network,
// rate-limit, or server problem.
func isAniListAuthError(err error) bool {
	if err == nil {
		return false
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "401") ||
		strings.Contains(message, "403") ||
		strings.Contains(message, "unauthor") ||
		strings.Contains(message, "invalid token")
}

func isRetryableAniListError(err error) bool {
	if err == nil {
		return false
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "429") ||
		strings.Contains(message, "rate") ||
		strings.Contains(message, "too many") ||
		strings.Contains(message, "temporarily") ||
		strings.Contains(message, "returned 5") ||
		strings.Contains(message, "timeout") ||
		strings.Contains(message, "connection")
}
