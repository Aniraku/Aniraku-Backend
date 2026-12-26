package v1

import (
	"testing"
	"time"

	"github.com/Aniraku/Aniraku-Backend/internal/core"
)

func TestEpisodeIsFresh(t *testing.T) {
	tests := []struct {
		name     string
		status   string
		episodes int
		next     int
		episode  int
		want     bool
	}{
		{"latest aired", "RELEASING", 12, 8, 7, true},
		{"source for upcoming episode", "RELEASING", 12, 8, 8, true},
		{"old episode", "RELEASING", 12, 8, 6, false},
		{"finished show", "FINISHED", 12, 0, 12, false},
		{"final episode without schedule", "RELEASING", 12, 0, 12, true},
		{"older final episode", "RELEASING", 12, 0, 11, false},
		{"invalid episode", "RELEASING", 12, 8, 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := episodeIsFresh(tt.status, tt.episodes, tt.next, tt.episode); got != tt.want {
				t.Errorf("episodeIsFresh(%q, %d, %d, %d) = %v, want %v",
					tt.status, tt.episodes, tt.next, tt.episode, got, tt.want)
			}
		})
	}
}

func TestHasSources(t *testing.T) {
	servers := []core.Server{
		{Name: "empty"},
		{Name: "blank", Sources: []core.Source{{URL: "  "}}},
	}
	if hasSources(servers) {
		t.Fatal("hasSources returned true without a playable URL")
	}
	servers = append(servers, core.Server{Name: "playable", Sources: []core.Source{{URL: "https://cdn.example/ep1.m3u8"}}})
	if !hasSources(servers) {
		t.Fatal("hasSources returned false with a playable URL")
	}
}

func TestInferMissingNextOnlyOnce(t *testing.T) {
	at := time.Date(2026, 12, 25, 3, 0, 0, 0, time.UTC)
	book := &showBook{lastSeenNext: 12, lastSeenAt: at}
	ep, gotAt := book.inferMissingNext()
	if ep != 12 || !gotAt.Equal(at) {
		t.Fatalf("first infer = (%d, %v), want (12, %v)", ep, gotAt, at)
	}
	if ep, _ := book.inferMissingNext(); ep != 0 {
		t.Fatalf("second infer = %d, want 0 (no cascade)", ep)
	}
	if book.lastSeenNext != 0 {
		t.Fatalf("lastSeenNext = %d, want cleared", book.lastSeenNext)
	}
}

func TestEpisodeCheckDeadline(t *testing.T) {
	aired := time.Date(2026, 12, 25, 13, 30, 0, 0, time.UTC)
	normal := &episodeCheck{airedAt: aired}
	if got, want := normal.deadline(), aired.Add(notifierGiveUpAfter); !got.Equal(want) {
		t.Fatalf("normal deadline = %v, want %v", got, want)
	}
	backfillAt := aired.Add(25 * time.Hour)
	backfill := &episodeCheck{airedAt: aired, giveUpAt: backfillAt}
	if got := backfill.deadline(); !got.Equal(backfillAt) {
		t.Fatalf("backfill deadline = %v, want %v", got, backfillAt)
	}
}

func TestNotificationEpisode(t *testing.T) {
	tests := []struct {
		message string
		want    int
	}{
		{"Episode 9 of Devils' Crest is now available", 9},
		{"Episode 9 of Devils' Crest is now available (Sub & Dub)", 9},
		{"Episode 12 is available now", 12},
		{"Episode 90 of Something is now available", 90},
		{"Episode 9", 9},
		{"New Episode 9 of Something", 0},
		{"Episode nine of Something", 0},
		{"", 0},
	}
	for _, tt := range tests {
		if got := notificationEpisode(tt.message); got != tt.want {
			t.Errorf("notificationEpisode(%q) = %d, want %d", tt.message, got, tt.want)
		}
	}
}

func TestBackfillGiveUpAt(t *testing.T) {
	now := time.Date(2026, 12, 26, 14, 35, 0, 0, time.UTC)
	old := now.Add(-25 * time.Hour)
	if got, want := backfillGiveUpAt(old, now), now.Add(notifierBackfillGiveUp); !got.Equal(want) {
		t.Fatalf("old episode deadline = %v, want %v", got, want)
	}
	fresh := now.Add(-10 * time.Minute)
	if got, want := backfillGiveUpAt(fresh, now), fresh.Add(notifierGiveUpAfter); !got.Equal(want) {
		t.Fatalf("fresh episode deadline = %v, want %v", got, want)
	}
}
