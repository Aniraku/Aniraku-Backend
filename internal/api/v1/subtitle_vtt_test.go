package v1

import (
	"strings"
	"testing"
)

// SRT must come out as parseable WebVTT: dot milliseconds, no cue numbers,
// banner header. BOM and CRLF are common in FlixCloud sidecars.
func TestSubtitleSRTToVTT(t *testing.T) {
	in := "\ufeff1\r\n00:00:01,500 --> 00:00:03,000\r\nHello world\r\n\r\n2\r\n00:00:04,000 --> 00:00:05,250\r\nSecond line\r\n"
	out, ok := subtitleToVTT([]byte(in), "srt")
	if !ok {
		t.Fatal("SRT conversion failed")
	}
	s := string(out)
	if !strings.HasPrefix(s, "WEBVTT\n\n") {
		t.Fatalf("missing WEBVTT header: %q", s)
	}
	if !strings.Contains(s, "00:00:01.500 --> 00:00:03.000") {
		t.Fatalf("timestamps not converted: %q", s)
	}
	if strings.Contains(s, "\n1\n00:00:01") || strings.HasPrefix(s, "1\n") {
		t.Fatalf("SRT cue numbers must be dropped: %q", s)
	}
	if !strings.Contains(s, "Hello world") || !strings.Contains(s, "Second line") {
		t.Fatalf("cue text lost: %q", s)
	}
}

// ASS/SSA conversion keeps timing and text, drops override styling, and
// honors the [Events] Format field order plus \N line breaks.
func TestSubtitleASSToVTT(t *testing.T) {
	in := "[Script Info]\nTitle: x\n\n[Events]\n" +
		"Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\n" +
		"Dialogue: 0,0:00:01.50,0:00:03.00,Default,,0,0,0,,{\\i1}Hello{\\i0}\\Nworld\n" +
		"Dialogue: 0,0:00:04.00,0:00:05.00,Default,,0,0,0,,Second <cue>\n"
	out, ok := subtitleToVTT([]byte(in), "ass")
	if !ok {
		t.Fatal("ASS conversion failed")
	}
	s := string(out)
	if !strings.HasPrefix(s, "WEBVTT\n\n") {
		t.Fatalf("missing WEBVTT header: %q", s)
	}
	if !strings.Contains(s, "00:00:01.500 --> 00:00:03.000") {
		t.Fatalf("centiseconds not converted: %q", s)
	}
	if strings.Contains(s, "{\\i1}") {
		t.Fatalf("override tags leaked: %q", s)
	}
	if !strings.Contains(s, "Hello\nworld") {
		t.Fatalf("\\N line break not converted: %q", s)
	}
	if !strings.Contains(s, "Second &lt;cue&gt;") {
		t.Fatalf("text not escaped for VTT: %q", s)
	}
}

// A Format line that reorders fields must still map Start/End/Text.
func TestSubtitleASSReorderedFormat(t *testing.T) {
	in := "[Events]\nFormat: Start, End, Text, Style\nDialogue: 0:00:02.00,0:00:03.50,Reordered,Default\n"
	out, ok := subtitleToVTT([]byte(in), "ass")
	if !ok {
		t.Fatal("ASS conversion failed")
	}
	if !strings.Contains(string(out), "00:00:02.000 --> 00:00:03.500\nReordered") {
		t.Fatalf("reordered format not honored: %q", out)
	}
}

func TestSubtitleVTTPassthrough(t *testing.T) {
	out, ok := subtitleToVTT([]byte("WEBVTT\n\n00:01.000 --> 00:02.000\nhi\n"), "vtt")
	if !ok || !strings.HasPrefix(string(out), "WEBVTT") {
		t.Fatalf("VTT passthrough failed: ok=%v out=%q", ok, out)
	}
}

// Binary/bitmap subtitle bodies must never be converted or relabeled text.
func TestSubtitleImageNotConverted(t *testing.T) {
	body := []byte{0x00, 0x01, 0x02, 0xff, 0xfe, 0x00}
	if _, ok := subtitleToVTT(body, ""); ok {
		t.Fatal("binary body must not convert")
	}
	for _, p := range []string{"/x/a.sup", "/x/a.pgs", "/x/a.sub", "/x/a.idx"} {
		if !isImageSubtitlePath(p) {
			t.Fatalf("isImageSubtitlePath(%q) = false", p)
		}
		if subtitleContentKind(p, "application/octet-stream") != "" {
			t.Fatalf("subtitleContentKind(%q) must be empty", p)
		}
	}
}

func TestSubtitleContentKind(t *testing.T) {
	cases := []struct{ path, ct, want string }{
		{"/s/a.ass", "text/x-ssa", "ass"},
		{"/s/a.ssa", "", "ass"},
		{"/s/a.srt", "application/x-subrip", "srt"},
		{"/s/a.vtt", "text/vtt", "vtt"},
		{"/s/captions", "application/octet-stream", ""},
		{"/s/a.sup", "application/octet-stream", ""},
	}
	for _, tc := range cases {
		if got := subtitleContentKind(tc.path, tc.ct); got != tc.want {
			t.Errorf("subtitleContentKind(%q,%q) = %q, want %q", tc.path, tc.ct, got, tc.want)
		}
	}
}

func TestPlayableSubtitle(t *testing.T) {
	for _, raw := range []string{
		"https://lostdreamland.cc/subtitles/x/en.sup",
		"https://lostdreamland.cc/subtitles/x/en.sup?token=1",
		"https://x/a.pgs",
		"https://x/a.sub",
		"",
	} {
		if playableSubtitle(raw) {
			t.Errorf("playableSubtitle(%q) = true, want false", raw)
		}
	}
	for _, raw := range []string{
		"https://lostdreamland.cc/subtitles/x/en.ass",
		"https://fernbucket.cc/subtitles/x/en-cc.srt",
		"https://cdn.example/captions?url=x",
	} {
		if !playableSubtitle(raw) {
			t.Errorf("playableSubtitle(%q) = false, want true", raw)
		}
	}
}
