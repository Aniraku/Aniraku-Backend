package v1

import (
	"fmt"
	"html"
	"net/url"
	"regexp"
	"strconv"
	"strings"
)

// subtitleMaxRead caps the body we are willing to buffer for subtitle
// normalization. Real sidecars are tens of KiB; anything larger is either
// not a subtitle or hostile, so it falls back to the normal streaming path.
const subtitleMaxRead = 4 << 20

var (
	assOverrideTag = regexp.MustCompile(`\{[^}]*\}`)
	srtTimestamp   = regexp.MustCompile(`(?m)(\d{1,2}):(\d{2}):(\d{2}),(\d{1,3})`)
	blankLineRun   = regexp.MustCompile(`\n{3,}`)
)

// isImageSubtitlePath reports bitmap subtitle formats that cannot be turned
// into WebVTT text. They must not be relabeled text/vtt.
func isImageSubtitlePath(pathLower string) bool {
	return strings.HasSuffix(pathLower, ".sup") ||
		strings.HasSuffix(pathLower, ".pgs") ||
		strings.HasSuffix(pathLower, ".sub") ||
		strings.HasSuffix(pathLower, ".idx")
}

// playableSubtitle reports whether a subtitle track is worth offering to the
// client. Image-based bitmap tracks (FlixCloud ships a .sup) cannot be
// converted to WebVTT and Android's ExoPlayer does not render them, so the
// API omits them instead of listing a track that always fails. Empty URLs
// are dropped too. Everything else stays: the proxy normalizes ASS/SRT/SSA.
func playableSubtitle(rawURL string) bool {
	if strings.TrimSpace(rawURL) == "" {
		return false
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return true
	}
	return !isImageSubtitlePath(strings.ToLower(u.Path))
}

// subtitleContentKind classifies a subtitle response by path/content type.
// Returns "" when the response is not a text subtitle we can normalize.
func subtitleContentKind(pathLower, contentType string) string {
	p := strings.ToLower(pathLower)
	ct := strings.ToLower(contentType)
	switch {
	case isImageSubtitlePath(p), strings.Contains(ct, "pgs"), strings.Contains(ct, "dvbsub"):
		return ""
	case strings.Contains(ct, "text/vtt"), strings.Contains(ct, "application/vtt"), strings.HasSuffix(p, ".vtt"):
		return "vtt"
	case strings.Contains(ct, "ssa"), strings.Contains(ct, "x-ass"), strings.HasSuffix(p, ".ass"), strings.HasSuffix(p, ".ssa"):
		return "ass"
	case strings.Contains(ct, "subrip"), strings.Contains(ct, "text/srt"), strings.HasSuffix(p, ".srt"):
		return "srt"
	}
	return ""
}

// sniffSubtitleKind detects the format from the body when the URL/content
// type did not identify it (extension-less /captions endpoints).
func sniffSubtitleKind(body []byte) string {
	s := strings.TrimSpace(strings.TrimPrefix(string(body), "\ufeff"))
	if s == "" {
		return ""
	}
	if strings.HasPrefix(strings.ToUpper(s), "WEBVTT") {
		return "vtt"
	}
	lower := strings.ToLower(s)
	if strings.Contains(s, "[Script Info]") || strings.Contains(s, "[Events]") ||
		strings.Contains(lower, "dialogue:") || strings.Contains(lower, "format:") {
		return "ass"
	}
	if srtTimestamp.MatchString(s) {
		return "srt"
	}
	return ""
}

// subtitleToVTT normalizes SRT, ASS and SSA text to WebVTT. ok is false when
// the body is not a text subtitle we understand; callers then serve it
// unchanged.
func subtitleToVTT(body []byte, kind string) ([]byte, bool) {
	text := normalizeSubtitleNewlines(strings.TrimPrefix(string(body), "\ufeff"))
	if strings.TrimSpace(text) == "" {
		return nil, false
	}
	if kind == "" || kind == "vtt" {
		if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(text)), "WEBVTT") {
			return ensureTrailingNewline(text), true
		}
		kind = sniffSubtitleKind(body)
	}
	switch kind {
	case "srt":
		return srtToVTT(text)
	case "ass":
		return assToVTT(text)
	case "vtt":
		return ensureTrailingNewline(text), true
	}
	return nil, false
}

func normalizeSubtitleNewlines(s string) string {
	s = strings.ReplaceAll(s, "\r\n", "\n")
	s = strings.ReplaceAll(s, "\r", "\n")
	return s
}

func ensureTrailingNewline(s string) []byte {
	s = strings.TrimRight(s, "\n")
	return []byte(s + "\n")
}

func srtToVTT(text string) ([]byte, bool) {
	text = strings.TrimSpace(text)
	if text == "" {
		return nil, false
	}
	if strings.HasPrefix(strings.ToUpper(text), "WEBVTT") {
		return ensureTrailingNewline(text), true
	}
	if !srtTimestamp.MatchString(text) {
		return nil, false
	}
	// VTT timestamps use a dot before milliseconds.
	text = srtTimestamp.ReplaceAllStringFunc(text, func(m string) string {
		parts := srtTimestamp.FindStringSubmatch(m)
		if len(parts) < 5 {
			return m
		}
		frac := parts[4]
		for len(frac) < 3 {
			frac += "0"
		}
		if len(frac) > 3 {
			frac = frac[:3]
		}
		return parts[1] + ":" + parts[2] + ":" + parts[3] + "." + frac
	})
	// Cue sequence numbers are optional in SRT and would be parsed as cue
	// identifiers in VTT; drop a bare integer line directly above a timing
	// line, then collapse the blank runs the removal leaves behind.
	lines := strings.Split(text, "\n")
	kept := make([]string, 0, len(lines))
	for i := 0; i < len(lines); i++ {
		line := strings.TrimSpace(lines[i])
		if isAllDigits(line) && i+1 < len(lines) && strings.Contains(lines[i+1], "-->") {
			continue
		}
		kept = append(kept, lines[i])
	}
	text = blankLineRun.ReplaceAllString(strings.Join(kept, "\n"), "\n\n")
	return ensureTrailingNewline("WEBVTT\n\n" + strings.TrimSpace(text)), true
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// assToVTT converts the [Events] Dialogue lines of an ASS/SSA file to WebVTT.
// Styling is intentionally discarded: WebVTT has no equivalent for ASS
// override blocks, and an unparseable styled track is worse than plain text.
func assToVTT(text string) ([]byte, bool) {
	lines := strings.Split(text, "\n")
	inEvents := false
	fields := []string{}
	cues := make([]string, 0, 128)

	for _, line := range lines {
		t := strings.TrimSpace(line)
		if strings.HasPrefix(t, "[") && strings.HasSuffix(t, "]") {
			inEvents = strings.EqualFold(t, "[Events]")
			continue
		}
		if !inEvents {
			continue
		}
		lower := strings.ToLower(t)
		if strings.HasPrefix(lower, "format:") {
			fields = splitASSFields(strings.TrimSpace(t[len("format:"):]))
			continue
		}
		if !strings.HasPrefix(lower, "dialogue:") {
			continue
		}
		if len(fields) == 0 {
			fields = defaultASSFields()
		}
		parts := strings.SplitN(strings.TrimSpace(t[len("dialogue:"):]), ",", len(fields))
		if len(parts) < len(fields) {
			continue
		}
		startIdx, endIdx, textIdx := assFieldIndexes(fields)
		if startIdx < 0 || endIdx < 0 || textIdx < 0 {
			continue
		}
		start, ok := assTimeToVTT(parts[startIdx])
		if !ok {
			continue
		}
		end, ok := assTimeToVTT(parts[endIdx])
		if !ok {
			continue
		}
		txt := assCleanText(parts[textIdx])
		if txt == "" {
			continue
		}
		cues = append(cues, start+" --> "+end+"\n"+txt)
	}
	if len(cues) == 0 {
		return nil, false
	}
	return ensureTrailingNewline("WEBVTT\n\n" + strings.Join(cues, "\n\n")), true
}

func defaultASSFields() []string {
	return []string{"Layer", "Start", "End", "Style", "Name", "MarginL", "MarginR", "MarginV", "Effect", "Text"}
}

func splitASSFields(s string) []string {
	parts := strings.Split(s, ",")
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}
	return parts
}

func assFieldIndexes(fields []string) (start, end, text int) {
	start, end, text = -1, -1, -1
	for i, f := range fields {
		switch strings.ToLower(strings.TrimSpace(f)) {
		case "start":
			start = i
		case "end":
			end = i
		case "text":
			text = i
		}
	}
	return start, end, text
}

// assTimeToVTT converts ASS's H:MM:SS.cc (centiseconds) to VTT's
// HH:MM:SS.mmm.
func assTimeToVTT(raw string) (string, bool) {
	s := strings.TrimSpace(raw)
	parts := strings.Split(s, ":")
	if len(parts) != 3 {
		return "", false
	}
	h, err := strconv.Atoi(strings.TrimSpace(parts[0]))
	if err != nil || h < 0 {
		return "", false
	}
	m, err := strconv.Atoi(strings.TrimSpace(parts[1]))
	if err != nil || m < 0 {
		return "", false
	}
	secPart := strings.TrimSpace(parts[2])
	dot := strings.LastIndexByte(secPart, '.')
	if dot < 0 {
		dot = strings.LastIndexByte(secPart, ',')
	}
	if dot < 0 {
		return "", false
	}
	sec, err := strconv.Atoi(secPart[:dot])
	if err != nil || sec < 0 {
		return "", false
	}
	frac := secPart[dot+1:]
	for len(frac) < 3 {
		frac += "0"
	}
	if len(frac) > 3 {
		frac = frac[:3]
	}
	return fmt.Sprintf("%02d:%02d:%02d.%s", h, m, sec, frac), true
}

func assCleanText(raw string) string {
	s := assOverrideTag.ReplaceAllString(raw, "")
	// ASS line breaks and hard spaces.
	s = strings.ReplaceAll(s, `\N`, "\n")
	s = strings.ReplaceAll(s, `\n`, "\n")
	s = strings.ReplaceAll(s, `\h`, " ")
	// Escape markup so a stray '<' cannot be parsed as a VTT tag.
	s = html.EscapeString(s)
	// Trim empty lines inside the cue.
	lines := strings.Split(s, "\n")
	out := lines[:0]
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line != "" {
			out = append(out, line)
		}
	}
	return strings.Join(out, "\n")
}
