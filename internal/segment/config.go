package segment

import (
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

func ValidName(name string, maxNameBytes int) bool {
	if name == "" || len(name) > maxNameBytes || !utf8.ValidString(name) || strings.ContainsAny(name, `/\\:*?"<>|`) {
		return false
	}
	if strings.HasSuffix(name, " ") || strings.HasSuffix(name, ".") {
		return false
	}
	for _, r := range name {
		// Reject all Unicode "Other" categories: control (Cc), format (Cf),
		// surrogate (Cs), private use (Co) and unassigned (Cn). Using IsControl
		// alone would miss Cf characters such as zero-width space (U+200B) and
		// BOM (U+FEFF) that are invisible in directory listings and unreachable
		// on Windows and some SMB mounts.
		if unicode.Is(unicode.C, r) {
			return false
		}
	}
	base, _, _ := strings.Cut(name, ".")
	base = strings.ToUpper(strings.TrimRight(base, " "))
	switch base {
	case "CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$":
		return false
	}
	// Windows reserves COM1–COM9, LPT1–LPT9 and their Unicode superscript
	// equivalents (¹²³). A range check on the suffix avoids enumerating each
	// digit; superscripts are listed explicitly because they fall outside ASCII.
	if strings.HasPrefix(base, "COM") || strings.HasPrefix(base, "LPT") {
		suffix := base[3:]
		if len(suffix) == 1 && suffix[0] >= '1' && suffix[0] <= '9' {
			return false
		}
		if suffix == "¹" || suffix == "²" || suffix == "³" {
			return false
		}
	}
	return true
}
func NextBackoff(initial, previous time.Duration) time.Duration {
	// Respect an explicitly configured minimum longer than the default cap.
	if previous == 0 || initial >= time.Second {
		return initial
	}
	return min(2*previous, time.Second)
}
