// Package tokenizer extracts normalized inverted-index terms from arbitrary
// unstructured text, binary blobs, logs, and semi-structured JSON/metadata fields.
package tokenizer

import (
	"encoding/json"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Tokenize converts an arbitrary payload and optional metadata fields into term -> frequency.
func Tokenize(payload []byte, fields map[string]string) map[string]uint32 {
	freqs := map[string]uint32{}

	for k, v := range fields {
		kl := strings.ToLower(strings.TrimSpace(k))
		if kl == "" {
			continue
		}
		for _, tok := range extractTextTokens(v) {
			freqs[kl+":"+tok]++
			freqs[tok]++
		}
	}

	if len(payload) == 0 {
		return freqs
	}

	// If payload looks like UTF-8 JSON object, also emit field-scoped tokens
	trim := strings.TrimSpace(string(payload))
	if len(trim) > 1 && trim[0] == '{' && utf8.Valid(payload) {
		var obj map[string]any
		if json.Unmarshal(payload, &obj) == nil {
			indexJSONMap("", obj, freqs)
			return freqs
		}
	}

	if utf8.Valid(payload) {
		for _, tok := range extractTextTokens(string(payload)) {
			freqs[tok]++
		}
		return freqs
	}

	// Binary/non-UTF8 unstructured blob: extract printable ASCII sequences >= 4 chars
	for _, s := range extractPrintable(payload, 4) {
		for _, tok := range extractTextTokens(s) {
			freqs[tok]++
		}
	}
	return freqs
}

func indexJSONMap(prefix string, obj map[string]any, freqs map[string]uint32) {
	for k, v := range obj {
		kl := strings.ToLower(k)
		if prefix != "" {
			kl = prefix + "." + kl
		}
		switch tv := v.(type) {
		case string:
			for _, tok := range extractTextTokens(tv) {
				freqs[kl+":"+tok]++
				freqs[tok]++
			}
		case map[string]any:
			indexJSONMap(kl, tv, freqs)
		case []any:
			for _, item := range tv {
				if s, ok := item.(string); ok {
					for _, tok := range extractTextTokens(s) {
						freqs[kl+":"+tok]++
						freqs[tok]++
					}
				} else if m, ok := item.(map[string]any); ok {
					indexJSONMap(kl, m, freqs)
				}
			}
		}
	}
}

func extractTextTokens(s string) []string {
	var out []string
	var cur strings.Builder
	flush := func() {
		if cur.Len() == 0 {
			return
		}
		tok := strings.ToLower(cur.String())
		cur.Reset()
		if len(tok) >= 2 && len(tok) <= 96 {
			out = append(out, tok)
			// Also split compound identifiers on '-' / '_' / '.' for flexible matching
			if strings.ContainsAny(tok, "-_.") {
				for _, part := range strings.FieldsFunc(tok, func(r rune) bool {
					return r == '-' || r == '_' || r == '.'
				}) {
					if len(part) >= 2 {
						out = append(out, part)
					}
				}
			}
		}
	}
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '-' || r == '.' {
			cur.WriteRune(unicode.ToLower(r))
		} else {
			flush()
		}
	}
	flush()
	return out
}

func extractPrintable(data []byte, minLen int) []string {
	var out []string
	var cur []byte
	for _, b := range data {
		if b >= 0x20 && b <= 0x7e {
			cur = append(cur, b)
		} else {
			if len(cur) >= minLen {
				out = append(out, string(cur))
			}
			cur = cur[:0]
		}
	}
	if len(cur) >= minLen {
		out = append(out, string(cur))
	}
	return out
}
