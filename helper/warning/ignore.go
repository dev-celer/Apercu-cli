package warning

import (
	"fmt"
	"strings"
)

// IgnoreList is apercu.yaml's ignore_warnings: a code ignores it on every relation, a full code one warning.
type IgnoreList map[string]struct{}

// NewIgnoreList rejects entries whose code isn't registered, so a typo can't silently ignore nothing.
func NewIgnoreList(entries []string) (IgnoreList, error) {
	l := make(IgnoreList, len(entries))
	var unknown []string
	for _, e := range entries {
		if _, ok := warningConverter[codeOf(e)]; !ok {
			unknown = append(unknown, fmt.Sprintf("%q", e))
			continue
		}
		l[e] = struct{}{}
	}
	if len(unknown) > 0 {
		return nil, fmt.Errorf("Failed to read ignore_warnings: unknown warning code in %s", strings.Join(unknown, ", "))
	}
	return l, nil
}

// Matches reports whether a warning is ignored, by its full code or by its code alone.
func (l IgnoreList) Matches(fullCode string) bool {
	_, byFullCode := l[fullCode]
	_, byCode := l[string(codeOf(fullCode))]
	return byFullCode || byCode
}
