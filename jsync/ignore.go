package jsync

import (
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
)

// pathIgnorer implements RequestToSyncPath.GiverIgnorePathsRegex.
//
// The regular expression is matched (unanchored, Go regexp
// syntax) against each path relative to the top of the directory
// being synced, using '/' as the separator; e.g. "LOCK" or
// "sub/dir/db.lock". When a directory matches, everything beneath
// it is ignored too. So `(^|/)LOCK$` ignores every file named
// LOCK, while `\.lock$` ignores anything ending in ".lock".
//
// The giver leaves ignored paths out of the directory listing it
// sends, so they are never transferred. The taker in turn does not
// delete its own copies of ignored paths (as rsync's --exclude
// protects excluded files on the receiver).
//
// A nil *pathIgnorer ignores nothing. Not safe for concurrent use.
type pathIgnorer struct {
	re   *regexp.Regexp
	memo map[string]bool // directory prefix -> matched
}

// newPathIgnorer returns nil, nil when expr is empty.
func newPathIgnorer(expr string) (*pathIgnorer, error) {
	if expr == "" {
		return nil, nil
	}
	re, err := regexp.Compile(expr)
	if err != nil {
		return nil, fmt.Errorf("bad GiverIgnorePathsRegex '%v': %w", expr, err)
	}
	return &pathIgnorer{re: re, memo: make(map[string]bool)}, nil
}

// ignored reports whether rel, a path relative to the
// sync root, or any of its parent directories matches.
func (pi *pathIgnorer) ignored(rel string) bool {
	if pi == nil {
		return false
	}
	rel = strings.TrimPrefix(filepath.ToSlash(rel), "./")
	if rel == "" || rel == "." {
		return false // never ignore the root itself.
	}
	for i := 0; i < len(rel); i++ {
		if rel[i] != '/' || i == 0 {
			continue
		}
		dir := rel[:i]
		hit, ok := pi.memo[dir]
		if !ok {
			hit = pi.re.MatchString(dir)
			pi.memo[dir] = hit
		}
		if hit {
			return true
		}
	}
	return pi.re.MatchString(strings.TrimSuffix(rel, "/"))
}
