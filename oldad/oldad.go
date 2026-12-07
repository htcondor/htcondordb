// Package oldad handles old-ClassAd text where htcondordb still has to read or send it.
//
// Old-ClassAd text is one "Name = value" per line, and its string literals escape only their
// delimiter: every other byte, a newline included, is written as it is. ParseOld splits its input
// at every newline, so a string holding one reads back with a ';' spliced in (or fails the whole
// ad when a later line of it looks like an assignment), a carriage return before the newline is
// dropped, and a string ending in a backslash swallows its own closing quote. ParseOld also takes
// a line holding "/*" anywhere, inside a string too, as the start of a block comment.
//
// Check reports, before an ad is sent as old-ClassAd text, whether it would arrive exactly. Parse
// reads text that MarshalOld already wrote, recovering what it can and refusing what it cannot
// tell apart, so a caller gets the value that was written or an error -- never a different value.
package oldad

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/PelicanPlatform/classad/ast"
	"github.com/PelicanPlatform/classad/classad"
)

// ErrNotExact is what Check returns, wrapped, for an ad old-ClassAd text cannot carry exactly.
var ErrNotExact = errors.New("old-ClassAd text cannot carry this ad exactly")

// Check reports whether ad survives MarshalOld then ParseOld unchanged, or, with withPrivate,
// MarshalOldWithPrivate then ParseOld. A nil result means the text form is exact; otherwise the
// error wraps ErrNotExact and names the first attribute it cannot carry.
func Check(ad *classad.ClassAd, withPrivate bool) error {
	a := ad.AST()
	if a == nil {
		return nil
	}
	for _, attr := range a.Attributes {
		if !withPrivate && classad.IsPrivateAttribute(attr.Name) {
			continue
		}
		if !topNameExact(attr.Name) {
			return fmt.Errorf("%w: attribute name %q", ErrNotExact, attr.Name)
		}
		if why := exprProblem(attr.Value); why != "" {
			return fmt.Errorf("%w: attribute %s %s", ErrNotExact, attr.Name, why)
		}
	}
	return nil
}

// CheckNames is Check for the top-level attribute names alone: it reports, wrapping ErrNotExact,
// the first name old-ClassAd text cannot write and read back as itself. A wire-form write carries
// every value exactly but is refused for such a name, since a text write could never have created
// it and every text rendering of the ad depends on it.
func CheckNames(ad *classad.ClassAd, withPrivate bool) error {
	a := ad.AST()
	if a == nil {
		return nil
	}
	for _, attr := range a.Attributes {
		if !withPrivate && classad.IsPrivateAttribute(attr.Name) {
			continue
		}
		if !topNameExact(attr.Name) || hasControl(attr.Name) {
			return fmt.Errorf("%w: attribute name %q", ErrNotExact, attr.Name)
		}
	}
	return nil
}

// hasControl reports whether s holds a control character, which the wire-form writes refuse in an
// attribute name although old-ClassAd text can carry some of them.
func hasControl(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] == 0x7f {
			return true
		}
	}
	return false
}

// exprProblem walks e for anything old-ClassAd text renders ambiguously, returning a description
// of the first, or "" when there is none. A node it does not know is a problem: it might hold a
// string this walk cannot see.
func exprProblem(e ast.Expr) string {
	switch v := e.(type) {
	case nil:
		return ""
	case *ast.StringLiteral:
		return stringProblem(v.Value)
	case *ast.IntegerLiteral, *ast.RealLiteral, *ast.BooleanLiteral, *ast.UndefinedLiteral, *ast.ErrorLiteral:
		return ""
	case *ast.AttributeReference:
		return nameProblem(v.Name)
	case *ast.ParenExpr:
		return exprProblem(v.Inner)
	case *ast.UnaryOp:
		return exprProblem(v.Expr)
	case *ast.BinaryOp:
		return firstProblem(v.Left, v.Right)
	case *ast.ElvisExpr:
		return firstProblem(v.Left, v.Right)
	case *ast.ConditionalExpr:
		return firstProblem(v.Condition, v.TrueExpr, v.FalseExpr)
	case *ast.SelectExpr:
		if p := nameProblem(v.Attr); p != "" {
			return p
		}
		return exprProblem(v.Record)
	case *ast.SubscriptExpr:
		return firstProblem(v.Container, v.Index)
	case *ast.FunctionCall:
		if p := nameProblem(v.Name); p != "" {
			return p
		}
		return firstProblem(v.Args...)
	case *ast.ListLiteral:
		return firstProblem(v.Elements...)
	case *ast.RecordLiteral:
		return exprProblem(v.ClassAd)
	case *ast.ClassAd:
		if v == nil {
			return ""
		}
		for _, a := range v.Attributes {
			if p := nameProblem(a.Name); p != "" {
				return p
			}
			if p := exprProblem(a.Value); p != "" {
				return p
			}
		}
		return ""
	}
	return fmt.Sprintf("holds an expression node (%T) this check does not know", e)
}

func firstProblem(es ...ast.Expr) string {
	for _, e := range es {
		if p := exprProblem(e); p != "" {
			return p
		}
	}
	return ""
}

func stringProblem(s string) string {
	switch {
	case strings.ContainsAny(s, "\n\r"):
		return "holds a string with a newline or carriage return"
	case strings.HasSuffix(s, `\`):
		return "holds a string ending in a backslash"
	case strings.Contains(s, "/*"):
		// ParseOld takes a line holding "/*" anywhere, a string included, as the start of a
		// block comment, and refuses the ad unless that line is the last.
		return `holds a string containing "/*"`
	}
	return ""
}

func nameProblem(s string) string {
	if p := stringProblem(s); p != "" {
		return strings.Replace(p, "a string", "a name", 1)
	}
	return ""
}

// topNameCache remembers which top-level attribute names read back as themselves. A pool uses a
// few hundred distinct names, so the cache is small in practice; it stops growing at
// topNameCacheMax so an ad stream with unbounded names cannot grow it without bound.
var (
	topNameCache    sync.Map // string -> bool
	topNameCacheLen int
	topNameCacheMu  sync.Mutex
)

const topNameCacheMax = 4096

// topNameExact reports whether a top-level attribute name, which MarshalOld writes verbatim before
// " = ", reads back through ParseOld as the same single name.
func topNameExact(name string) bool {
	if v, ok := topNameCache.Load(name); ok {
		return v.(bool)
	}
	ok := false
	if name != "" && !strings.ContainsAny(name, "\n\r") {
		if ad, err := classad.ParseOld(name + " = 0"); err == nil {
			attrs := ad.AST().Attributes
			ok = len(attrs) == 1 && attrs[0].Name == name
		}
	}
	topNameCacheMu.Lock()
	if topNameCacheLen < topNameCacheMax {
		if _, loaded := topNameCache.LoadOrStore(name, ok); !loaded {
			topNameCacheLen++
		}
	}
	topNameCacheMu.Unlock()
	return ok
}

// Parse reads one ad of old-ClassAd text as MarshalOld or MarshalOldWithPrivate wrote it.
//
// It splits the text into attributes only at newlines outside string literals, and carries the
// newlines inside a string through to its value, along with a string that is an attribute's whole
// value and ends in a backslash (written as `\"` at the end of its line).
//
// What that text cannot say unambiguously is refused, not guessed at: a string holding a double
// quote followed by a newline (it reads as a string ending in a backslash), a string ending in a
// backslash inside a list, a nested ad or an expression (its closing quote reads as escaped), and
// an attribute name holding a newline or a quote.
//
// Every reading is checked before it is returned: rendered back with MarshalOldWithPrivate, its
// attributes' lines must make up text exactly, in some order. A reading that does not reproduce
// the text it came from is a misreading, and is refused. So is a text this version renders
// differently from the version that wrote it, which costs a refusal and never a wrong value.
func Parse(text string) (*classad.ClassAd, error) {
	ad, err := parse(text)
	if err != nil {
		return nil, err
	}
	if err := reproduces(ad, text); err != nil {
		return nil, err
	}
	return ad, nil
}

// reproduces reports whether ad, rendered one attribute per line, is text: each attribute's line
// once, in any order, separated by newlines (blank lines allowed). It also refuses an attribute
// name no writer produces -- one holding a quote, a newline or carriage return, or one of the
// private-use runes parseRecord stands in for bytes with.
func reproduces(ad *classad.ClassAd, text string) error {
	attrs := ad.AST().Attributes
	lines := make([]string, len(attrs))
	used := make([]bool, len(attrs))
	for i, a := range attrs {
		if strings.ContainsAny(a.Name, "\"'\n\r") || hasPrivateUse(a.Name) {
			return fmt.Errorf("old-ClassAd text: read an attribute name %q no writer produces; the text is ambiguous", a.Name)
		}
		one := classad.New()
		one.Insert(a.Name, a.Value)
		lines[i] = one.MarshalOldWithPrivate()
	}
	for p := 0; p < len(text); {
		if text[p] == '\n' {
			p++
			continue
		}
		matched := false
		for i, l := range lines {
			if used[i] || !strings.HasPrefix(text[p:], l) {
				continue
			}
			end := p + len(l)
			if end != len(text) && text[end] != '\n' {
				continue
			}
			used[i], p, matched = true, end, true
			break
		}
		if !matched {
			line, _, _ := strings.Cut(text[p:], "\n")
			return fmt.Errorf("old-ClassAd text: the ad read from it does not render back to it, so it may have been misread (at %q)", line)
		}
	}
	for i, u := range used {
		if !u {
			return fmt.Errorf("old-ClassAd text: attribute %q read from it is not in it", attrs[i].Name)
		}
	}
	return nil
}

// hasPrivateUse reports whether s holds a rune from the Unicode private-use area placeholders
// picks from.
func hasPrivateUse(s string) bool {
	for _, r := range s {
		if r >= 0xE000 && r <= 0xF8FF {
			return true
		}
	}
	return false
}

// parse is Parse without the check that the reading reproduces the text.
func parse(text string) (*classad.ClassAd, error) {
	records, special, closed := splitRecords(text)
	if !special {
		// Nothing ParseOld misreads: the common case, and the cheap one. A text it still refuses
		// is retried an attribute at a time below, which reads a few more.
		if ad, err := classad.ParseOld(text); err == nil {
			return ad, nil
		}
	}
	if !closed {
		return nil, errors.New("old-ClassAd text: a string literal is not closed by the end of the ad, so its lines cannot be told apart")
	}
	out := classad.New()
	for _, rec := range records {
		if strings.TrimSpace(rec.text) == "" {
			continue
		}
		ad, err := parseRecord(rec)
		if err != nil {
			return nil, err
		}
		attrs := ad.AST().Attributes
		if len(attrs) != 1 {
			return nil, fmt.Errorf("old-ClassAd text: a line read as %d attributes, not one: %q", len(attrs), rec.text)
		}
		out.Insert(attrs[0].Name, attrs[0].Value)
	}
	return out, nil
}

// record is one attribute's line, with the offsets of the bytes inside its string literals that
// ParseOld would misread: a newline, and a backslash that ends a string.
type record struct {
	text      string
	newlines  []int
	backslash []int
}

// splitRecords splits text into its attributes' lines at newlines outside string literals, the way
// the old-ClassAd lexer delimits a string: a backslash before the delimiter escapes it, unless a
// newline or the end of the text follows, which makes the backslash the string's last byte. special
// reports whether any line holds something whole-text ParseOld misreads; closed, whether every
// string literal ends before the text does.
func splitRecords(text string) (records []record, special, closed bool) {
	start := 0
	var cur record
	var delim byte // the open literal's delimiter, 0 outside one
	flush := func(end int) {
		cur.text = text[start:end]
		records = append(records, cur)
		cur = record{}
		start = end + 1
	}
	for i := 0; i < len(text); i++ {
		c := text[i]
		if delim == 0 {
			switch c {
			case '"', '\'':
				delim = c
			case '\n':
				flush(i)
			}
			continue
		}
		switch c {
		case delim:
			delim = 0
		case '\\':
			if i+1 < len(text) && text[i+1] == delim {
				if i+2 == len(text) || text[i+2] == '\n' {
					cur.backslash = append(cur.backslash, i-start)
					special = true
					delim = 0
				}
				i++ // the delimiter, escaped or closing
			}
		case '\n':
			cur.newlines = append(cur.newlines, i-start)
			special = true
		}
	}
	if start <= len(text) {
		cur.text = text[start:]
		records = append(records, cur)
	}
	return records, special, delim == 0
}

// parseRecord parses one attribute's line. A newline inside a string, and a backslash ending one,
// are swapped for runes the line does not hold before ParseOld reads it, and swapped back in the
// string literals of what it returns.
func parseRecord(rec record) (*classad.ClassAd, error) {
	if len(rec.newlines) == 0 && len(rec.backslash) == 0 {
		return classad.ParseOld(rec.text)
	}
	nl, bs := placeholders(rec.text)
	var b strings.Builder
	last := 0
	ni, bi := 0, 0
	for ni < len(rec.newlines) || bi < len(rec.backslash) {
		var at int
		var ph rune
		if bi >= len(rec.backslash) || (ni < len(rec.newlines) && rec.newlines[ni] < rec.backslash[bi]) {
			at, ph = rec.newlines[ni], nl
			ni++
		} else {
			at, ph = rec.backslash[bi], bs
			bi++
		}
		b.WriteString(rec.text[last:at])
		b.WriteRune(ph)
		last = at + 1
	}
	b.WriteString(rec.text[last:])
	ad, err := classad.ParseOld(b.String())
	if err != nil {
		return nil, err
	}
	r := strings.NewReplacer(string(nl), "\n", string(bs), `\`)
	for _, a := range ad.AST().Attributes {
		if !restoreStrings(a.Value, r) {
			return nil, fmt.Errorf("old-ClassAd text: attribute %q holds a construct this reader cannot restore", a.Name)
		}
	}
	return ad, nil
}

// placeholders picks two private-use runes text does not contain.
func placeholders(text string) (nl, bs rune) {
	var got []rune
	for r := rune(0xE000); len(got) < 2; r++ {
		var buf [utf8.UTFMax]byte
		n := utf8.EncodeRune(buf[:], r)
		if !strings.Contains(text, string(buf[:n])) {
			got = append(got, r)
		}
	}
	return got[0], got[1]
}

// restoreStrings rewrites every string literal under e through r, in place. It reports false for a
// node it does not know, which might hold a string it would leave rewritten.
func restoreStrings(e ast.Expr, r *strings.Replacer) bool {
	switch v := e.(type) {
	case nil:
		return true
	case *ast.StringLiteral:
		v.Value = r.Replace(v.Value)
		return true
	case *ast.IntegerLiteral, *ast.RealLiteral, *ast.BooleanLiteral, *ast.UndefinedLiteral,
		*ast.ErrorLiteral, *ast.AttributeReference:
		return true
	case *ast.ParenExpr:
		return restoreStrings(v.Inner, r)
	case *ast.UnaryOp:
		return restoreStrings(v.Expr, r)
	case *ast.BinaryOp:
		return restoreStrings(v.Left, r) && restoreStrings(v.Right, r)
	case *ast.ElvisExpr:
		return restoreStrings(v.Left, r) && restoreStrings(v.Right, r)
	case *ast.ConditionalExpr:
		return restoreStrings(v.Condition, r) && restoreStrings(v.TrueExpr, r) && restoreStrings(v.FalseExpr, r)
	case *ast.SelectExpr:
		return restoreStrings(v.Record, r)
	case *ast.SubscriptExpr:
		return restoreStrings(v.Container, r) && restoreStrings(v.Index, r)
	case *ast.FunctionCall:
		for _, a := range v.Args {
			if !restoreStrings(a, r) {
				return false
			}
		}
		return true
	case *ast.ListLiteral:
		for _, el := range v.Elements {
			if !restoreStrings(el, r) {
				return false
			}
		}
		return true
	case *ast.RecordLiteral:
		return restoreStrings(v.ClassAd, r)
	case *ast.ClassAd:
		if v == nil {
			return true
		}
		for _, a := range v.Attributes {
			if !restoreStrings(a.Value, r) {
				return false
			}
		}
		return true
	}
	return false
}
