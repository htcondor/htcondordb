package repl

import (
	"fmt"
	"strings"
)

// Expression capture, and the SQL spellings translated on the way through.
//
// An expression in this language is a ClassAd expression: it is captured from the source and
// handed to the ClassAd engine, so the whole ClassAd operator set is available (=?=, =!=,
// undefined, member(), regexp(), ?:, ...). But the statements around it are SQL, and an
// administrator's fingers type SQL inside them too. So a short list of SQL forms with no
// ClassAd spelling is translated here, at the token level, as the expression is captured:
//
//	CASE WHEN c THEN r [...] [ELSE d] END   ->  c ? (r) : (d)      (and the CASE e WHEN v form)
//	'text'                                  ->  "text"
//	=   <>                                  ->  ==  !=
//	AND  OR  NOT                            ->  &&  ||  !
//	x IS NULL   x IS NOT NULL               ->  x is undefined   x isnt undefined
//	MATCH(a) AGAINST ('q')                  ->  textMatch(a, "q")
//	MATCH(a, b) AGAINST ('q')               ->  textMatch({a, b}, "q")
//	MATCH(*) AGAINST ('q')                  ->  textMatchAll("q")
//
// Everything else is copied through byte for byte, so an expression written in ClassAd
// reaches the engine exactly as typed. All of these forms were previously hard parse errors
// -- except 'text', which ClassAd reads as a quoted ATTRIBUTE NAME and silently evaluated to
// undefined, which is the one behaviour this changes.

// captureExpr walks the expression starting at the current token until stop() holds at the
// top parenthesis level (or input ends), advancing past it. It returns the expression
// translated for the ClassAd engine, and the raw source it came from (for column headers and
// error messages).
//
// When lift is non-nil, aggregate calls are hoisted out into placeholder attributes and
// appended to it, so `2 * COUNT(*)` captures as `2 * __agg_0` (see aggexpr.go). CASE arms are
// captured through this same function, so an aggregate inside one is lifted too.
func (p *parser) captureExpr(stop func() bool, lift *[]AggCall) (expr, raw string, err error) {
	defer p.leave()
	if err := p.enter(); err != nil {
		return "", "", err
	}
	if p.atEnd() || stop() {
		return "", "", fmt.Errorf("empty expression")
	}
	start := p.peek().pos
	end, written := start, start
	var b strings.Builder
	depth := 0
	for !p.atEnd() {
		if depth == 0 && stop() {
			break
		}
		t := p.peek()
		// An unmatched closing bracket at the top level ends the expression and is left for
		// the caller to consume. Without this the depth counter goes negative and the stop
		// predicate -- which only fires at depth 0 -- never fires again, so the expression
		// runs to the end of the statement: a window's `OVER (ORDER BY j.ClusterId)` then
		// failed with a stray-parenthesis error instead of reaching its own parser.
		if depth == 0 && (t.kind == tPunct || t.kind == tOp) && (t.text == ")" || t.text == "}") {
			break
		}
		sub, matched, terr := p.translateSQL(lift)
		if terr != nil {
			return "", "", terr
		}
		if matched {
			b.WriteString(p.src[written:t.pos]) // source up to the form we replaced
			b.WriteString(sub)
			end = p.toks[p.pos-1].end
			written = end
			continue
		}
		p.pos++
		end = t.end
		// Nesting: parentheses, and ClassAd list braces. Braces count because a list
		// literal contains commas -- `VALUES ('k', {1, 2, 3})` is two values, not four --
		// and the stop predicate for a VALUES item or a SELECT column fires on a
		// top-level comma. The lexer emits '{' and '}' as single-char operators (it only
		// treats ( ) , as punctuation), so both token kinds have to be considered --
		// but NOT tString, whose text is the unquoted content: `Owner == '{'` must not
		// open a nesting level.
		if t.kind == tPunct || t.kind == tOp {
			switch t.text {
			case "(", "{":
				depth++
			case ")", "}":
				depth--
			}
		}
	}
	b.WriteString(p.src[written:end])
	raw = strings.TrimSpace(p.src[start:end])
	expr = strings.TrimSpace(b.String())
	if raw == "" || expr == "" {
		return "", "", fmt.Errorf("empty expression")
	}
	return expr, raw, nil
}

// translateSQL consumes a SQL form at the current token and returns the ClassAd text to emit
// in its place. matched is false (and nothing consumed) when the token starts no such form,
// which is the common case.
func (p *parser) translateSQL(lift *[]AggCall) (out string, matched bool, err error) {
	t := p.peek()
	switch {
	case lift != nil && t.kind == tIdent && isAggName(strings.ToUpper(t.text)) && p.peekAheadPunct(1, "("):
		call, cerr := p.parseAggCall()
		if cerr != nil {
			return "", false, cerr
		}
		out = fmt.Sprintf("%s%d", aggPlaceholderPrefix, len(*lift))
		*lift = append(*lift, call)
		return out, true, nil

	// A parenthesized SELECT used as a VALUE: `RequestMemory > (SELECT AVG(RequestMemory)
	// FROM history)`. Unlike IN, a scalar subquery IS an operand, so it needs nothing that
	// has already been written through -- it is replaced where it stands by a placeholder
	// attribute, and the value is folded in once the subquery has run.
	case p.inWhere > 0 && p.atPunct("(") && p.peekAheadKeyword(1, "SELECT"):
		inner, serr := p.parseSubquerySelect("a scalar subquery")
		if serr != nil {
			return "", false, serr
		}
		name := fmt.Sprintf("%s%d", scalarPlaceholderPrefix, p.scalarSeq)
		p.scalarSeq++
		p.scalarSubs = append(p.scalarSubs, Subquery{
			Kind: SubqueryScalar, Inner: inner, Placeholder: name,
			Raw: "(SELECT ...)",
		})
		return name, true, nil

	// Anywhere else a parenthesized SELECT is not a value this can stand behind.
	case p.atPunct("(") && p.peekAheadKeyword(1, "SELECT"):
		return "", false, fmt.Errorf("a subquery is only supported in a WHERE clause; " +
			"compute the value with a separate SELECT and write it in")

	// MySQL's full-text predicate. The ClassAd functions it becomes are also callable directly.
	case p.isKeyword("MATCH") && p.peekAheadPunct(1, "("):
		s, merr := p.parseMatchAgainst()
		if merr != nil {
			return "", false, merr
		}
		return s, true, nil

	case p.isKeyword("CASE"):
		s, cerr := p.parseCaseExpr(lift)
		if cerr != nil {
			return "", false, cerr
		}
		return s, true, nil

	// A string literal: the lexer already unquoted it, so re-emit it ClassAd-style. This
	// covers 'text' (SQL) and "text" (ClassAd) alike, and normalizes the escaping.
	case t.kind == tString:
		p.pos++
		return classAdString(t.text), true, nil

	// `x IS NULL` / `x IS NOT NULL` -- ClassAd tests identity against undefined, which the
	// store can also answer from an index (a presence probe).
	case p.isKeyword("IS") && (p.peekKeywordAt(1, "NULL") || (p.peekKeywordAt(1, "NOT") && p.peekKeywordAt(2, "NULL"))):
		p.pos++ // IS
		if p.takeKeyword("NOT") {
			p.pos++ // NULL
			return "isnt undefined", true, nil
		}
		p.pos++ // NULL
		return "is undefined", true, nil

	// IN is refused rather than mistranslated. ClassAd spells membership member(x, {..}),
	// which takes the left operand as an ARGUMENT -- and by the time this sees IN, that
	// operand has already been written through to the output verbatim, so it cannot be
	// moved inside a call. `NOT IN` was worse than unsupported: NOT translated to `!` on
	// its own and the result, `Owner ! IN (...)`, reached the ClassAd parser as a syntax
	// error pointing at the `!`. Say what to write instead.
	case p.isKeyword("IN"), p.isKeyword("NOT") && p.peekKeywordAt(1, "IN"):
		neg := p.isKeyword("NOT")
		form, want := "x IN (a, b)", `member(x, {a, b})`
		if neg {
			form, want = "x NOT IN (a, b)", `!member(x, {a, b})`
		}
		return "", false, fmt.Errorf("%s is not supported; ClassAd spells membership as a "+
			"function, so write %s", form, want)

	// BETWEEN is a join's window and is read where a join's ON clause is read, so one
	// reaching here is one written somewhere a window has no meaning -- a WHERE, a
	// projection, or nested inside a larger expression in an ON. Refused rather than
	// translated, because the range it declares is narrower than the two comparisons it
	// reads like (see BandClause) and quietly answering the wider question would be a
	// different query.
	case p.isKeyword("BETWEEN"), p.isKeyword("NOT") && p.peekKeywordAt(1, "BETWEEN"):
		return "", false, fmt.Errorf("BETWEEN declares the range a JOIN windows on, so it " +
			"is written as a whole conjunct of ON and nowhere else; elsewhere write the " +
			"comparisons, e.g. `x >= a AND x <= b`")

	case p.isKeyword("AND"):
		p.pos++
		return "&&", true, nil
	case p.isKeyword("OR"):
		p.pos++
		return "||", true, nil
	case p.isKeyword("NOT"):
		p.pos++
		return "!", true, nil

	case t.kind == tOp && t.text == "=":
		p.pos++
		return "==", true, nil
	case t.kind == tOp && t.text == "<>":
		p.pos++
		return "!=", true, nil
	}
	return "", false, nil
}

// parseCaseExpr consumes a SQL CASE ... END and returns the ClassAd conditional it means.
// Both SQL forms are accepted:
//
//	CASE WHEN c1 THEN r1 [WHEN c2 THEN r2 ...] [ELSE d] END
//	CASE e WHEN v1 THEN r1 [WHEN v2 THEN r2 ...] [ELSE d] END
//
// The searched form becomes a right-nested conditional chain; the simple form compares the
// operand against each WHEN value first. A missing ELSE yields undefined -- SQL's NULL. The
// result is parenthesized so it composes inside a larger expression (`2 * CASE ... END`).
//
// Arms are captured through captureExpr, so they may themselves contain CASE (a nested END
// is consumed by the inner call and never reaches the outer arm's terminator) and, in a
// SELECT list, aggregates.
func (p *parser) parseCaseExpr(lift *[]AggCall) (string, error) {
	charged := p.caseBytes
	p.pos++ // CASE
	var operand string
	// The simple form puts an operand before the first WHEN. Skip the capture when the next
	// token already ends an arm (`CASE ELSE ...`), so the missing WHEN is reported as such
	// rather than as an empty operand.
	if !p.isKeyword("WHEN") && !p.atCaseArmEnd() {
		op, _, err := p.captureExpr(p.atCaseArmEnd, lift)
		if err != nil {
			return "", fmt.Errorf("CASE operand: %w", err)
		}
		operand = op
	}
	type arm struct{ when, then string }
	var arms []arm
	for p.takeKeyword("WHEN") {
		when, _, err := p.captureExpr(p.atCaseArmEnd, lift)
		if err != nil {
			return "", fmt.Errorf("CASE WHEN: %w", err)
		}
		if !p.takeKeyword("THEN") {
			return "", fmt.Errorf("CASE: expected THEN after WHEN, got %q", p.peek().text)
		}
		then, _, err := p.captureExpr(p.atCaseArmEnd, lift)
		if err != nil {
			return "", fmt.Errorf("CASE THEN: %w", err)
		}
		arms = append(arms, arm{when: when, then: then})
	}
	if len(arms) == 0 {
		return "", fmt.Errorf("CASE: expected at least one WHEN ... THEN")
	}
	out := "undefined" // no ELSE: SQL yields NULL
	if p.takeKeyword("ELSE") {
		els, _, err := p.captureExpr(p.atCaseArmEnd, lift)
		if err != nil {
			return "", fmt.Errorf("CASE ELSE: %w", err)
		}
		out = els
	}
	if !p.takeKeyword("END") {
		return "", fmt.Errorf("CASE: expected END, got %q", p.peek().text)
	}
	// Charged before it is built, so an oversized translation is never allocated.
	const armSyntax = len("(() == ()) ? () : ()")
	size := len("()") + len(out)
	for _, a := range arms {
		size += len(operand) + len(a.when) + len(a.then) + armSyntax
	}
	// The CASEs parsed since charged are inside this one, whose size counts them.
	if p.caseBytes = charged + size; p.caseBytes > maxCaseBytes {
		return "", limitf("CASE: the statement's CASE expressions expand to more than %d bytes; "+
			"nest them less deeply, or use the CASE WHEN <condition> form, which does not repeat an operand",
			maxCaseBytes)
	}
	// Written front to back: `c1 ? (r1) : (c2 ? (r2) : (d))`.
	var b strings.Builder
	b.Grow(size)
	b.WriteByte('(')
	for _, a := range arms {
		if operand != "" {
			b.WriteString("((" + operand + ") == (" + a.when + "))")
		} else {
			b.WriteString("(" + a.when + ")")
		}
		b.WriteString(" ? (" + a.then + ") : (")
	}
	b.WriteString(out)
	b.WriteString(strings.Repeat(")", len(arms)+1))
	return b.String(), nil
}

// atCaseArmEnd reports whether the parser sits at a keyword that ends a CASE arm.
func (p *parser) atCaseArmEnd() bool {
	return p.atEnd() || p.isKeyword("WHEN") || p.isKeyword("THEN") ||
		p.isKeyword("ELSE") || p.isKeyword("END")
}

// peekKeywordAt reports whether the token n ahead is the given keyword.
func (p *parser) peekKeywordAt(n int, kw string) bool {
	t := p.peekAt(n)
	return t.kind == tIdent && strings.EqualFold(t.text, kw)
}

// classAdString renders a string literal in ClassAd syntax. Only the quote and the escape
// character need escaping; every other byte (including UTF-8) passes through, unlike
// strconv.Quote, which would emit \u escapes the ClassAd lexer does not read.
func classAdString(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '"', '\\':
			b.WriteByte('\\')
			b.WriteByte(c)
		case '\n':
			b.WriteString(`\n`)
		case '\t':
			b.WriteString(`\t`)
		default:
			b.WriteByte(c)
		}
	}
	b.WriteByte('"')
	return b.String()
}

// parseMatchAgainst consumes MATCH(cols | *) AGAINST ('query' [IN BOOLEAN MODE]) and returns the
// full-text test it means: textMatch over the columns, or textMatchAll for *. The query
// language is the one textMatch reads -- every word required, "a phrase", prefix*, -excluded --
// which is MySQL's boolean mode with + implied, so IN BOOLEAN MODE is accepted and changes
// nothing; the relevance-ranked natural-language mode has no counterpart and is refused.
func (p *parser) parseMatchAgainst() (string, error) {
	p.pos++ // MATCH
	if err := p.expectPunct("("); err != nil {
		return "", err
	}
	var cols []string
	all := false
	if t := p.peek(); t.kind == tOp && t.text == "*" {
		p.pos++
		all = true
		if err := p.expectPunct(")"); err != nil {
			return "", fmt.Errorf("MATCH(*): %w", err)
		}
	} else {
		var err error
		if cols, err = p.parseIdentList(); err != nil {
			return "", fmt.Errorf("MATCH(...): expected column names or *: %w", err)
		}
	}
	if !p.takeKeyword("AGAINST") {
		return "", fmt.Errorf("MATCH(...) must be followed by AGAINST ('query')")
	}
	if err := p.expectPunct("("); err != nil {
		return "", err
	}
	q := p.peek()
	if q.kind != tString {
		return "", fmt.Errorf("AGAINST expects a quoted query string, got %q", q.text)
	}
	p.pos++
	if p.takeKeyword("IN") {
		if !p.takeKeyword("BOOLEAN") || !p.takeKeyword("MODE") {
			return "", fmt.Errorf("only IN BOOLEAN MODE is supported: every word of the query is required")
		}
	}
	if err := p.expectPunct(")"); err != nil {
		return "", err
	}
	if all {
		return "textMatchAll(" + classAdString(q.text) + ")", nil
	}
	if len(cols) == 1 {
		return "textMatch(" + cols[0] + ", " + classAdString(q.text) + ")", nil
	}
	return "textMatch({" + strings.Join(cols, ", ") + "}, " + classAdString(q.text) + ")", nil
}
