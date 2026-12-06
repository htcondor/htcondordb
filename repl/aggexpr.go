package repl

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections/vm"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
)

// Expressions over aggregates: `SELECT 2 * COUNT(*)`, `SELECT SUM(Cpus) / COUNT(*)`,
// `SELECT SUM(x) > 1000 ? "over" : "under"`.
//
// The parser lifts each aggregate call out of the SELECT expression and leaves a placeholder
// attribute behind (see captureSelectExpr), so execution splits cleanly in two: the store
// still computes only plain aggregates -- nothing about the wire protocol or the server's
// GROUP BY changes -- and the surrounding arithmetic is evaluated here, once per group, by
// the ClassAd engine. Because the residual really is a ClassAd expression, the whole language
// comes with it: ?:, string functions, member(), comparisons, and so on.
//
// aggProjector holds the per-item wiring that turns one aggregate group -- a group tuple plus
// a vector of aggregate values -- into an output row.
type aggProjector struct {
	items    []SelectItem
	compiled []*classad.Expr // per item; nil unless the item has lifted aggregates
	aggAt    []int           // per item, index of its first value in the aggregate vector
	groupAt  []int           // per item, index into the group tuple; -1 if not a group column
	groupCol []string        // group tuple position -> attribute name, for the expression scope

	// having is the compiled post-aggregation filter, nil when the SELECT has none. Its
	// aggregates sit at the END of the value vector (havingAt), after the projection's, so
	// adding a HAVING never shifts an item's own results.
	having    *classad.Expr
	havingAt  int
	havingNum int

	st *Statement // the statement these items came from, for the shared aggregate ordering
}

// newAggProjector wires each SELECT item to its source. groupAt maps an item to its position
// in the group tuple (-1 for items that are not plain group columns), and groupCol names the
// group tuple's columns so an expression can reference them by attribute name.
func newAggProjector(st *Statement, groupAt []int, groupCol []string) (*aggProjector, error) {
	p := &aggProjector{
		st:       st,
		items:    st.Items,
		compiled: make([]*classad.Expr, len(st.Items)),
		aggAt:    make([]int, len(st.Items)),
		groupAt:  groupAt,
		groupCol: groupCol,
	}
	next := 0
	for i, it := range st.Items {
		p.aggAt[i] = next
		next += len(it.aggCalls())
		if len(it.Aggs) == 0 {
			continue
		}
		ex, err := classad.ParseExpr(it.Expr)
		if err != nil {
			return nil, fmt.Errorf("SELECT expression %q: %w", it.Col, err)
		}
		p.compiled[i] = ex
	}
	if st.Having != "" {
		ex, err := classad.ParseExpr(st.Having)
		if err != nil {
			return nil, fmt.Errorf("HAVING %q: %w", st.Having, err)
		}
		p.having = ex
		p.havingAt, p.havingNum = next, len(st.HavingAggs)
	}
	return p, nil
}

// specs returns the aggregates to request, flattened in item order. aggAt[i] indexes each
// item's first result, so the projector can find its own values again in the reply.
func (p *aggProjector) specs() []dbrpc.AggSpec { return aggSpecsFor(p.st) }

// aggCallOrder is THE flattened aggregate list for a statement: every projected item's calls
// in item order, then the HAVING's. The projector indexes into the result vector by position,
// so the specs asked of the server, the values reduced client-side, and the projector's own
// offsets must agree exactly -- which is why they all derive from this one function rather
// than each walking the statement. (They did not, once, and every aggregate HAVING silently
// filtered out every group.)
func aggCallOrder(st *Statement) []AggCall {
	var out []AggCall
	for _, it := range st.Items {
		out = append(out, it.aggCalls()...)
	}
	return append(out, st.HavingAggs...)
}

// aggSpecsFor renders aggCallOrder as the wire specs.
func aggSpecsFor(st *Statement) []dbrpc.AggSpec {
	calls := aggCallOrder(st)
	if len(calls) == 0 {
		return nil
	}
	out := make([]dbrpc.AggSpec, len(calls))
	for i, a := range calls {
		spec := dbrpc.AggSpec{Func: aggFunc(a.Func), Arg: a.Arg, Filter: a.Filter, Param: a.Param}
		if a.ArgExpr {
			// Arg stays the expression's text, the column's label; Expr is what the server
			// evaluates.
			spec.Expr = a.Arg
		}
		if spec.Func == db.AggUser {
			// The selector says "user-defined"; the NAME is what says which one, and it is
			// the only part of the request that identifies it. The server resolves it
			// against its own registry.
			spec.UserFunc = a.Func
		}
		out[i] = spec
	}
	return out
}

func (p *aggProjector) columns() []string {
	cols := make([]string, len(p.items))
	for i, it := range p.items {
		cols[i] = it.Header()
	}
	return cols
}

// keep reports whether a group survives the HAVING filter. A SELECT with no HAVING keeps
// every group; a filter that does not evaluate to true drops one (an undefined or error
// result is not true, as everywhere else in ClassAd).
func (p *aggProjector) keep(group, values []string) bool {
	if p.having == nil {
		return true
	}
	ad := classad.New()
	for k := 0; k < p.havingNum; k++ {
		setLiteral(ad, fmt.Sprintf("%s%d", aggPlaceholderPrefix, k), at(values, p.havingAt+k))
	}
	p.bindGroup(ad, group)
	b, err := p.having.Eval(ad).BoolValue()
	return err == nil && b
}

// project renders one output row from a group tuple and its aggregate values: the display
// cells the table prints, and beside them the projected ad -- one attribute per selected
// item, under the item's header, holding the value that item evaluated to. Both come out of
// the same pass, so the table and the ad-shaped formats can never disagree about what a
// cell holds.
//
// groupVals is the group tuple AS VALUES, one per group column, aligned with group. Every
// aggregate reply carries it: the server sends tagged value cells where it can, and the
// client reads the group's text back where it cannot, so a group key is exact against any
// server -- which is what keeps the string "123" a string here, where its label alone could
// only be guessed at. The client-side grouping paths keep the value each key was rendered
// from and pass it the same way.
//
// A nil ad means this row cannot be projected, and the caller then drops the projection for
// the whole result rather than serializing a guess.
func (p *aggProjector) project(group []string, groupVals []classad.Value, values []string) ([]string, *classad.ClassAd) {
	row := make([]string, len(p.items))
	ad, whole := classad.New(), true
	for i, it := range p.items {
		var v classad.Value
		switch {
		case p.compiled[i] != nil:
			v = p.compiled[i].Eval(p.scope(i, group, values))
			row[i] = valueDisplay(v)
		case it.IsAggregate():
			// AN AGGREGATE'S OUTPUT CROSSES AS RENDERED TEXT, which is what separates
			// it from a group key. A group cell carries the group's faithful text, so
			// a string key arrives quoted and reads back exactly; an aggregate cell
			// carries the result the way the table would print it, so a string result
			// arrives bare and a composite one arrives in Go's own `[1 2 3]` rather
			// than as a list literal. There is nothing to parse exactly, so the text
			// is read the way a reader of the table reads it.
			//
			// The gap that leaves is narrow. COUNT, SUM, AVG, MIN and MAX produce a
			// number, `undefined` or `error` and nothing else, so only a user-defined
			// aggregate returning a string can be retyped here -- and one returning a
			// string that spells a number arrives as that number. Leaving the cell as
			// text would not help, since the same text is all that arrives; closing it
			// takes a typed aggregate cell on the wire.
			row[i] = at(values, p.aggAt[i])
			v = CellValue(row[i])
		default:
			gi := p.groupAt[i]
			row[i] = groupDisplay(at(group, gi))
			switch {
			case gi < 0:
				// An item that names no group column at all. Its cell is empty, in
				// the table and in every other format, and an empty string is what
				// each of them shows -- so the ad says the same thing they do.
				v = classad.NewStringValue(row[i])
			case gi < len(groupVals):
				v = groupVals[gi]
			default:
				// No value for a group column. Nothing here can recover one -- a
				// label is a rendering, and the kinds that render alike are exactly
				// the ones that matter -- so the row goes untyped rather than
				// typed wrongly.
				whole = false
			}
		}
		if whole {
			insertValue(ad, it.Header(), v)
		}
	}
	if !whole {
		return row, nil
	}
	return row, ad
}

// groupLabel renders a value as a group LABEL: the key a client-side grouping path groups
// on, in the same spelling the store's own group keys arrive in.
//
// It is v.String(), not valueDisplay, and the difference is the whole point. A label decides
// which rows are one row of the answer, so it has to tell apart the values that print alike:
// a string arrives quoted, which keeps the string "4" out of the group of the number 4 and
// the string "true" out of the group of the boolean. Every other kind renders identically
// either way, so a number, a bool, undefined, error, a list and a nested ad all label exactly
// as they display.
//
// groupDisplay takes the quotes back off for the output cell, and setLiteral reads the label
// back as the value it names when a projected expression or a HAVING reads a group column by
// name -- so one faithful spelling serves the grouping, the cell and the scope.
func groupLabel(v classad.Value) string { return v.String() }

// groupDisplay turns a group label into an output cell.
//
// A group label is FAITHFUL: it is the key the store grouped on as well as the name it
// reports, so a string arrives quoted and that is the whole of what keeps the string "4"
// out of the group of the number 4. A cell is DISPLAY, where every other string in a result
// row appears unquoted, so the quotes come off here -- through the ClassAd parser rather
// than by trimming, since a string holding a quote or a backslash is escaped inside them.
//
// A label that is not a quoted string is passed through unchanged, which covers the numbers
// and bare `undefined` the store sends and the already-display labels the client-side
// grouping paths build.
func groupDisplay(label string) string {
	if len(label) < 2 || label[0] != '"' {
		return label
	}
	ex, err := classad.ParseExpr(label)
	if err != nil {
		return label
	}
	if v := ex.Eval(classad.New()); v.IsString() {
		s, _ := v.StringValue()
		return s
	}
	return label
}

// scope builds the ClassAd an expression item is evaluated against: its own aggregates bound
// to __agg_0, __agg_1, ... in the order they appeared, plus every group column bound by
// attribute name, so `SUM(Cpus) / COUNT(*)` and `Owner` can both appear in one expression.
func (p *aggProjector) scope(i int, group, values []string) *classad.ClassAd {
	ad := classad.New()
	for k := range p.items[i].Aggs {
		setLiteral(ad, fmt.Sprintf("%s%d", aggPlaceholderPrefix, k), at(values, p.aggAt[i]+k))
	}
	p.bindGroup(ad, group)
	return ad
}

// bindGroup binds every group column into an evaluation scope by attribute name, so a group
// column can appear in a projected expression or in the HAVING filter.
func (p *aggProjector) bindGroup(ad *classad.ClassAd, group []string) {
	// A join's group column is a dotted PATH, `h.Owner`, and an expression reads it as a
	// select over the row's h member. Binding it as a flat attribute of that name would
	// leave the select unresolved, so every HAVING over a grouped join would drop every
	// group -- the silent-empty-result failure HAVING's own scope check exists to prevent.
	// So paths are rebuilt as nested members, and a bare name binds flat as before.
	tree := pathTree{}
	for gi, name := range p.groupCol {
		if name == "" {
			continue
		}
		if !strings.Contains(name, ".") {
			setLiteral(ad, name, at(group, gi))
			continue
		}
		tree.put(strings.Split(name, "."), at(group, gi))
	}
	tree.materialize(ad)
}

// pathTree collects dotted group-column paths so each member ad is built once, however many
// of its attributes are grouped. Binding them one at a time would need each nested ad read
// back out to be extended.
type pathTree struct {
	leaves map[string]string
	kids   map[string]*pathTree
}

func (t *pathTree) put(parts []string, v string) {
	if len(parts) == 1 {
		if t.leaves == nil {
			t.leaves = map[string]string{}
		}
		t.leaves[parts[0]] = v
		return
	}
	if t.kids == nil {
		t.kids = map[string]*pathTree{}
	}
	k := t.kids[parts[0]]
	if k == nil {
		k = &pathTree{}
		t.kids[parts[0]] = k
	}
	k.put(parts[1:], v)
}

func (t *pathTree) materialize(ad *classad.ClassAd) {
	for name, v := range t.leaves {
		setLiteral(ad, name, v)
	}
	for name, kid := range t.kids {
		member := classad.New()
		kid.materialize(member)
		ad.InsertAttrClassAd(name, member)
	}
}

// setLiteral binds one wire value into the evaluation scope. Aggregate and group values
// arrive as display text, so a numeric one is bound as a number and anything else as a
// string -- an empty value is left undefined, which is what a missing group is.
func setLiteral(ad *classad.ClassAd, name, v string) {
	if v == "" {
		return
	}
	if n, err := strconv.ParseInt(v, 10, 64); err == nil {
		ad.InsertAttr(name, n)
		return
	}
	if f, err := strconv.ParseFloat(v, 64); err == nil {
		ad.InsertAttrFloat(name, f)
		return
	}
	if b, err := strconv.ParseBool(v); err == nil {
		ad.InsertAttrBool(name, b)
		return
	}
	ad.InsertAttrString(name, strings.Trim(v, `"`))
}

func at(vals []string, i int) string {
	if i < 0 || i >= len(vals) {
		return ""
	}
	return vals[i]
}

// rejectAggExprs refuses expressions over aggregates where only a plain aggregate will do --
// a materialized view stores raw metrics, and a WATCH streams rows rather than groups.
func rejectAggExprs(items []SelectItem, what string) error {
	for _, it := range items {
		if len(it.Aggs) > 0 {
			return fmt.Errorf("%s does not support expressions over aggregates (%s); "+
				"select the aggregate itself", what, it.Col)
		}
	}
	return nil
}

// reduceAggs computes every aggregate the SELECT needs over one group's ads, flattened in
// the same item order aggSpecs uses -- so a client-side group produces the value vector the
// projector expects from the server.
func reduceAggs(st *Statement, ads []*classad.ClassAd) ([]string, error) {
	calls := aggCallOrder(st)
	vals := make([]string, len(calls))
	for i, a := range calls {
		v, err := aggregateAds(a, ads)
		if err != nil {
			return nil, err
		}
		vals[i] = v
	}
	return vals, nil
}

// validateHaving rejects a HAVING that reads an attribute the group cannot supply. Once rows
// are reduced, only the GROUP BY columns and the lifted aggregates are in scope; any other
// reference evaluates to undefined and quietly drops every group -- exactly the class of
// silent wrong answer HAVING exists to prevent, so it is an error instead.
func validateHaving(st *Statement) error {
	if st.Having == "" {
		return nil
	}
	q, err := vm.Parse(st.Having)
	if err != nil {
		return fmt.Errorf("HAVING is not a valid expression: %w", err)
	}
	inScope := map[string]bool{}
	for _, g := range st.GroupBy {
		inScope[strings.ToLower(g)] = true
	}
	// A projected group column is bound by name too (the bucketed paths address the group
	// tuple positionally but still bind each column's attribute name and alias).
	for _, it := range st.Items {
		if it.GroupLevel() {
			continue
		}
		inScope[strings.ToLower(it.Col)] = true
		if it.Alias != "" {
			inScope[strings.ToLower(it.Alias)] = true
		}
	}
	// Over a join a reference is a qualified PATH, and ReadAttrs reports only the leaf it
	// selects from -- `h.Owner` reads as "h", which is in no group. So the paths are
	// collected whole and compared against the group terms, which are written the same way.
	refs := q.ReadAttrs()
	if st.IsJoin() {
		refs = joinExprRefs(st.Having)
	}
	for _, a := range refs {
		la := strings.ToLower(a)
		if strings.HasPrefix(la, strings.ToLower(aggPlaceholderPrefix)) || inScope[la] {
			continue
		}
		return fmt.Errorf("HAVING: %q is neither a GROUP BY column nor inside an aggregate "+
			"(did you mean WHERE, which filters rows before grouping?)", a)
	}
	return nil
}

// filterAds narrows a group's ads to those satisfying a per-aggregate FILTER, for the
// client-side reductions (AS OF and time_bucket). A filter that fails to compile drops
// every row rather than silently admitting them all; the server rejects such a filter
// outright, so this only guards the paths that never reach it.
func filterAds(filter string, ads []*classad.ClassAd) []*classad.ClassAd {
	q, err := vm.Parse(filter)
	if err != nil {
		return nil
	}
	out := make([]*classad.ClassAd, 0, len(ads))
	for _, ad := range ads {
		if q.Matches(ad) {
			out = append(out, ad)
		}
	}
	return out
}
