package server

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/PelicanPlatform/classad/ast"
	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections/wire"
	"github.com/htcondor/golang-htcondor/authz"
)

// Policy expressions (docs/design/table-acl.md §5.2, §5.3, §5.6).
//
// A policy expression is a ClassAd expression over one row. It is checked when a statement
// stores it and again whenever a stored policy is loaded (CheckPolicyExpr): pure and
// deterministic -- built-in functions that depend only on their arguments, and the identity
// functions -- with no reference outside the row, at most MaxPolicyExprLen bytes and no deeper
// than the store reads back. Before a policy is applied it is bound to a connection's
// identities (BindPolicyExpr): each identity function becomes a literal, so what reaches the
// store is an ordinary ClassAd expression the planner can probe an index with.

// MaxPolicyExprLen bounds a policy expression's text.
const MaxPolicyExprLen = 4096

// The identity functions, folded.
const (
	fnCurrentUser       = "current_user"
	fnSessionUser       = "session_user"
	fnCurrentUserName   = "current_user_name"
	fnCurrentUserDomain = "current_user_domain"
	fnSameUser          = "same_user"
	fnInGroup           = "in_group"
)

// refusedFunctions are the built-ins a policy may not call, and why.
var refusedFunctions = map[string]string{
	"time":              "reads the clock",
	"formattime":        "reads the clock when given no time",
	"random":            "is not deterministic",
	"eval":              "evaluates an expression not known when the policy is checked",
	"unparse":           "reads an expression rather than a value",
	"countmatches":      "evaluates in another scope",
	"evalineachcontext": "evaluates in another scope",
	"textmatchall":      "evaluates in another scope",
}

// CheckPolicyExpr checks a policy expression and returns its canonical text: the form stored and
// later bound. The error says which rule it breaks.
func CheckPolicyExpr(text string) (string, error) {
	if strings.TrimSpace(text) == "" {
		return "", fmt.Errorf("an empty policy expression")
	}
	if len(text) > MaxPolicyExprLen {
		return "", fmt.Errorf("the policy expression is %d bytes; at most %d", len(text), MaxPolicyExprLen)
	}
	e, err := classad.ParseExpr(text)
	if err != nil {
		return "", fmt.Errorf("the policy expression does not parse: %w", err)
	}
	if err := checkPolicyNode(e.AST(), 0); err != nil {
		return "", err
	}
	canon := printExpr(e.AST())
	if len(canon) > MaxPolicyExprLen {
		return "", fmt.Errorf("the policy expression is %d bytes in canonical form; at most %d", len(canon), MaxPolicyExprLen)
	}
	return canon, nil
}

func checkPolicyNode(n ast.Expr, depth int) error {
	if depth > wire.MaxDepth {
		return fmt.Errorf("the policy expression nests deeper than %d", wire.MaxDepth)
	}
	d := depth + 1
	switch x := n.(type) {
	case nil:
		return fmt.Errorf("an empty sub-expression")
	case *ast.RealLiteral:
		if math.IsInf(x.Value, 0) || math.IsNaN(x.Value) {
			return fmt.Errorf("a real literal out of range; a policy stores only reals it can print back")
		}
		return nil
	case *ast.IntegerLiteral, *ast.StringLiteral, *ast.BooleanLiteral,
		*ast.UndefinedLiteral, *ast.ErrorLiteral:
		return nil
	case *ast.AttributeReference:
		if strings.EqualFold(x.Name, "CurrentTime") {
			// The engine answers CurrentTime from the clock when the row does not define it.
			return fmt.Errorf("%s reads the clock; a policy must be pure and deterministic", x.String())
		}
		if x.Scope == ast.NoScope && scopeWord(x.Name) {
			// MY, TARGET or PARENT as a value is a whole ad, not an attribute of the row.
			return fmt.Errorf("%s names an ad, not an attribute; a policy reads the row's attributes (write MY.Attr or Attr)", x.Name)
		}
		switch x.Scope {
		case ast.NoScope, ast.MyScope:
			return nil
		}
		return fmt.Errorf("%s refers outside the row; a policy reads one row", x.String())
	case *ast.ParenExpr:
		return checkPolicyNode(x.Inner, d)
	case *ast.UnaryOp:
		return checkPolicyNode(x.Expr, d)
	case *ast.BinaryOp:
		if err := checkPolicyNode(x.Left, d); err != nil {
			return err
		}
		return checkPolicyNode(x.Right, d)
	case *ast.ConditionalExpr:
		for _, c := range []ast.Expr{x.Condition, x.TrueExpr, x.FalseExpr} {
			if err := checkPolicyNode(c, d); err != nil {
				return err
			}
		}
		return nil
	case *ast.ElvisExpr:
		if err := checkPolicyNode(x.Left, d); err != nil {
			return err
		}
		return checkPolicyNode(x.Right, d)
	case *ast.SelectExpr:
		if strings.EqualFold(x.Attr, "CurrentTime") {
			return fmt.Errorf("%s reads the clock; a policy must be pure and deterministic", x.String())
		}
		if !rowAttrPath(x.Record) {
			return fmt.Errorf("%s: a policy selects only from a row attribute (Attr.Field)", x.String())
		}
		return checkPolicyNode(x.Record, d)
	case *ast.SubscriptExpr:
		// Only a list element by a constant position: a string or computed index can name an
		// attribute of a record, CurrentTime among them.
		if _, ok := unparenNode(x.Index).(*ast.IntegerLiteral); !ok {
			return fmt.Errorf("%s: a policy indexes only a list, by a constant position", x.String())
		}
		if err := checkPolicyNode(x.Container, d); err != nil {
			return err
		}
		return checkPolicyNode(x.Index, d)
	case *ast.ListLiteral:
		for _, el := range x.Elements {
			if err := checkPolicyNode(el, d); err != nil {
				return err
			}
		}
		return nil
	case *ast.RecordLiteral, *ast.ClassAd:
		// A policy compares a row's values; a record of its own adds nothing a policy needs and
		// can carry attribute names (CurrentTime) the checks above would have to follow into it.
		return fmt.Errorf("a policy may not contain a record literal")
	case *ast.FunctionCall:
		name := strings.ToLower(x.Name)
		switch name {
		case fnCurrentUser, fnSessionUser, fnCurrentUserName, fnCurrentUserDomain:
			if len(x.Args) != 0 {
				return fmt.Errorf("%s() takes no arguments", x.Name)
			}
			return nil
		case fnSameUser:
			if len(x.Args) != 2 {
				return fmt.Errorf("same_user() takes two arguments")
			}
		case fnInGroup:
			return fmt.Errorf("in_group() is reserved and not supported yet")
		default:
			if why, refused := refusedFunctions[name]; refused {
				return fmt.Errorf("%s() %s; a policy must be pure and deterministic", x.Name, why)
			}
			if !classad.BuiltinFunctionName(name) {
				return fmt.Errorf("%s() is not a built-in function; a policy may not call a user function "+
					"(the code behind its name can change)", x.Name)
			}
		}
		for _, a := range x.Args {
			if err := checkPolicyNode(a, d); err != nil {
				return err
			}
		}
		return nil
	}
	return fmt.Errorf("a policy may not contain %T", n)
}

// BindIdentity is who a policy is bound for: the acting identity (current_user) and the
// connected one (session_user).
type BindIdentity struct {
	Acting  Identity
	Session Identity
}

// BindPolicyExpr binds a checked policy expression to id: each identity function becomes a
// literal, and same_user() an equivalent expression of built-ins. A comparison with an identity
// keeps its equality, so it reaches the planner as an index probe: `same_user(User,
// current_user())` binds to `((User == "alice@x.org") && (substr(User, 0, 6) =?= "alice@"))`
// -- a case-insensitive probe, then the exact user part.
func BindPolicyExpr(canon string, id BindIdentity) (string, error) {
	e, err := classad.ParseExpr(canon)
	if err != nil {
		return "", err
	}
	usesActing, usesSession := identityUses(e.AST())
	if (usesActing && !id.Acting.named()) || (usesSession && !id.Session.named()) {
		// An identity function for a session with no proven identity: the policy admits nothing
		// rather than comparing a row with undefined, which =!= and isUndefined() would admit.
		return "false", nil
	}
	b := bindNode(e.AST(), id)
	if err := checkPolicyNode(b, 0); err != nil {
		return "", err
	}
	return printExpr(b), nil
}

// identityUses reports whether e calls an identity function of the acting identity
// (current_user and its parts) and of the session's (session_user).
func identityUses(e ast.Expr) (acting, session bool) {
	var walk func(n ast.Expr)
	walk = func(n ast.Expr) {
		switch x := n.(type) {
		case *ast.FunctionCall:
			switch strings.ToLower(x.Name) {
			case fnCurrentUser, fnCurrentUserName, fnCurrentUserDomain:
				acting = true
			case fnSessionUser:
				session = true
			}
			for _, a := range x.Args {
				walk(a)
			}
		case *ast.ParenExpr:
			walk(x.Inner)
		case *ast.UnaryOp:
			walk(x.Expr)
		case *ast.BinaryOp:
			walk(x.Left)
			walk(x.Right)
		case *ast.ConditionalExpr:
			walk(x.Condition)
			walk(x.TrueExpr)
			walk(x.FalseExpr)
		case *ast.ElvisExpr:
			walk(x.Left)
			walk(x.Right)
		case *ast.SelectExpr:
			walk(x.Record)
		case *ast.SubscriptExpr:
			walk(x.Container)
			walk(x.Index)
		case *ast.ListLiteral:
			for _, el := range x.Elements {
				walk(el)
			}
		case *ast.RecordLiteral:
			walk(x.ClassAd)
		case *ast.ClassAd:
			for _, a := range x.Attributes {
				walk(a.Value)
			}
		}
	}
	walk(e)
	return acting, session
}

func identityLiteral(id Identity) ast.Expr {
	if !id.named() {
		return &ast.UndefinedLiteral{}
	}
	return &ast.StringLiteral{Value: exactIdentity(id.User)}
}

func bindNode(n ast.Expr, id BindIdentity) ast.Expr {
	switch x := n.(type) {
	case *ast.ParenExpr:
		return &ast.ParenExpr{Inner: bindNode(x.Inner, id)}
	case *ast.UnaryOp:
		return &ast.UnaryOp{Op: x.Op, Expr: bindNode(x.Expr, id)}
	case *ast.BinaryOp:
		return &ast.BinaryOp{Op: x.Op, Left: bindNode(x.Left, id), Right: bindNode(x.Right, id)}
	case *ast.ConditionalExpr:
		return &ast.ConditionalExpr{Condition: bindNode(x.Condition, id), TrueExpr: bindNode(x.TrueExpr, id),
			FalseExpr: bindNode(x.FalseExpr, id)}
	case *ast.ElvisExpr:
		return &ast.ElvisExpr{Left: bindNode(x.Left, id), Right: bindNode(x.Right, id)}
	case *ast.SelectExpr:
		return &ast.SelectExpr{Record: bindNode(x.Record, id), Attr: x.Attr}
	case *ast.SubscriptExpr:
		return &ast.SubscriptExpr{Container: bindNode(x.Container, id), Index: bindNode(x.Index, id)}
	case *ast.ListLiteral:
		out := &ast.ListLiteral{Elements: make([]ast.Expr, len(x.Elements))}
		for i, el := range x.Elements {
			out.Elements[i] = bindNode(el, id)
		}
		return out
	case *ast.RecordLiteral:
		ca, ok := bindNode(x.ClassAd, id).(*ast.ClassAd)
		if !ok {
			return &ast.ErrorLiteral{} // cannot happen; a policy holds no record literal (checkPolicyNode)
		}
		return &ast.RecordLiteral{ClassAd: ca}
	case *ast.ClassAd:
		out := &ast.ClassAd{}
		for _, a := range x.Attributes {
			out.Attributes = append(out.Attributes, &ast.AttributeAssignment{Name: a.Name, Value: bindNode(a.Value, id)})
		}
		return out
	case *ast.FunctionCall:
		name := strings.ToLower(x.Name)
		switch name {
		case fnCurrentUser:
			return identityLiteral(id.Acting)
		case fnSessionUser:
			return identityLiteral(id.Session)
		case fnCurrentUserName, fnCurrentUserDomain:
			if !id.Acting.named() {
				return &ast.UndefinedLiteral{}
			}
			user, domain, _ := strings.Cut(exactIdentity(id.Acting.User), "@")
			if name == fnCurrentUserName {
				return &ast.StringLiteral{Value: user}
			}
			return &ast.StringLiteral{Value: domain}
		case fnSameUser:
			return bindSameUser(bindNode(x.Args[0], id), bindNode(x.Args[1], id))
		}
		out := &ast.FunctionCall{Name: x.Name, Args: make([]ast.Expr, len(x.Args))}
		for i, a := range x.Args {
			out.Args[i] = bindNode(a, id)
		}
		return out
	}
	return n
}

// userForm reports whether s is user@domain: one '@' with both parts non-empty.
func userForm(s string) (user string, ok bool) {
	u, d, found := strings.Cut(s, "@")
	return u, found && u != "" && d != "" && !strings.Contains(d, "@")
}

func literalString(n ast.Expr) (string, bool, bool) {
	for {
		p, ok := n.(*ast.ParenExpr)
		if !ok {
			break
		}
		n = p.Inner
	}
	switch x := n.(type) {
	case *ast.StringLiteral:
		return x.Value, true, true
	case *ast.IntegerLiteral, *ast.RealLiteral, *ast.BooleanLiteral, *ast.UndefinedLiteral, *ast.ErrorLiteral,
		*ast.ListLiteral, *ast.RecordLiteral, *ast.ClassAd:
		return "", false, true // a literal, not a string: same_user is false
	}
	return "", false, false
}

// bindSameUser is same_user(a, b) over built-ins: HTCondor's comparison (authz.SameUser), user
// part exact and domain without regard to case, and false unless both are strings of the form
// user@domain.
func bindSameUser(a, b ast.Expr) ast.Expr {
	as, aStr, aLit := literalString(a)
	bs, bStr, bLit := literalString(b)
	switch {
	case aLit && bLit:
		_, okA := userForm(as)
		_, okB := userForm(bs)
		return &ast.BooleanLiteral{Value: aStr && bStr && okA && okB && authz.SameUser(as, bs)}
	case aLit || bLit:
		lit, litStr, other := as, aStr, b
		if bLit {
			lit, litStr, other = bs, bStr, a
		}
		user, ok := userForm(lit)
		if !litStr || !ok {
			return &ast.BooleanLiteral{Value: false}
		}
		// == folds case: a probe that admits a superset, which the identical prefix narrows to the
		// exact user part. A non-string other makes both error, which admits nothing.
		probe := &ast.BinaryOp{Op: "==", Left: other, Right: &ast.StringLiteral{Value: lit}}
		exact := &ast.BinaryOp{Op: "=?=", Right: &ast.StringLiteral{Value: user + "@"},
			Left: &ast.FunctionCall{Name: "substr", Args: []ast.Expr{other, &ast.IntegerLiteral{Value: 0},
				&ast.IntegerLiteral{Value: int64(len(user) + 1)}}}}
		return &ast.ParenExpr{Inner: &ast.BinaryOp{Op: "&&", Left: probe, Right: exact}}
	}
	// Neither side is known when the policy is bound: compare both in full.
	form := func(x ast.Expr) ast.Expr {
		return &ast.FunctionCall{Name: "regexp", Args: []ast.Expr{&ast.StringLiteral{Value: "^[^@]+@[^@]+$"}, x}}
	}
	// The form check above leaves one '@' between non-empty parts, so split's first token is the
	// user part.
	userPart := func(x ast.Expr) ast.Expr {
		return &ast.SubscriptExpr{Container: &ast.FunctionCall{Name: "split", Args: []ast.Expr{x, &ast.StringLiteral{Value: "@"}}},
			Index: &ast.IntegerLiteral{Value: 0}}
	}
	terms := []ast.Expr{
		&ast.FunctionCall{Name: "isString", Args: []ast.Expr{a}},
		&ast.FunctionCall{Name: "isString", Args: []ast.Expr{b}},
		form(a), form(b),
		&ast.BinaryOp{Op: "==", Left: a, Right: b},
		&ast.BinaryOp{Op: "=?=", Left: userPart(a), Right: userPart(b)},
	}
	out := terms[0]
	for _, t := range terms[1:] {
		out = &ast.BinaryOp{Op: "&&", Left: out, Right: t}
	}
	return &ast.ParenExpr{Inner: out}
}

// printExpr renders an expression as text the store parses back to the same expression. The
// AST's own String is a debug form: it prints a real with no fraction as an integer.
func printExpr(n ast.Expr) string {
	switch x := n.(type) {
	case *ast.RealLiteral:
		if math.IsInf(x.Value, 0) || math.IsNaN(x.Value) {
			return "error" // never stored (CheckPolicyExpr refuses it); error admits nothing
		}
		s := strconv.FormatFloat(x.Value, 'g', -1, 64)
		if !strings.ContainsAny(s, ".eE") {
			s += ".0"
		}
		return s
	case *ast.ParenExpr:
		switch x.Inner.(type) {
		case *ast.ParenExpr, *ast.UnaryOp, *ast.BinaryOp, *ast.ConditionalExpr, *ast.ElvisExpr:
			return printExpr(x.Inner) // already parenthesized: printing is idempotent
		}
		return "(" + printExpr(x.Inner) + ")"
	case *ast.UnaryOp:
		return "(" + x.Op + printExpr(x.Expr) + ")"
	case *ast.BinaryOp:
		return "(" + printExpr(x.Left) + " " + x.Op + " " + printExpr(x.Right) + ")"
	case *ast.ConditionalExpr:
		return "(" + printExpr(x.Condition) + " ? " + printExpr(x.TrueExpr) + " : " + printExpr(x.FalseExpr) + ")"
	case *ast.ElvisExpr:
		return "(" + printExpr(x.Left) + " ?: " + printExpr(x.Right) + ")"
	case *ast.SelectExpr:
		sep := "."
		switch x.Record.(type) {
		case *ast.IntegerLiteral, *ast.RealLiteral:
			sep = " ."
		}
		return printExpr(x.Record) + sep + ast.QuoteAttributeName(x.Attr)
	case *ast.SubscriptExpr:
		return printExpr(x.Container) + "[" + printExpr(x.Index) + "]"
	case *ast.ListLiteral:
		parts := make([]string, len(x.Elements))
		for i, el := range x.Elements {
			parts[i] = printExpr(el)
		}
		return "{" + strings.Join(parts, ", ") + "}"
	case *ast.RecordLiteral:
		return printExpr(x.ClassAd)
	case *ast.ClassAd:
		parts := make([]string, len(x.Attributes))
		for i, a := range x.Attributes {
			parts[i] = ast.QuoteAttributeName(a.Name) + " = " + printExpr(a.Value)
		}
		return "[" + strings.Join(parts, "; ") + "]"
	case *ast.FunctionCall:
		parts := make([]string, len(x.Args))
		for i, a := range x.Args {
			parts[i] = printExpr(a)
		}
		return x.Name + "(" + strings.Join(parts, ", ") + ")"
	case nil:
		return ""
	}
	return n.String()
}

func unparenNode(e ast.Expr) ast.Expr {
	for {
		p, ok := e.(*ast.ParenExpr)
		if !ok {
			return e
		}
		e = p.Inner
	}
}

// scopeWord reports whether name is MY, TARGET or PARENT, which as a bare reference is an ad.
func scopeWord(name string) bool {
	switch strings.ToUpper(name) {
	case "MY", "TARGET", "PARENT":
		return true
	}
	return false
}

// rowAttrPath reports whether e is a path into the row: an attribute of it (Attr, MY.Attr) or a
// field of one (Attr.Field...).
func rowAttrPath(e ast.Expr) bool {
	switch x := unparenNode(e).(type) {
	case *ast.AttributeReference:
		return (x.Scope == ast.NoScope || x.Scope == ast.MyScope) && !scopeWord(x.Name)
	case *ast.SelectExpr:
		return rowAttrPath(x.Record)
	}
	return false
}
