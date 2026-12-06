// Package hardad supplies ads holding the values text forms of a ClassAd get wrong, and an exact
// comparison, for tests of every path that serializes an ad.
package hardad

import (
	"fmt"
	"math/rand/v2"
	"strings"

	"github.com/PelicanPlatform/classad/ast"
	"github.com/PelicanPlatform/classad/classad"
)

// Strings are values old-ClassAd text cannot carry, or carries only with care: newlines, carriage
// returns, tabs, quotes, backslashes (a trailing one too), NUL, bytes that are not UTF-8, comment
// and delimiter look-alikes, a later line that reads as an assignment, and a long value.
var Strings = []string{
	"CREATE SCHEDULE nightly\nEVERY 1d\nAS INSERT INTO daily SELECT Owner, COUNT(*) AS Jobs\n  FROM history WHERE Owner = \"alice\"\n",
	"a\nb", "a\r\nb", "a\rb", "\n", "\nX = 1\n", "trailing\n", "\tlead\ttab",
	"quote\"inside", "\"", "q\"\nr", "back\\slash", "back\\", "\\", "\\\"", "x\\ny",
	"nul\x00byte", "bad\xff\xfeutf8", "/* not a comment", "// nor this", "# nor this",
	"semi;colon", "=", "]", "[", "' single", "é世\U0001F600", "plain", "",
	strings.Repeat("long\n", 20000),
}

// Alphabet is the bytes the text forms treat specially, for drawing random strings.
const Alphabet = "ab=;\n\r\t\"'\\/*#[] \x00\xff"

// RandomString draws a string of up to max bytes from Alphabet.
func RandomString(rng *rand.Rand, max int) string {
	b := make([]byte, rng.IntN(max+1))
	for i := range b {
		b[i] = Alphabet[rng.IntN(len(Alphabet))]
	}
	return string(b)
}

// Ad builds a job-history-shaped ad holding s as a whole value, inside a list, inside a nested ad
// (directly and in a list there), and inside an expression. id makes GlobalJobId unique.
func Ad(id int, s string) *classad.ClassAd {
	ad := classad.New()
	ad.InsertAttrString("GlobalJobId", fmt.Sprintf("ap#%d.0#1700000000", id))
	ad.InsertAttr("ClusterId", int64(id))
	ad.InsertAttr("ProcId", 0)
	ad.InsertAttr("CompletionDate", 1700000000+int64(id))
	ad.InsertAttrString("Statement", s)
	ad.Insert("List", &ast.ListLiteral{Elements: []ast.Expr{
		&ast.StringLiteral{Value: s}, &ast.IntegerLiteral{Value: 1}, &ast.StringLiteral{Value: s + s},
	}})
	ad.Insert("Nested", &ast.RecordLiteral{ClassAd: &ast.ClassAd{Attributes: []*ast.AttributeAssignment{
		{Name: "S", Value: &ast.StringLiteral{Value: s}},
		{Name: "L", Value: &ast.ListLiteral{Elements: []ast.Expr{&ast.StringLiteral{Value: s}}}},
	}}})
	ad.Insert("Expr", &ast.BinaryOp{Op: "==", Left: ast.NewAttributeReference("Statement", ast.NoScope),
		Right: &ast.FunctionCall{Name: "strcat", Args: []ast.Expr{&ast.StringLiteral{Value: s}, &ast.StringLiteral{Value: "!"}}}})
	return ad
}

// Ads is Ad over every one of Strings, ids from first.
func Ads(first int) []*classad.ClassAd {
	out := make([]*classad.ClassAd, len(Strings))
	for i, s := range Strings {
		out[i] = Ad(first+i, s)
	}
	return out
}

// Same reports how got differs from want, or nil when it holds exactly want's attributes, each the
// same expression with every string literal equal byte for byte. Private attributes count.
func Same(want, got *classad.ClassAd) error {
	if got == nil {
		return fmt.Errorf("no ad, want %s", want.StringWithPrivate())
	}
	wa, ga := want.AST().Attributes, got.AST().Attributes
	if len(wa) != len(ga) {
		return fmt.Errorf("%d attributes, want %d\nwant %s\ngot  %s", len(ga), len(wa),
			want.StringWithPrivate(), got.StringWithPrivate())
	}
	for i := range wa {
		if wa[i].Name != ga[i].Name {
			return fmt.Errorf("attribute %d is %q, want %q", i, ga[i].Name, wa[i].Name)
		}
		if !sameExpr(wa[i].Value, ga[i].Value) {
			return fmt.Errorf("attribute %q is %s, want %s", wa[i].Name, ga[i].Value, wa[i].Value)
		}
	}
	return nil
}

// sameExpr compares two expressions by their rendering, after comparing every string literal
// exactly: a rendering that escapes two different strings alike cannot hide a difference.
func sameExpr(a, b ast.Expr) bool {
	var sa, sb []string
	collectStrings(a, &sa)
	collectStrings(b, &sb)
	if len(sa) != len(sb) {
		return false
	}
	for i := range sa {
		if sa[i] != sb[i] {
			return false
		}
	}
	return a.String() == b.String()
}

func collectStrings(e ast.Expr, out *[]string) {
	switch v := e.(type) {
	case *ast.StringLiteral:
		*out = append(*out, v.Value)
	case *ast.ListLiteral:
		for _, el := range v.Elements {
			collectStrings(el, out)
		}
	case *ast.RecordLiteral:
		collectStrings(v.ClassAd, out)
	case *ast.ClassAd:
		for _, a := range v.Attributes {
			collectStrings(a.Value, out)
		}
	case *ast.FunctionCall:
		for _, a := range v.Args {
			collectStrings(a, out)
		}
	case *ast.BinaryOp:
		collectStrings(v.Left, out)
		collectStrings(v.Right, out)
	case *ast.UnaryOp:
		collectStrings(v.Expr, out)
	case *ast.ParenExpr:
		collectStrings(v.Inner, out)
	case *ast.ConditionalExpr:
		collectStrings(v.Condition, out)
		collectStrings(v.TrueExpr, out)
		collectStrings(v.FalseExpr, out)
	case *ast.ElvisExpr:
		collectStrings(v.Left, out)
		collectStrings(v.Right, out)
	case *ast.SubscriptExpr:
		collectStrings(v.Container, out)
		collectStrings(v.Index, out)
	case *ast.SelectExpr:
		collectStrings(v.Record, out)
	}
}
