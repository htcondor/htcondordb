package oldad

import (
	"errors"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/PelicanPlatform/classad/ast"
	"github.com/PelicanPlatform/classad/classad"

	"github.com/htcondor/htcondordb/internal/hardad"
)

// shapes places a string in each position old-ClassAd text renders it, one position per ad, so
// that no other attribute decides which path the reader takes.
var shapes = map[string]func(s string) *classad.ClassAd{
	"whole": func(s string) *classad.ClassAd {
		ad := classad.New()
		ad.InsertAttrString("S", s)
		ad.InsertAttr("Z", 1)
		return ad
	},
	"list": func(s string) *classad.ClassAd {
		ad := classad.New()
		ad.Insert("L", &ast.ListLiteral{Elements: []ast.Expr{&ast.StringLiteral{Value: s}, &ast.IntegerLiteral{Value: 2}}})
		ad.InsertAttr("Z", 1)
		return ad
	},
	"list-two": func(s string) *classad.ClassAd {
		ad := classad.New()
		ad.Insert("L", &ast.ListLiteral{Elements: []ast.Expr{&ast.StringLiteral{Value: s}, &ast.StringLiteral{Value: s}}})
		return ad
	},
	"nested": func(s string) *classad.ClassAd {
		ad := classad.New()
		ad.Insert("N", &ast.RecordLiteral{ClassAd: &ast.ClassAd{Attributes: []*ast.AttributeAssignment{
			{Name: "S", Value: &ast.StringLiteral{Value: s}},
		}}})
		return ad
	},
	"expr": func(s string) *classad.ClassAd {
		ad := classad.New()
		ad.Insert("E", &ast.FunctionCall{Name: "strcat", Args: []ast.Expr{&ast.StringLiteral{Value: s}, &ast.StringLiteral{Value: "!"}}})
		return ad
	},
	"all": func(s string) *classad.ClassAd { return hardad.Ad(1, s) },
}

func randomStrings(n int) []string {
	rng := rand.New(rand.NewPCG(7, 11))
	out := make([]string, n)
	for i := range out {
		out[i] = hardad.RandomString(rng, 40)
	}
	return out
}

func candidates() []string {
	return append(append([]string(nil), hardad.Strings...), randomStrings(400)...)
}

// hazard reports whether s holds what old-ClassAd text cannot carry.
func hazard(s string) bool {
	return strings.ContainsAny(s, "\n\r") || strings.HasSuffix(s, `\`) || strings.Contains(s, "/*")
}

// Check must never pass an ad that ParseOld then reads back as something else, and must pass every
// ad whose strings hold none of the bytes it exists to catch -- a refusal there would drop records
// for nothing.
func TestCheckPredictsRoundTrip(t *testing.T) {
	for name, shape := range shapes {
		for _, s := range candidates() {
			ad := shape(s)
			err := Check(ad, true)
			if err != nil && !errors.Is(err, ErrNotExact) {
				t.Fatalf("%s %q: error %v does not wrap ErrNotExact", name, s, err)
			}
			if err == nil {
				back, perr := classad.ParseOld(ad.MarshalOldWithPrivate())
				if perr != nil {
					t.Fatalf("%s %q: Check passed an ad ParseOld refuses: %v", name, s, perr)
				}
				if d := hardad.Same(ad, back); d != nil {
					t.Fatalf("%s %q: Check passed an ad ParseOld changes: %v", name, s, d)
				}
			}
			needs := hazard(s) || (name == "all" && hazard(s+s)) // "all" also holds s twice over
			if err != nil && !needs {
				t.Fatalf("%s %q: refused an ad old-ClassAd text carries: %v", name, s, err)
			}
			if err == nil && needs {
				t.Fatalf("%s %q: passed a string old-ClassAd text cannot carry", name, s)
			}
		}
	}
}

func TestCheckSkipsPrivateAttributesUnlessAsked(t *testing.T) {
	ad := classad.New()
	ad.InsertAttrString("ClaimId", "secret\nwith a newline")
	ad.InsertAttr("Z", 1)
	if err := Check(ad, false); err != nil {
		t.Errorf("MarshalOld drops ClaimId, so Check(withPrivate=false) should pass: %v", err)
	}
	if err := Check(ad, true); err == nil {
		t.Error("MarshalOldWithPrivate writes ClaimId, so Check(withPrivate=true) should refuse")
	}
}

func TestCheckRefusesNamesTextCannotCarry(t *testing.T) {
	for _, name := range []string{"a b", "a=b", "has\nnewline", " lead"} {
		ad := classad.New()
		ad.InsertAttr(name, 1)
		if err := Check(ad, true); err == nil {
			back, perr := classad.ParseOld(ad.MarshalOldWithPrivate())
			if perr != nil || hardad.Same(ad, back) != nil {
				t.Errorf("name %q: Check passed a name that does not read back", name)
			}
		}
	}
	ad := classad.New()
	ad.InsertAttr("user:condor_tail_X", 1)
	if err := Check(ad, true); err != nil {
		t.Errorf("a verbatim name the C++ serializer writes must pass: %v", err)
	}
}

// Parse returns the ad MarshalOld wrote, or an error -- never a different ad.
func TestParseIsExactOrError(t *testing.T) {
	for name, shape := range shapes {
		for _, s := range candidates() {
			ad := shape(s)
			got, err := Parse(ad.MarshalOldWithPrivate())
			if err != nil {
				continue
			}
			if d := hardad.Same(ad, got); d != nil {
				t.Fatalf("%s %q: Parse returned a different ad: %v", name, s, d)
			}
		}
	}
}

// What the text can say, Parse recovers: a newline or a carriage return before one, a later line
// holding an assignment, in lists and nested ads too, and a whole value ending in a backslash.
func TestParseRecoversWhatTheTextCanSay(t *testing.T) {
	for _, s := range hardad.Strings {
		if strings.Contains(s, "\"\n") {
			continue // see TestParseRefusesWhatTheTextCannotSay
		}
		for _, name := range []string{"whole", "list", "nested", "expr", "all"} {
			if strings.HasSuffix(s, `\`) && name != "whole" {
				continue // only as a whole value
			}
			ad := shapes[name](s)
			got, err := Parse(ad.MarshalOldWithPrivate())
			if err != nil {
				t.Errorf("%s %q: %v", name, s, err)
				continue
			}
			if d := hardad.Same(ad, got); d != nil {
				t.Errorf("%s %q: %v", name, s, d)
			}
		}
	}
}

func TestParseRefusesWhatTheTextCannotSay(t *testing.T) {
	for name, ad := range map[string]*classad.ClassAd{
		"quote-newline":  shapes["whole"]("q\"\nr"),
		"list-backslash": shapes["list"]("back\\"),
		"list-backslash-with-newline": func() *classad.ClassAd {
			ad := shapes["list"]("back\\")
			ad.InsertAttrString("S", "x\ny")
			return ad
		}(),
	} {
		if got, err := Parse(ad.MarshalOldWithPrivate()); err == nil {
			t.Errorf("%s: read an ambiguous ad as %s", name, got.StringWithPrivate())
		}
	}
}

// ParseOld itself is what Parse exists to stand in for: the evidence that the old reader cannot
// read back a string holding a newline. Older classad releases spliced a ';' into it; current
// ones refuse the text. Either way, Parse reads the value as written.
func TestParseOldCannotReadANewline(t *testing.T) {
	ad := classad.New()
	ad.InsertAttrString("S", "a\nb")
	if back, err := classad.ParseOld(ad.MarshalOld()); err == nil {
		if s, _ := back.EvaluateAttrString("S"); s == "a\nb" {
			t.Fatal("ParseOld read a string holding a newline exactly; Parse may no longer be needed for it")
		}
	}
	got, err := Parse(ad.MarshalOld())
	if err != nil {
		t.Fatal(err)
	}
	if s, _ := got.EvaluateAttrString("S"); s != "a\nb" {
		t.Fatalf("Parse read %q, want %q", s, "a\nb")
	}
}

func FuzzParseNeverReadsWrong(f *testing.F) {
	for _, s := range hardad.Strings[:len(hardad.Strings)-1] {
		f.Add(s, uint8(0))
	}
	names := []string{"whole", "list", "list-two", "nested", "expr", "all"}
	f.Fuzz(func(t *testing.T, s string, which uint8) {
		name := names[int(which)%len(names)]
		ad := shapes[name](s)
		text := ad.MarshalOldWithPrivate()
		if err := Check(ad, true); err == nil {
			back, perr := classad.ParseOld(text)
			if perr != nil || hardad.Same(ad, back) != nil {
				t.Fatalf("%s %q: Check passed an ad ParseOld does not read back", name, s)
			}
		}
		got, err := Parse(text)
		if err != nil {
			return
		}
		if d := hardad.Same(ad, got); d != nil {
			t.Fatalf("%s %q: %v", name, s, d)
		}
	})
}

// valueIn places s in one of the positions old-ClassAd text renders a string in.
func valueIn(s string, shape int) ast.Expr {
	switch shape % 5 {
	case 0:
		return &ast.StringLiteral{Value: s}
	case 1:
		return &ast.ListLiteral{Elements: []ast.Expr{&ast.StringLiteral{Value: s}}}
	case 2:
		return &ast.RecordLiteral{ClassAd: &ast.ClassAd{Attributes: []*ast.AttributeAssignment{{Name: "S", Value: &ast.StringLiteral{Value: s}}}}}
	case 3:
		return &ast.FunctionCall{Name: "strcat", Args: []ast.Expr{&ast.StringLiteral{Value: s}}}
	default:
		return &ast.BinaryOp{Op: "==", Left: ast.NewAttributeReference("X", ast.NoScope), Right: &ast.StringLiteral{Value: s}}
	}
}

// A string that ends a line with `\"` is read as ending in a backslash, and the next line, if its
// quotes balance, is then read as a separate attribute whose name holds what was left. That reading
// does not render back to the text, so it is refused.
func TestParseRefusesAQuoteNewlineFollowedByAQuotedAttribute(t *testing.T) {
	ad := classad.New()
	ad.InsertAttrString("Arguments", "echo \"hi\"\n")
	ad.InsertAttrString("Cmd", "say \"x\"")
	if got, err := Parse(ad.MarshalOldWithPrivate()); err == nil {
		t.Fatalf("read an ambiguous ad as %s", got.StringWithPrivate())
	}
}

// Two hard strings in two attributes of one ad, in every pair of positions, either order: Parse
// returns the ad or an error. One attribute's string can change how the next line reads, which a
// single-attribute ad never shows.
func TestParseTwoAttributesIsExactOrError(t *testing.T) {
	strs := hardad.Strings[:len(hardad.Strings)-1]
	for i, a := range strs {
		for j, b := range strs {
			for off := 0; off < 5; off++ {
				ad := classad.New()
				ad.Insert("A", valueIn(a, i+off))
				ad.Insert("B", valueIn(b, j+2*off))
				text := ad.MarshalOldWithPrivate()
				got, err := Parse(text)
				if err != nil {
					continue
				}
				if d := hardad.Same(ad, got); d != nil {
					t.Fatalf("%q / %q:\ntext %q\n%v", a, b, text, d)
				}
			}
		}
	}
}

func FuzzParseTwoAttributes(f *testing.F) {
	for i, a := range hardad.Strings[:8] {
		f.Add(a, hardad.Strings[len(hardad.Strings)-2-i], uint8(i), uint8(i+1))
	}
	f.Fuzz(func(t *testing.T, a, b string, ka, kb uint8) {
		ad := classad.New()
		ad.Insert("A", valueIn(a, int(ka)))
		ad.Insert("B", valueIn(b, int(kb)))
		text := ad.MarshalOldWithPrivate()
		got, err := Parse(text)
		if err != nil {
			return
		}
		if d := hardad.Same(ad, got); d != nil {
			t.Fatalf("%q / %q:\ntext %q\n%v", a, b, text, d)
		}
	})
}
