package main

import (
	"strings"
	"testing"
)

// The usage text is the only description of the language a user gets without starting the
// shell, so it is held to the same standard as the shell's own .help: it names what the
// language has, and never denies something the parser accepts. A claim that the language
// cannot join outlives the limitation it described, and sends people to write two queries
// and pair the rows by hand.
func TestUsageTextNamesTheJoinForms(t *testing.T) {
	for _, want := range []string{"INNER/LEFT/CROSS", "JOIN", "UNION"} {
		if !strings.Contains(usageText, want) {
			t.Errorf("usage text does not name %q; the language supports it", want)
		}
	}
}

func TestUsageTextDoesNotDenyJoins(t *testing.T) {
	// Phrases that have appeared here and in the REPL's help, each of which was true of
	// an earlier store and is not true of this one.
	for _, deny := range []string{
		"no joins",
		"single ClassAd collection",
		"JOINs are not supported",
		"are not supported",
	} {
		if strings.Contains(usageText, deny) {
			t.Errorf("usage text claims %q, which the parser contradicts", deny)
		}
	}
}

// TestParseArgsMissingValue: a flag that takes a value and is given none is an error. A
// trailing -dir used to be dropped, so fsck and quarantine-copies fell back to the configured
// directory instead of the one the user meant to name.
func TestParseArgsMissingValue(t *testing.T) {
	for _, flag := range []string{"-addr", "-pool", "-dir", "--dir", "-name", "-e", "-key-attr", "-key",
		"-format", "-dialect", "-table", "-o", "-where", "-limit"} {
		if _, err := parseArgs([]string{"fsck", flag}); err == nil || !strings.Contains(err.Error(), "needs a value") {
			t.Errorf("trailing %s: %v", flag, err)
		}
	}
	if _, err := parseArgs([]string{"-limit", "ten", "arrow"}); err == nil {
		t.Error("-limit ten parsed")
	}
	f, err := parseArgs([]string{"quarantine-copies", "-dir", "/db", "-table", "audit", "-identity", "Seq", "-apply"})
	if err != nil {
		t.Fatal(err)
	}
	if f.fsckDir != "/db" || f.loadTable != "audit" || strings.Join(f.args, " ") != "quarantine-copies -identity Seq -apply" {
		t.Errorf("parsed %+v", f)
	}
}
