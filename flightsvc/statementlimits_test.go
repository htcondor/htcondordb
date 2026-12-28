package flightsvc

import (
	"context"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/htcondor/htcondordb/arrowtype"
)

// A peer that may not read is refused before its statement gets a full parse: the answer is the
// authorization refusal whether or not the statement is one the parser would take.
func TestUnauthorizedStatementIsNotParsed(t *testing.T) {
	cat, done := store(t)
	defer done()
	deny := func(_, _, _ string) bool { return false }
	sessions, err := NewSessions(cat, AnonymousAuthenticator(), deny, arrowtype.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer sessions.Close()
	srv, err := NewSessionServer(sessions, arrowtype.Options{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		"SELECT COUNT(*) FROM ads",
		"SELECT CASE WHEN FROM ads",
		"not a statement",
	} {
		if _, err := srv.planStatement(context.Background(), q); status.Code(err) != codes.PermissionDenied {
			t.Errorf("%q: got %v, want PermissionDenied", q, err)
		}
	}
}

// A statement refused by one of the parser's limits is told which, not that it is unsupported.
func TestParserLimitIsReported(t *testing.T) {
	_, srv, done := harness(t, 1)
	defer done()
	const n = 1000
	q := "SELECT " + strings.Repeat("CASE WHEN ", n) + "1" + strings.Repeat(" THEN 1 END", n) + " FROM ads"
	_, err := srv.planStatement(context.Background(), q)
	if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "deep") {
		t.Errorf("got %v, want InvalidArgument naming the nesting limit", err)
	}
}

func TestStatementLengthIsBounded(t *testing.T) {
	_, srv, done := harness(t, 1)
	defer done()
	q := "SELECT Owner FROM ads" + strings.Repeat(" ", maxStatementBytes)
	if _, err := srv.planStatement(context.Background(), q); status.Code(err) != codes.InvalidArgument {
		t.Errorf("got %v, want InvalidArgument", err)
	}
	if _, err := srv.planStatement(context.Background(), "SELECT Owner FROM ads"); err != nil {
		t.Errorf("an ordinary statement: %v", err)
	}
}
