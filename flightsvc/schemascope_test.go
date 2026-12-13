package flightsvc

import (
	"errors"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/dbrpc"

	"github.com/htcondor/htcondordb/arrowtype"
)

// TestSchemaCacheFollowsTableAccess: under per-table privileges (the daemon's options carry a
// TableAccess), a schema is served only to a session that may read the table -- a cached one
// included -- and a schema derived with DECRYPT neither reaches a session without it nor puts
// the private column into the remembered column types.
func TestSchemaCacheFollowsTableAccess(t *testing.T) {
	cat, done := store(t)
	defer done()
	sessions, err := NewSessions(cat, ctxAuth{}, func(perm, _, _ string) bool { return perm == "READ" }, arrowtype.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer sessions.Close()
	sessions.SetOptionsFor(func(base dbrpc.ServeOptions, _, user string) dbrpc.ServeOptions {
		base.TableAccess = func(string) dbrpc.TableAccess {
			switch user {
			case "dec":
				return dbrpc.TableAccess{Select: true, Decrypt: true}
			case "reader", "reader2":
				return dbrpc.TableAccess{Select: true}
			}
			return dbrpc.TableAccess{}
		}
		return base
	})
	svc, err := NewSessionServer(sessions, arrowtype.Options{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	svc.SetSchemaTTL(time.Minute)
	svc.SetColumnTypeMemory("", nil, nil)

	if s := deriveSchemaAs(t, svc, asUser("dec"), dbrpc.DefaultTable); !hasField(s, "ClaimId") {
		t.Fatal("a session holding DECRYPT lost the private column")
	}
	if s := deriveSchemaAs(t, svc, asUser("reader"), dbrpc.DefaultTable); hasField(s, "ClaimId") {
		t.Error("a session without DECRYPT was served the private column")
	}
	for _, c := range svc.types.columns(dbrpc.DefaultTable) {
		if c.Name == "ClaimId" {
			t.Error("the private column was remembered among the column types every reader is shown")
		}
	}
	// Entries are not shared across identities, however alike their decisions.
	before := svc.schemas.size()
	deriveSchemaAs(t, svc, asUser("reader2"), dbrpc.DefaultTable)
	if svc.schemas.size() != before+1 {
		t.Errorf("a second identity with the same privileges shared the first one's entry")
	}
	_, _, err = svc.tableSchema(asUser("nobody"), dbrpc.DefaultTable)
	if !errors.Is(err, dbrpc.ErrTableNotReadable) {
		t.Errorf("a session that may not read the table got its schema: err = %v", err)
	}
}
