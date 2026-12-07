package historyimport

import (
	"context"
	"fmt"
	"sync"

	"github.com/PelicanPlatform/classad/ast"
	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections/wire"
	"github.com/PelicanPlatform/classad/dbrpc"

	"github.com/htcondor/htcondordb/oldad"
)

// DBWriter implements Writer over a dbrpc client: the out-of-process importer
// appends records to the daemon's archive table over CEDAR, and the recovery
// dedup Has() is a GlobalJobId archive query. It creates the target table on
// first use so an importer can be pointed at a not-yet-existing table.
type DBWriter struct {
	Client *dbrpc.Client

	mu      sync.Mutex
	ensured map[string]bool
}

// ensure makes sure the archive table exists (idempotent, cached per table).
func (d *DBWriter) ensure(ctx context.Context, table string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.ensured[table] {
		return nil
	}
	tables, err := d.Client.ArchiveTables(ctx)
	if err != nil {
		return err
	}
	exists := false
	for _, t := range tables {
		if t == table {
			exists = true
			break
		}
	}
	if !exists {
		if err := d.Client.CreateArchiveTable(ctx, table, archiveConfig()); err != nil {
			// A concurrent importer may have created it between the list and here;
			// tolerate that by re-checking rather than failing the cycle.
			again, lerr := d.Client.ArchiveTables(ctx)
			if lerr != nil {
				return err
			}
			found := false
			for _, t := range again {
				if t == table {
					found = true
					break
				}
			}
			if !found {
				return err
			}
		}
	}
	if d.ensured == nil {
		d.ensured = map[string]bool{}
	}
	d.ensured[table] = true
	return nil
}

// Append adds a record to the table.
//
// A server that advertises the wire-form archive append (dbrpc.FeatArchiveAppendWire) is sent the
// record as a wire record, which carries every value exactly. Any other server is sent old-ClassAd
// text (appendText), which cannot carry them all; such a record is refused there with an error
// wrapping oldad.ErrNotExact. Either way, private attributes are not sent.
func (d *DBWriter) Append(ctx context.Context, table string, ad *classad.ClassAd) error {
	if err := d.ensure(ctx, table); err != nil {
		return err
	}
	if d.Client.SupportsNewer(dbrpc.FeatArchiveAppendWire) {
		return d.appendWire(ctx, table, ad)
	}
	return d.appendText(ctx, table, ad)
}

// appendWire appends through the wire-form archive append. Two records the server refuses are
// refused here instead, with the errors the caller classifies, so it skips them as on the text
// path rather than failing the cycle on them: a value nested too deeply (wrapping
// dbrpc.ErrTooDeep; the server reports it as a malformed record), and a top-level attribute name
// old-ClassAd text cannot write back (wrapping oldad.ErrNotExact).
func (d *DBWriter) appendWire(ctx context.Context, table string, ad *classad.ClassAd) error {
	pub := withoutPrivate(ad)
	if err := wire.CheckDepth(pub.AST()); err != nil {
		return err
	}
	if err := oldad.CheckNames(pub, true); err != nil {
		return err
	}
	return d.Client.ArchiveAppendWire(ctx, table, pub)
}

// withoutPrivate is ad without its private attributes, which the text path (MarshalOld) never
// sends. It returns ad itself when it has none.
func withoutPrivate(ad *classad.ClassAd) *classad.ClassAd {
	a := ad.AST()
	if a == nil {
		return ad
	}
	var keep []*ast.AttributeAssignment
	for i, attr := range a.Attributes {
		if !classad.IsPrivateAttribute(attr.Name) {
			if keep != nil {
				keep = append(keep, attr)
			}
			continue
		}
		if keep == nil {
			keep = append(make([]*ast.AttributeAssignment, 0, len(a.Attributes)-1), a.Attributes[:i]...)
		}
	}
	if keep == nil {
		return ad
	}
	return classad.FromAST(&ast.ClassAd{Attributes: keep})
}

// appendText appends through the text archive append, which carries the ad as old-ClassAd text.
// That text has no way to write a string holding a newline (among others; see oldad.Check): the
// server would store it with a ';' spliced in, or refuse the whole record. Such a record is refused
// here instead, with an error wrapping oldad.ErrNotExact, before anything is sent. MarshalOld drops
// private attributes, so only the attributes it writes are checked.
func (d *DBWriter) appendText(ctx context.Context, table string, ad *classad.ClassAd) error {
	if err := oldad.Check(ad, false); err != nil {
		return err
	}
	return d.Client.ArchiveAppend(ctx, table, ad.MarshalOld())
}

// Flush is a no-op: the server makes each ArchiveAppend durable before acknowledging it.
func (d *DBWriter) Flush(context.Context, string) error { return nil }

// Has reports whether the table already holds a record with this GlobalJobId.
func (d *DBWriter) Has(ctx context.Context, table, gid string) (bool, error) {
	if err := d.ensure(ctx, table); err != nil {
		return false, err
	}
	rows, err := d.Client.ArchiveQuery(ctx, table, fmt.Sprintf("GlobalJobId == %q", gid), 1)
	if err != nil {
		return false, err
	}
	return len(rows) > 0, nil
}
