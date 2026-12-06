package leaderfollower

import (
	"fmt"
	"testing"
	"time"
)

// rowCount is a follower table's row count.
func rowCount(t *testing.T, r *follower, table string) int {
	t.Helper()
	d, ok := r.cat.Table(table)
	if !ok {
		return 0
	}
	return len(d.Keys())
}

// A table listed in Order replicates only after the tables it follows have caught up: the
// moment its first row is on the follower, every row its dependency had is there too. The
// dependency here is large and the dependent tiny, so without the ordering the dependent's row
// lands long before the dependency's replay ends.
func TestReplicatorOrdersDependentTables(t *testing.T) {
	lcat := newCat(t)
	dep, _ := lcat.CreateTable("meta")
	const n = 20000
	tx := dep.Begin()
	for i := 0; i < n; i++ {
		tx.NewClassAd(fmt.Sprintf("m%05d", i), mustAd(t, fmt.Sprintf("I = %d", i)))
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	child, _ := lcat.CreateTable("child")
	commit(t, child, "c1", "X = 1")

	f := follow(t, lcat, ReplicatorConfig{Order: map[string][]string{"child": {"meta"}}})
	deadline := time.Now().Add(20 * time.Second)
	for !has(f.cat, "child", "c1") {
		if time.Now().After(deadline) {
			t.Fatal("the dependent table never replicated")
		}
		time.Sleep(time.Millisecond)
	}
	if got := rowCount(t, f, "meta"); got != n {
		t.Fatalf("the dependent table's row arrived with %d of %d dependency rows on the follower", got, n)
	}
}
