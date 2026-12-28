package flightsvc

import (
	"context"
	"strings"
	"testing"

	"github.com/PelicanPlatform/classad/dbrpc"
)

// TestLongChainsOverTheWire runs chains of tens of thousands of terms through the whole stack and
// checks the rows. Each chain is decided by its last term, so a regrouping that lost or reordered
// a term would change the count.
func TestLongChainsOverTheWire(t *testing.T) {
	cl, _, done := harness(t, 40) // Owner user0..user3, ten each; ClusterId 1000..1039
	defer done()
	ctx := context.Background()
	const n = 20_000
	cases := []struct {
		name, where string
		want        int
	}{
		{"OR", "Owner = 'nobody'" + strings.Repeat(" OR Owner = 'nobody'", n) + " OR Owner = 'user1'", 10},
		{"AND", "ClusterId > 999" + strings.Repeat(" AND ClusterId > 999", n) + " AND ClusterId < 1005", 5},
		{"IN", "ClusterId IN (1" + strings.Repeat(", 1", n) + ", 1003)", 1},
		{"OR of ANDs", strings.Repeat("Owner = 'nobody' AND ClusterId > 0 OR ", n) + "Owner = 'user2' AND ClusterId < 1010", 2},
	}
	for _, c := range cases {
		info, err := cl.Execute(ctx, "SELECT Owner FROM "+dbrpc.DefaultTable+" WHERE "+c.where)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if got := drain(t, cl, info.Endpoint[0].Ticket.Ticket); got != c.want {
			t.Errorf("%s: %d rows, want %d", c.name, got, c.want)
		}
	}
}
