package server

import (
	"testing"

	"github.com/PelicanPlatform/classad/db"
)

// TestArchiveMergeConfigured: the merge switch and per-pass budget reach the maintenance options
// the service runs with, including over a supplied Maintenance, and leave the library defaults in
// place when unset.
func TestArchiveMergeConfigured(t *testing.T) {
	for _, tc := range []struct {
		name     string
		cfg      Config
		disabled bool
		budget   int64
	}{
		{"unset leaves the library defaults", Config{}, false, 0},
		{"disabled", Config{ArchiveMergeDisabled: true}, true, 0},
		{"budget", Config{ArchiveMergeBytesPerPass: 1 << 30}, false, 1 << 30},
		{
			"applied over a supplied Maintenance",
			Config{Maintenance: &db.MaintainOptions{ArchiveMerge: db.MergeOptions{MaxBytesPerPass: 5}}, ArchiveMergeBytesPerPass: 7},
			false, 7,
		},
		{
			"a supplied Maintenance alone is respected",
			Config{Maintenance: &db.MaintainOptions{ArchiveMergeDisabled: true, ArchiveMerge: db.MergeOptions{MaxBytesPerPass: 5}}},
			true, 5,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveMaintainOptions(tc.cfg)
			if got.ArchiveMergeDisabled != tc.disabled {
				t.Errorf("ArchiveMergeDisabled = %v, want %v", got.ArchiveMergeDisabled, tc.disabled)
			}
			if got.ArchiveMerge.MaxBytesPerPass != tc.budget {
				t.Errorf("ArchiveMerge.MaxBytesPerPass = %d, want %d", got.ArchiveMerge.MaxBytesPerPass, tc.budget)
			}
		})
	}
}
