package command_test

import (
	"testing"

	"github.com/htcondor/cedar/commands"

	"github.com/htcondor/htcondordb/command"
)

// Every command is registered on one cedar server, and a second registration
// of a number silently replaces the first. The daemon also serves cedar's
// audit commands there, which start at commands.AUDIT_BASE, so ours stay below it.
func TestCommandNumbersDistinct(t *testing.T) {
	ours := map[string]int{
		"DBSession":         command.DBSession,
		"DBReplicate":       command.DBReplicate,
		"DBRaft":            command.DBRaft,
		"DBControl":         command.DBControl,
		"DBSyncControl":     command.DBSyncControl,
		"DBSyncStatus":      command.DBSyncStatus,
		"DBUserFuncControl": command.DBUserFuncControl,
		"DBBackupControl":   command.DBBackupControl,
		"DBScheduleControl": command.DBScheduleControl,
	}
	seen := map[int]string{commands.AUDIT_READ: "AUDIT_READ"}
	for name, n := range ours {
		if other, ok := seen[n]; ok {
			t.Errorf("%s and %s are both %d", name, other, n)
		}
		seen[n] = name
		if n >= commands.AUDIT_BASE {
			t.Errorf("%s is %d, in the audit commands' numbers (%d and up)", name, n, commands.AUDIT_BASE)
		}
	}
}
