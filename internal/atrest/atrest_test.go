package atrest

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/htcondor/golang-htcondor/config"
)

func testConfig(t *testing.T, body string) *config.Config {
	t.Helper()
	cfg, err := config.NewFromReaderWithOptions(strings.NewReader(body), config.ConfigOptions{Subsystem: "HTCONDORDB", SkipDefaults: true})
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestConfigDisabled(t *testing.T) {
	keys, attrs, err := Config(testConfig(t, "HTCONDORDB_ENCRYPT_ATTRS = A, B\n"))
	if err != nil || keys != nil || attrs != nil {
		t.Errorf("disabled: keys %v attrs %v err %v", keys, attrs, err)
	}
}

func TestConfigEnabledWithoutKeys(t *testing.T) {
	_, _, err := Config(testConfig(t, "HTCONDORDB_ENCRYPT_AT_REST = true\nSEC_PASSWORD_DIRECTORY = "+t.TempDir()+"\n"))
	if err == nil || !strings.Contains(err.Error(), "no signing keys") {
		t.Errorf("enabled with no keys: %v", err)
	}
}

func TestConfigEnabled(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "POOL"), []byte("pool-key-material"), 0o600); err != nil {
		t.Fatal(err)
	}
	keys, attrs, err := Config(testConfig(t, "HTCONDORDB_ENCRYPT_AT_REST = yes\nSEC_PASSWORD_DIRECTORY = "+dir+
		"\nHTCONDORDB_ENCRYPT_ATTRS = Salary, Secret\n"))
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 1 || keys[0].ID != "POOL" || len(keys[0].Material) == 0 {
		t.Errorf("keys %+v", keys)
	}
	if strings.Join(attrs, ",") != "Salary,Secret" {
		t.Errorf("attrs %v", attrs)
	}
}
