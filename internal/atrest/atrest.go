// Package atrest resolves an htcondordb database's encryption at rest from configuration. The
// daemon opens its catalog with what it returns, and a tool reading the catalog's files with the
// daemon stopped needs the same keys and attribute list to read them.
package atrest

import (
	"fmt"
	"strings"

	"github.com/PelicanPlatform/classad/db"
	htcondor "github.com/htcondor/golang-htcondor"
	"github.com/htcondor/golang-htcondor/config"
)

// Config resolves encryption at rest from configuration. It is opt-in via
// HTCONDORDB_ENCRYPT_AT_REST; when enabled it loads the pool signing keys (the same
// SEC_PASSWORD_DIRECTORY keys used for token signing) as the KEKs that wrap each
// table's master key, and reads any extra attributes to encrypt beyond the always-on
// private attributes. Disabled ⇒ (nil, nil, nil). Enabled with no signing keys is an
// error: encryption was asked for but cannot be keyed.
func Config(cfg *config.Config) (poolKeys []db.KEK, attrs []string, err error) {
	if !configBool(cfg, "HTCONDORDB_ENCRYPT_AT_REST") {
		return nil, nil, nil
	}
	keyMap, err := htcondor.LoadSigningKeys(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("encryption at rest: loading pool signing keys: %w", err)
	}
	if len(keyMap) == 0 {
		return nil, nil, fmt.Errorf("encryption at rest: HTCONDORDB_ENCRYPT_AT_REST is set but no signing keys found (configure SEC_PASSWORD_DIRECTORY)")
	}
	for id, material := range keyMap {
		poolKeys = append(poolKeys, db.KEK{ID: id, Material: material})
	}
	return poolKeys, splitAttrs(getStr(cfg, "HTCONDORDB_ENCRYPT_ATTRS")), nil
}

func getStr(cfg *config.Config, key string) string {
	v, _ := cfg.Get(key)
	return v
}

func configBool(cfg *config.Config, key string) bool {
	v := strings.ToLower(strings.TrimSpace(getStr(cfg, key)))
	return v == "true" || v == "1" || v == "yes" || v == "t"
}

// splitAttrs splits a comma/whitespace-separated attribute list from configuration.
func splitAttrs(s string) []string {
	fields := strings.FieldsFunc(s, func(r rune) bool {
		return r == ',' || r == ' ' || r == '\t' || r == '\n'
	})
	if len(fields) == 0 {
		return nil
	}
	return fields
}
