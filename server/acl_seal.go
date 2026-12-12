package server

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/PelicanPlatform/classad/classad"
)

// Provenance of TableACLsTable rows.
//
// table_acls travels: a follower replicates it, a consistent cluster carries it in the raft log,
// and a snapshot holds it. Each of those can also carry rows no ACL-aware daemon wrote, because a
// daemon from before table ACLs treated table_acls as an ordinary table that any WRITE session
// could fill, read, and copy. So a row's content never vouches for itself.
//
// Every row the daemon writes carries Seal, an HMAC of the row under the ACL key: random bytes
// kept in a file under the database directory and in no table. A daemon applies table_acls only
// when every row's seal verifies under the key it holds. The key reaches another member of a
// cluster only from its leader, in the reply to the member's DAEMON-authenticated announcement;
// a leader from before table ACLs has no key to give, so its members apply nothing.

// Attributes of the provenance.
const (
	// AttrSeal is the hex HMAC-SHA256 of a row under the ACL key.
	AttrSeal = "Seal"
	// AttrKeyID names the key the meta row was written under (ACLKeyID).
	AttrKeyID = "KeyID"
	kindMeta  = "meta"
)

// ACLKeyID names key without revealing it: the first 8 bytes of a hash of it, in hex.
func ACLKeyID(key []byte) string {
	if len(key) == 0 {
		return ""
	}
	h := sha256.New()
	h.Write([]byte("htcondordb table_acls key id\x00"))
	h.Write(key)
	return hex.EncodeToString(h.Sum(nil)[:8])
}

// ACLMetaAd is the meta row of a table_acls written under key, sealed.
func ACLMetaAd(key []byte) (*classad.ClassAd, error) {
	ad := classad.New()
	ad.InsertAttrString(attrKind, kindMeta)
	ad.InsertAttrString(AttrKeyID, ACLKeyID(key))
	if err := SealACLRow(key, ACLMetaKey, ad); err != nil {
		return nil, err
	}
	return ad, nil
}

// SealedAd is the record's row, sealed under key.
func (r *ACLRecord) SealedAd(key []byte) (*classad.ClassAd, error) {
	ad := r.Ad()
	if err := SealACLRow(key, ACLKey(r.Table), ad); err != nil {
		return nil, err
	}
	return ad, nil
}

// SealACLRow sets ad's Seal for the row stored under rowKey.
func SealACLRow(key []byte, rowKey string, ad *classad.ClassAd) error {
	if len(key) == 0 {
		return fmt.Errorf("no ACL key to seal %s with", TableACLsTable)
	}
	mac, err := aclRowMAC(key, rowKey, ad)
	if err != nil {
		return err
	}
	ad.InsertAttrString(AttrSeal, hex.EncodeToString(mac))
	return nil
}

// VerifyACLRow reports whether ad, stored under rowKey, carries a seal key made.
func VerifyACLRow(key []byte, rowKey string, ad *classad.ClassAd) bool {
	if len(key) == 0 || ad == nil {
		return false
	}
	seal, _ := ad.EvaluateAttrString(AttrSeal)
	got, err := hex.DecodeString(seal)
	if err != nil || len(got) != sha256.Size {
		return false
	}
	want, err := aclRowMAC(key, rowKey, ad)
	return err == nil && hmac.Equal(got, want)
}

// aclRowMAC is the HMAC of a row's canonical form. It is computed over what the row means -- the
// meta row's key id, or the record as ParseACLRecord reads it -- rather than over its text, so it
// survives the row being re-encoded on its way through replication, the raft log or a snapshot.
func aclRowMAC(key []byte, rowKey string, ad *classad.ClassAd) ([]byte, error) {
	body, err := aclRowCanonical(rowKey, ad)
	if err != nil {
		return nil, err
	}
	m := hmac.New(sha256.New, key)
	m.Write([]byte("htcondordb table_acls row\x00"))
	m.Write(body)
	return m.Sum(nil), nil
}

type sealedGrant struct {
	Principal  string
	Privileges Privilege
	By         string
	At         int64
}

type sealedRecord struct {
	Key             string
	Table           string
	Owner           []string
	OwnerBy         string
	OwnerAt         int64
	HasGrants       bool
	Grants          []sealedGrant
	Revision        int64
	ChangedBy       string
	ChangedByActing string
	ChangedAt       int64
}

func aclRowCanonical(rowKey string, ad *classad.ClassAd) ([]byte, error) {
	if k, _ := ad.EvaluateAttrString(attrKind); k == kindMeta {
		id, _ := ad.EvaluateAttrString(AttrKeyID)
		return []byte("meta\x00" + rowKey + "\x00" + id), nil
	}
	r, err := ParseACLRecord(ad)
	if err != nil {
		return nil, err
	}
	sr := sealedRecord{Key: rowKey, Table: r.Table, Owner: r.Owner, OwnerBy: r.OwnerBy, OwnerAt: unixOrZero(r.OwnerAt),
		HasGrants: r.Grants != nil, Revision: r.Revision, ChangedBy: r.ChangedBy, ChangedByActing: r.ChangedByActing,
		ChangedAt: unixOrZero(r.ChangedAt)}
	for _, p := range r.Principals() {
		g := r.Grants[p]
		sr.Grants = append(sr.Grants, sealedGrant{Principal: p, Privileges: g.Privileges, By: g.By, At: unixOrZero(g.At)})
	}
	b, err := json.Marshal(sr)
	if err != nil {
		return nil, err
	}
	return append([]byte("record\x00"), b...), nil
}

func unixOrZero(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.Unix()
}
