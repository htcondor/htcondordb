// Package auditsync collects daemons' audit journals into an htcondordb: it follows each source's
// journal over AUDIT_READ (golang-htcondor's audit.ReadRemote, with Follow) from a per-source
// cursor, checks the hash chain as it goes, and stores every record in the owned archive "audit"
// with one mutable row per source in "audit_sources".
//
// Sources are the daemons whose collector ads match a constraint (by default every ad carrying
// AuditStreamId) plus a static list. Discovery validates a collector ad's address against its
// Machine as the federation hub validates a spoke (federate.ValidateHost); a static source's
// identity is configuration.
//
// Each record row is the record's own attributes, with Host, Subsys and DaemonName overwritten by
// the source identity the collector verified (as the federation hub overwrites ScheddName), plus
// LineHash (the SHA-256 of the line, so the chain can be checked again inside the table), Source
// and IngestTime. A record is identified by (StreamId, Seq). Rows are appended in Seq order and
// the cursor (State) is committed only after the rows it covers are durable; a session that
// resumes from an older cursor skips the rows the archive already holds past it, so a replay
// stores nothing twice.
//
// Checks (Checker): each line's PrevHash is the SHA-256 of the previous line; Seq increases by
// one; RotationSeq never skips or repeats; a closing rotation record's FirstSeq, LastSeq and
// FileHash match the file. A failed check writes an audit.chain_break row, counts it, and the
// stream continues. The header's Gap (records the source no longer holds) and a write_error
// discontinuity's LostFirstSeq-LostLastSeq are gaps, not breaks: each writes an audit.gap row. A
// new stream (the header's StreamChanged, or a stream-starting discontinuity in the lines) writes
// audit.stream_changed and resets the cursor to Seq 1 of the new stream.
//
// Lag is measured in records: the newest Seq the source has reported (the header's HeadSeq, the
// collector ad's AuditSeqHead, or the newest line received) minus the applied Seq.
package auditsync
