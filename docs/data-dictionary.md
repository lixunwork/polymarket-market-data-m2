> Historical baseline document for commit `0c913512`; current changes and superseding constraints are specified in [phase-next.md](phase-next.md).

# Prototype data dictionary

`segments/*.seg`: magic M2SEG + version, followed by big-endian unsigned header/payload lengths, UTF-8 canonical JSON header, and exact payload bytes. SHA256 stored per record and per segment. No compression currently.

- schema_version: 1 (prototype).
- source: explicit source label. stream_type distinguishes ws_message, connection_attempt/open, subscription_attempt/sent, heartbeat_attempt, disconnect, rest_request/response/response_metadata/partial_response and gap.
- session_id: random unique run ID; boot_id: Linux kernel boot UUID; connection_id: unique feed connection/request ID in adapters.
- record_seq: local sequence for all admitted/attempted records within session; frame_seq: local sequence of received application WS messages per source+connection; null for REST/control. A rejected record can create a tail gap. Not a venue sequence; not individual TCP/WebSocket fragmentation/control frames.
- recv_utc_ns: local `time.time_ns()` at delivery of complete application message/body (for nonreceive controls, control observation time). recv_mono_ns: `time.monotonic_ns()` near same point, only comparable within same boot_id. Neither is NIC arrival; actual resolution and uncertainty not measured. Cross-feed enqueue order can differ from receive timestamps.
- exchange_timestamp: null in L0 by design (no JSON business parsing); original field stays inside payload; L1 Polymarket parses millisecond event timestamp; all exchange source normalization pending.
- payload_sha256: original payload digest at encoding; full payload separate binary bytes.
- REST status and headers: separate linked control record; body identity encoding requested, application-level bytes not full HTTP wire bytes. Cookies/auth headers omitted. Oversize/truncated responses excluded from complete response admission; gap explicit; known truncated body preserved when bounded.

Manifest SQLite tables: `sessions` (OPEN/CLOSED/FAILED/INTERRUPTED, last_received_seq nullable, reason, upstream completeness always false); `segments` (PREPARED/COMMITTED/QUARANTINED, unique id, filename, per-session segment_no, sequence/time ranges, source ranges, byte count, record count, original SHA256, LOCAL_BYTES_ONLY/INVALID quality, recovery flag). `data_fsync_*` marks completion after file and directory fsync. `commit_observed_before_txn_utc_ns` is before final DB transaction, NOT proof of actual commit instant; actual ack monotonic time only in runtime stats, persistence of commit ack and per-event parse/apply times pending. `issues` preserves observation-time hash for unindexed artifacts, reason, evidence origin. `audit` reports physical file coverage and checked/failed/unchecked hashes separately; offline/quiescent view only.
