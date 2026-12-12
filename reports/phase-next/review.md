# M2 continuation engineering review — not final acceptance

Date: 2026-12-12. Baseline `0c913512bf0765601682badfe99dde8759f44c75`. All results executed in the isolated ChatGPT Linux container, not the Sony host. No long-term recording, orders, service changes, production credentials, proxy modification, or strategy research. No final `Polymarket_M2_Development_Review.zip` authorization.

## Evidence
- `sample-verification.json`: 29,979,722 bytes; SHA256 be111b0a65c27b174a417a3617963435ae46d22f92edf638a813e8da57854d7d; ZIP CRC + 81/81 internal SHA checks, no unlisted business files.
- `baseline-tests.txt`: 28 original tests. `baseline-repros.txt`: actual Recorder rejects real 1,158,192-byte payload; actual replay silently returns a,b after last manifest row deleted. No rewritten surrogate formula.
- `tests-final.txt`: 55 tests, 0 failures, 0 skipped; 30 actual process-kill cases (6 original plus 6 for each of 4 compression configurations). Exact original M1 large frame fixture plus hash. Actual localhost WebSocket server reconnect, oversize transport rejection, two concurrent streams. L1 parses 500 books, all SYNCING and strict_valid=0. Other tests include strict preflight, REST joins, group selection, metadata, clock, Binance spot/futures sequence logic, quality denominators. Synthetic external-feed and API fixtures are NOT live exchange evidence.
- `benchmarks/*.json`: 15 codec/group runs + 3 initial paced runs (30s batch timer, 1,000 record cap) + 3 1s paced runs, all using original WS bytes, actual Recorder, fsync/manifest, and strict local replay. 199,570 message instances, 213/213 segments hash-verified, 0 payload SHA mismatches (including strict replay), 0 failed admission in these runs. These are engineering replay instances, not 199,570 distinct exchange messages. The 15 codec comparisons occurred before later hardening of REST joins/monitoring; the final 1s paced runs used the updated recorder and gate. Tests were rerun against the final source. Exact reports and scripts retained.
- `raw-artifact-index.json`: original sandbox paths, sizes and hashes for every recorded benchmark segment and manifest. Representative complete stores are included in ZIP. The rest are reconstructible using the supplied sample and benchmark script, not claimed retained on Sony.
- `environment.txt`: actual local `ssh -o BatchMode=yes -o ConnectTimeout=5 kk hostname` exit 127 (ssh not installed). Local AMD EPYC, 5 logical CPUs, 5.8 GiB; not historical Sony i3. `direct-probes.json`: four REST probes, HTTP 000 / DNS resolution timeout; 4 WS handshake failures including PolyBolt. No authenticated attempt. Chainlink missing authorization. Local clock offset/uncertainty unknown. See `docs/sources.md` for current official sources and `scripts/sony_readonly.sh` for actual host checks.

## Compression results, production Recorder path

Unpaced engineering throughput uses explicit producer pacing before queue saturation, not natural live throughput. 1,000 records/block, 8 MiB payload cap, 30s soft timer for compression comparisons; current production prototype timer 1s. Each codec was exercised separately with a fresh process. Per-run headers/timestamps differ, so small size/timing differences are not pure codec microbenchmarks.

| Group | count | none bytes | gzip3 bytes | zstd1 bytes | zstd3 bytes | zstd5 bytes |
|---|---:|---:|---:|---:|---:|---:|
| A | 3925 | 4256427 | 807485 | 530413 | 586672 | 572576 |
| B | 24595 | 27124741 | 5491957 | 3443994 | 3766588 | 3688468 |
| C | 6194 | 7797612 | 1472289 | 986276 | 1060986 | 1037794 |

B end-to-end write and verified read measurements:

| Codec | records/s | CPU s | process peak RSS MiB incl sample | logical MiB/s read incl payload hash | random segment verified first record P95 ms |
|---|---:|---:|---:|---:|---:|
| none | 41159 | 0.525 | 123.4 | 193.2 | 9.5 |
| gzip3 | 35404 | 0.648 | 124.0 | 134.3 | 9.0 |
| zstd1 | 45471 | 0.499 | 125.5 | 169.2 | 6.4 |
| zstd3 | 45459 | 0.497 | 125.5 | 173.6 | 6.0 |
| zstd5 | 36673 | 0.620 | 127.7 | 166.3 | 7.0 |

Random access is by independent segment, not arbitrary record O(1). RAM includes loaded source fixtures and parser. Overlay filesystem, CPU and cache differ from Sony. Zstd1 best compression in these samples, Zstd1/Zstd3 remain candidates; no final codec decision. Full bytes/ratios/latencies/manifest rows in JSON.

## Paced actual-byte tests (1s soft batching, 1000-record cap)

| Target frames/s | duration s | committed | rejected | CPU % of 1 core | queue max records | peak RSS MiB incl source sample | max commit ack ms | bytes |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 200 | 5.003 | 1000 | 0 | 1.91 | 2 | 134.2 | 1020.8 | 340461 |
| 400 | 5.005 | 2000 | 0 | 2.55 | 12 | 135.0 | 1038.4 | 471596 |
| 2000 | 5.013 | 10000 | 0 | 6.09 | 60 | 138.5 | 524.3 | 1593129 |

All three intentionally inject the actual 1.158 MB frame once, so short-run burst frequency is artificial. No rate claim from M1 actual timing. 1s is soft batching target, observed max ack slightly over it; under stalled disk, actual loss duration can be longer. Peak 60/4096=1.46% queue record capacity and max 1,175,535/67,108,864=1.75% queue payload capacity. Runtime/external sources not included; not a Sony capacity result.

Storage illustration only: B zstd1 with 1000-record blocks is ~140 bytes/frame; assuming constant 200 frames/s gives 2.42 GB/day, ~33.9 GB/14d, ~72.6 GB/30d. The 1s 200 frames/s burst-injected run gives ~340 B/frame, 5.88 GB/day, ~82.4 GB/14d, ~176.5 GB/30d. Neither estimates actual total M2; REST, external feeds, metadata, database, reserve and true burst frequency need live measured input. Historical Sony 112G free minus 30G reserve not reverified.

## Startup and strict gate
B compressed/uncompressed fast startup metadata reconciliation ~2.4–3.1 ms for 25 small segments, full scrub ~139–169 ms in sandbox. This does not establish a 60s bound at tens of GB. Test asserts no committed-file SHA reads on fast startup; equal-size corruption is rejected by strict gate and quarantined on explicit scrub. Disk directories and SQLite metadata still O(segment count). All SHA256 checks refer to recording-time hashes; orphan recovery hashes only observations.

## Acceptance matrix

| Requirement | status |
|---|---|
| Large payload, bounded caps, reconnect regression | local pass; exchange cap unverified |
| Strict local replay and crash recovery | local pass; upstream continuity not certified |
| Compression candidates and real sample tests | local pass; final codec and Sony throughput pending |
| Multi-source runtime and graceful stop | local multi-WS tests; network and explicit route blocked; no enabled production service |
| Full-depth comparison | point-evidence matching tested; actual live hash/time correlation unproven |
| Strict effective intervals / YES-NO mirror dedup | NOT complete; VALID deliberately never emitted; no strict research admission |
| Group selection | group planner and subscription validation tested; live discovery, metrics, rotation, next-period lifecycle and server ack incomplete |
| Metadata / fees | recorded REST join, as-of and version observations tested; current/historical full coverage and effect times pending |
| External price/reference | Binance sequence and timestamp semantics tested on fixtures; actual Binance/PolyBolt blocked; Chainlink authorization not provided; no substitute settlement prices |
| Independent L1 and monitoring | offline replay/metadata, planned denominator and clock observations; continuous incremental derived service and real quality reports incomplete |
| 300 conditions, CPU/RSS/disk, 60s recovery | NOT Sony-verified |
| 80/95% strict events/time, related sync, 99.9% best consistency | no eligible measured denominator; no pass claim |
| Deployment and final review | BLOCKED; isolated example unit only, no 6h/24h/14d run |

Next step: actual local Codex imports Git bundle into isolated project, runs `scripts/sony_readonly.sh`, confirms authorized route and public source availability, reruns tests and compression/stress on Sony and finishes the unimplemented modules. No user approval needed for ordinary isolated development; approval is required for authorized proxy/credential changes, major final architecture decisions and formal recording as specified in the task. This is a continuation package, not final acceptance.
