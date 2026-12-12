# Polymarket M2 开发审核版

当前审核入口为[第四阶段说明](docs/phase4.md)。旧版验包和操作示例只供历史追溯。正式试录仍未批准。

基线为 `801e8fe569523ab3eb31e1c090d48da54805409a`。本版沿用 Recorder、M2SEG/M2CMP、SQLite Manifest、Rebuilder 与分组选择器。当前处于开发审核阶段，未批准正式录制。

- [部署、停止、恢复和回滚](docs/operations.md)
- [数据口径和限制](docs/engineering.md)
- 生产入口为 `python -m m2.service`、`python -m m2.processor` 和 `python -m m2.monitor`，默认配置在 `config/production.json`。没有自动安装或启用服务的操作。
- `scripts/bootstrap.sh` 在独立目录创建虚拟环境并运行测试。交付包的 evidence 目录记录本次实际结果。仓库中原有 reports、docs/phase-next.md、config/prototype.json 和以下英文说明仅供追溯旧版本。
- 请从压缩包内的 Git bundle 克隆，再执行依赖 Git 的脚本。源码目录为同一提交的只读快照。

---

## 旧版说明

# Polymarket M2 - isolated development checkpoint

Status: NOT production ready, NOT the final Development Review. Phase A partially verified, phase B prototype, early phase C. No trading code, no automatic long-running collector, no installed systemd service. This repository is separate from Bot1/Bot2/Hermes and contains no credentials.

## Reproduce locally (Linux, Python >=3.12)

```sh
python3 -m venv .venv
PYTHONPATH=src .venv/bin/python -m unittest discover -s tests -v
PYTHONPATH=src .venv/bin/python benchmarks/run.py --rate 200 --seconds 5 --root local-data/repro-200
PYTHONPATH=src .venv/bin/python -m m2.cli audit local-data/repro-200 --verify
```

Run the benchmark with 400 or 2000 and a NEW isolated output directory. Reserve override to zero is deliberately confined to tests and benchmarks. Never target M1 or other services' data directories. CLI `inspect` and `audit` are read-only; `recover` acquires an exclusive writer lock and changes only the supplied M2 directory. `replay` reads only verified committed segments and requires a fixed token map JSON (`{"token":"outcome"}`). L1 candidates are NOT strict research data.

Optional short public probes: install `requirements-probe.txt` in the isolated venv if package access is permitted. `probe` requires explicit `--confirm-isolated-probe`, caps WS collection at 30s and never runs persistently. Default route is direct; proxy support requires review and an authorized endpoint. Do not copy production credentials. No Sony deployment has been executed.

See `docs/architecture.md`, `docs/data-dictionary.md`, `docs/sources.md`, `reports/phase-a-b-review.md`. `reports/test-output.txt` and `reports/bench-*.json` are actual command outputs. `reports/replay-identity-before.txt` demonstrates a failure before repair. The review archive includes raw benchmark databases and segment files (synthetic/example repeat, not market history). The source commit is recorded in the archive's `GIT_COMMIT.txt` and can be restored from `source-history.bundle`.

## Continuation after base commit 0c913512
See [current contract and gates](docs/phase-next.md), [engineering evidence](reports/phase-next/review.md), and `reports/phase-next/benchmarks/`. Default strict replay is now a local-integrity preflight, not research admission. To examine an explicitly incomplete recording use `--mode exploratory`. Compression candidates are supported but not selected for production. Local tests require websockets 16 and libzstd; no real exchange or Sony acceptance is claimed. No long-run launch is available from the CLI; the sample systemd unit is an uninstalled 30-second probe template.
