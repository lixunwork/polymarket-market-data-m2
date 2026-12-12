"""Render evidence tables for review. Reads only the local delivery and nested archive."""

import argparse, collections, csv, gzip, json, zipfile
from pathlib import Path
from verify_delivery import load, require

OLD = ("first", "second", "third")
NEW = ("fourth", "fifth", "sixth")


def table(header, rows):
    def line(r):
        return "| " + " | ".join(map(str, r)) + " |\n"

    return (
        line(header)
        + line(["---"] * len(header))
        + "".join(line(r) for r in rows)
        + "\n"
    )


def fraction(n, d):
    return f"{n}/{d}"


def generate(root, archive):
    groups = OLD + NEW
    records = []
    causes = []
    quotes = []
    probes = []
    activity = []
    sizes = []
    lag = []
    isolation = []
    compression = []
    for name in groups:
        result = root / "results" / name
        source = root / "evidence" / name

        def read(file):
            if name in OLD:
                return json.loads(archive.read(f"evidence/{name}/{file}.json"))
            return load(source / (file + ".json"))

        def rows(k):
            f = result / (k + ".csv")
            if not f.exists():
                return []
            with f.open(newline="") as fp:
                return list(csv.DictReader(fp))

        s = load(result / "summary.json")
        q = load(result / "quality.json")
        a = read("audit")
        n = read("l0")["stats"]
        sub = q["subscriptions"]
        t = rows("tokens")
        require(
            n["received"] == n["committed"] == q["counts"]["records"],
            name + " inconsistent counts",
        )
        conf = sum(int(row["confirmed"]) > 0 for row in t)
        plan = sum(int(row["planned"]) for row in t)
        records.append(
            [
                name,
                fraction(n["committed"], n["received"]),
                fraction(a["hash_checks"]["matched"], a["manifest_committed"]),
                fraction(s["opened_ws"], s["attempted_ws"]),
                fraction(sub["numerator"], sub["denominator"]),
                fraction(conf, plan),
                sum(bool(x["unsubscribe"]) for x in s["connections"].values()),
                fraction(
                    q["strict_events"]["numerator"], q["strict_events"]["denominator"]
                ),
            ]
        )
        reasons = collections.Counter(s["event_reasons"])
        causes.append(
            [name]
            + [
                reasons[k]
                for k in (
                    "unproven continuity",
                    "delta without current snapshot",
                    "best quote mismatch",
                    "crossed/locked reconstructed book",
                    "mirror mismatch",
                    "stale delta",
                    "stale WS snapshot",
                )
            ]
        )
        require(
            sum(causes[-1][1:]) == q["strict_events"]["denominator"],
            name + " inconsistent counts",
        )
        b = q["best"]
        x = collections.Counter(s["quotes"])
        quotes.append(
            [
                name,
                fraction(b["numerator"], b["numerator"] + b["failed"]),
                b["unchecked"],
            ]
            + [
                x[k]
                for k in (
                    "delta without current snapshot",
                    "standalone_no_version",
                    "empty_side",
                    "crossed/locked reconstructed book",
                    "stale delta",
                )
            ]
        )
        require(sum(quotes[-1][3:]) == b["unchecked"], name + " inconsistent counts")
        h = collections.Counter(s["at_response"])
        probes.append(
            [
                name,
                fraction(sum(h.values()), s["attempted_books"]),
                h["equal"],
                s["same_epoch"],
                s["wire_hash_equal"],
                s["sdk_hash_equal"],
                "，".join(f"{k} {v}" for k, v in sorted(h.items())) or "无",
            ]
        )
        m = rows("markets")
        for k, label in [
            ("active", "活跃"),
            ("quiet", "低频"),
            ("unconfirmed", "未确认"),
            ("shared", "共享"),
        ]:
            subset = [row for row in m if row["activity"] == k]
            if not subset:
                continue

            def total(j):
                return sum(int(row[j]) for row in subset)

            secs = sum(float(row["seconds"]) for row in subset)
            raw = total("ws_bytes")

            def pct(j):
                return f"{total(j)/raw:.2%}" if raw else "—"

            activity.append(
                [
                    name,
                    label,
                    len(subset) if k != "shared" else "—",
                    total("frames"),
                    raw,
                    round(raw / total("frames"), 1) if total("frames") else "—",
                    total("changes"),
                    round(total("changes") / secs, 3) if secs else "—",
                    pct("zstd1_bytes"),
                    pct("zstd3_bytes"),
                ]
            )
        require(
            sum(int(row["ws_bytes"]) for row in m) == s["ws_bytes"],
            name + " inconsistent counts",
        )
        budget = read("local")["budget"] if name == "first" else read("budget")
        sizes.append(
            [
                name,
                round(budget["measured_seconds"], 3),
                budget["observed_allocated"]["L0"],
                budget["observed_allocated"]["L1"],
            ]
            + [
                round(budget["estimated"][d][key] / 1e9, 2)
                for key, days in [
                    ("growth_bytes", ("1", "14", "30")),
                    ("minimum_free_bytes", ("14", "30")),
                ]
                for d in days
            ]
        )
        times = read("online-quality")["latency_ns"]
        lag.append(
            [name, n["queue_highwater_records"], n["rejected"]]
            + [
                (
                    round(times[j]["mean_ns"] / 1e6, 3)
                    if times.get(j, {}).get("n")
                    else "—"
                )
                for j in (
                    "queue",
                    "receive_to_fsync",
                    "processing",
                    "polymarket_receive_minus_event_unadjusted",
                )
            ]
        )
        if name in NEW and (source / "isolation.json").exists():
            pause = read("isolation")
            with gzip.open(source / "online-frames.csv.gz", "rt") as stream:
                selected = [
                    row
                    for row in csv.DictReader(stream)
                    if pause["before"] < int(row["seq"]) <= pause["after"]
                    and row["kind"] == "ws_message"
                    and int(row["recv_mono"]) >= pause["stop_start_mono"]
                    and int(row["fsync_mono"]) <= pause["stop_end_mono"]
                ]
            require(
                len(selected) == pause["ws_during_l1_stop"],
                name + " inconsistent counts",
            )
            dated = sum(bool(json.loads(row["exchange_ms"])) for row in selected)
            require(
                dated == pause.get("timed_ws_during_l1_stop", dated), "event timing"
            )
            good = (
                dated
                and pause["exit"] == -9
                and pause["l0_exit"] == pause["clean_exit"] == 0
                and pause["unique_l1_rows"] == n["received"]
            )
            isolation.append(
                [
                    name,
                    pause["before"],
                    pause["after"],
                    len(selected),
                    dated,
                    round(pause["catchup_seconds"], 3),
                    pause["unique_l1_rows"],
                    "通过" if good else "失败",
                ]
            )
        for f in sorted((root / "evidence/bench").glob(name + "-*.json")):
            r = load(f)
            compression.append(
                [
                    name,
                    r["codec"],
                    r["count"],
                    r["bytes"],
                    r["stored"],
                    round(r["cpu_s"], 3),
                    round(r["write_records_s"]),
                    r["mismatches"],
                ]
            )
    quality = table(
        [
            "轮次",
            "落盘/接收",
            "哈希/段",
            "WS 开/试",
            "首快照/逐连接请求",
            "去重确认/计划 Token",
            "退订写出批次",
            "严格事件",
        ],
        records,
    )
    quality += "退订写出无服务器 ACK。去重确认只要求该轮至少确认一次。每次重连后的新请求仍计入逐连接分母。\n\n## 严格事件互斥归因\n\n"
    quality += table(
        [
            "轮次",
            "缺连续证明",
            "无当前快照",
            "最优价冲突",
            "交叉或锁定",
            "镜像冲突",
            "旧增量",
            "旧快照",
        ],
        causes,
    )
    quality += "## 最优报价机会\n\n" + table(
        [
            "轮次",
            "一致/已比",
            "未检查",
            "无快照",
            "独立报价无版本",
            "空侧",
            "交叉或锁定",
            "旧增量",
        ],
        quotes,
    )
    quality += "## 全档请求\n\n" + table(
        [
            "轮次",
            "响应/请求",
            "响应时一致",
            "同候选窗口一致",
            "原序摘要一致",
            "固定字段摘要一致",
            "响应时分类",
        ],
        probes,
    )
    quality += "## L1 中断复核\n\n" + table(
        [
            "轮次",
            "停前",
            "重启前",
            "停机内 WS",
            "含事件时间的 WS",
            "追平秒",
            "最终 L1 条数",
            "判定",
        ],
        isolation,
    )
    perf = table(
        [
            "轮次",
            "秒",
            "L0 字节",
            "L1 字节",
            "日增",
            "14 天",
            "30 天",
            "14 天需可用",
            "30 天需可用",
        ],
        sizes,
    )
    perf += "## 负载归因\n\n" + table(
        [
            "轮次",
            "类别",
            "市场数",
            "帧",
            "WS 字节",
            "字节/帧",
            "变更",
            "变更/市场秒",
            "Zstd 1",
            "Zstd 3",
        ],
        activity,
    )
    perf += "## Sony 同输入全段重写\n\n" + table(
        ["轮次", "级别", "帧", "WS 字节", "段字节", "CPU 秒", "写入帧/秒", "差异"],
        compression,
    )
    perf += "## 在线时延均值（毫秒）\n\n" + table(
        [
            "轮次",
            "队列峰值条",
            "拒绝条",
            "排队",
            "接收到 fsync",
            "L1 应用",
            "接收减事件时间",
        ],
        lag,
    )
    return quality, perf


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("package", type=Path)
    p.add_argument("out", type=Path)
    args = p.parse_args()
    with zipfile.ZipFile(args.package / "baseline.zip") as z:
        for label, content in zip(
            ["quality", "performance"], generate(args.package, z)
        ):
            (args.out / (label + ".md")).write_text(content, encoding="utf8")
