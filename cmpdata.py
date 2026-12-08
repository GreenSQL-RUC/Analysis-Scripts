"""Fetch and load compare-session runs (compare/run_compare.sh) from laptop 1.

Shared by compare_v4.ipynb (the same session on PostgreSQL 16, 17, 18 and 19) and cstate_compare.ipynb (PG 18
under different C-state policies, with the 100 ms RAPL power trace).

    import cmpdata
    AV = cmpdata.available()                          # every compare run on laptop 1 or in the cache
    r = cmpdata.load_run("compare_user01_pg19_s2_20261204T000219Z")
    r["entries"]                                      # one row per entry: query, round, t1/e1/t16/e16, slope, idle

A compare session replays compare/set/order.txt: 50 SQLStorm StackOverflow queries and 4 synthetic probes, x 6 rounds
(each round a fresh shuffle) = 324 entries. Per entry: cold start, 40-60 C thermal gate, 2 warm-ups, an idle baseline,
a 1-copy and a 16-copy batch, clock pinned at 2.5 GHz, 15 s statement timeout.

A finished run is fetched once into cache/compare_runs_cache/ (git-ignored; the run files stay gzipped); a run in
progress is fetched again on every load. Without a connection the cache is used.
"""
import gzip
import json
import re
import shutil
import tarfile
import time
from pathlib import Path

import numpy as np
import pandas as pd

import gzdata

HOST = ("laptop1", "192.168.1.42")
SSH_USER, SSH_PASS = "user01", "a"               # demo credential
REMOTE_LOGS = "/home/user01/GreenSQL/logs"
REMOTE_WS = REMOTE_LOGS + "/compare/warm_stepup"
RUN_RE = re.compile(r"^(?P<smoke>smoke_)?compare_(?P<host>[a-z0-9]+)_(?:pg(?P<pg>\d+)_)?(?:jit_(?P<jit>on|off)_)?"
                    r"(?:smt_(?P<smt>on|off)_)?(?:cst_(?P<cst>.+?)_)?(?P<session>[a-z0-9]+)_(?P<ts>\d{8}T\d{6}Z)$")
DB = "stackoverflow_1gb"
CACHE = Path("cache/compare_runs_cache")
ROUND = 54                                       # entries per round (50 queries + 4 probes)
TIMEOUT_S = 14.5

# reference categorical palette (same slots as vcdata: 16 blue, 17 orange, 18 aqua, 19 yellow)
SERIES = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300", "#6250d6", "#e34948"]
SURFACE, INK, INK_2, GRID = "#fcfcfb", "#0b0b0b", "#52514e", "#d9d8d2"


def vcol(v):
    return SERIES[(int(v) - 16) % len(SERIES)]


def style():
    import matplotlib.pyplot as plt
    plt.rcParams.update({
        "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
        "text.color": INK, "axes.labelcolor": INK_2, "axes.titlecolor": INK, "xtick.color": INK_2,
        "ytick.color": INK_2, "axes.edgecolor": GRID, "axes.linewidth": 0.8, "grid.color": GRID,
        "grid.linewidth": 0.7, "axes.grid": True, "axes.axisbelow": True, "axes.spines.top": False,
        "axes.spines.right": False, "font.size": 9.5, "axes.titlesize": 11, "legend.fontsize": 8.5,
        "legend.frameon": False, "lines.linewidth": 2.0, "lines.markersize": 6, "figure.dpi": 110})
    pd.set_option("display.width", 220)
    pd.set_option("display.max_columns", 30)
    pd.set_option("display.max_colwidth", 70)


# ---------------------------------------------------------------- fetch -------------------------------------------
LIST_CMD = ("cd " + REMOTE_WS + " 2>/dev/null || exit 0; for d in *compare_*/; do d=${d%/}; "
            "t=$(ls \"$d\"/query_timing_*.csv* 2>/dev/null | head -1); [ -n \"$t\" ] || continue; "
            "f=0; [ -f \"$d/summary.txt\" ] && f=1; printf '%s\\t%s\\t%s\\n' \"$d\" \"$f\" \"$(stat -c %Y \"$t\")\"; done")
EXTRA = ["compare/console_v4_s2.log", "compare/console_v4_s3_jitswap.log", "compare/console_cst_idle.log", "cstate_check", "smt_cstate_check"]   # under logs/, for both notebooks


def _ssh():
    import paramiko
    cl = paramiko.SSHClient()
    cl.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    cl.connect(HOST[1], username=SSH_USER, password=SSH_PASS, timeout=45, banner_timeout=45, auth_timeout=45)
    return cl


def _untar(cl, cmd, dst):
    _, out, _ = cl.exec_command(cmd)
    with tarfile.open(fileobj=out, mode="r|gz") as tf:
        tf.extractall(dst, filter="data")


def cached(run):
    p = CACHE / run / ".fetched"
    return json.loads(p.read_text()) if p.exists() else None


def pull(run, finished, mtime, cl):
    tmp = CACHE / f"{run}.new"
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir(parents=True)
    _untar(cl, f"cd {REMOTE_WS} && tar -czf - --exclude=clock_state {run}", tmp)
    src = tmp / run
    if not gzdata.exists(src / f"query_timing_{DB}.csv"):
        raise RuntimeError(f"no timing CSV received for {run}")
    for p in list(src.iterdir()):                # older runs wrote plain CSVs: keep the cache gzipped
        if p.suffix in (".csv", ".log"):
            gzdata.save(p.with_name(p.name + ".gz"), gzip.compress(p.read_bytes(), 6))
    dst = CACHE / run
    shutil.rmtree(dst, ignore_errors=True)
    src.rename(dst)
    shutil.rmtree(tmp, ignore_errors=True)
    (dst / ".fetched").write_text(json.dumps(dict(finished=bool(finished), mtime=mtime,
                                                  fetched_utc=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))))


def available(fetch=True, verbose=True):
    """Every compare run on laptop 1 or in the cache; fetches what is new (and the session console logs)."""
    rows, status = [], "cache only"
    if fetch:
        try:
            cl = _ssh()
            try:
                _, out, _ = cl.exec_command(LIST_CMD)
                for line in out.read().decode().splitlines():
                    run, fin, mt = line.split("\t")
                    if RUN_RE.match(run):
                        rows.append(dict(run=run, finished=fin == "1", mtime=float(mt)))
                for r in rows:
                    c = cached(r["run"])
                    if c and (c["finished"] or c["mtime"] >= r["mtime"]):
                        continue
                    t0 = time.time()
                    pull(r["run"], r["finished"], r["mtime"], cl)
                    if verbose:
                        print(f"fetched {r['run']} ({time.time() - t0:.0f} s)")
                ex = CACHE / "_logs"
                ex.mkdir(parents=True, exist_ok=True)
                _untar(cl, f"cd {REMOTE_LOGS} && tar -czf - --ignore-failed-read {' '.join(EXTRA)} 2>/dev/null", ex)
                status = "laptop 1 reachable"
            finally:
                cl.close()
        except Exception as exc:
            status = f"laptop 1 not reachable ({type(exc).__name__}): cache only"
    seen = {r["run"] for r in rows}
    for p in CACHE.glob("*/.fetched") if CACHE.exists() else []:
        if p.parent.name not in seen and RUN_RE.match(p.parent.name):
            c = cached(p.parent.name)
            rows.append(dict(run=p.parent.name, finished=c["finished"], mtime=c["mtime"]))
    t = pd.DataFrame(rows, columns=["run", "finished", "mtime"])
    t = t[t["run"].map(lambda r: (CACHE / r / ".fetched").exists())]
    for k in ["smoke", "pg", "jit", "smt", "cst", "session", "ts"]:
        t[k] = t["run"].map(lambda r: RUN_RE.match(r)[k])
    t["smoke"] = t["smoke"].notna()
    if verbose:
        print(status)
    return t.sort_values("ts").reset_index(drop=True)


def extra(path):
    """A file fetched from laptop 1's logs/ (console logs of the sessions, cstate_check CSVs)."""
    return CACHE / "_logs" / path


# ---------------------------------------------------------------- load --------------------------------------------
def read_summary(d):
    p, out = d / "summary.txt", {}
    if p.exists():
        for line in p.read_text("utf-8", "replace").splitlines():
            m = re.match(r"^([a-z0-9_]+):\s+(.*)$", line)
            if m and m.group(1) not in out:
                out[m.group(1)] = m.group(2).strip()
    return out


def short(q):
    return Path(str(q)).stem


def _csv(d, name, **kw):
    p = d / f"{name}_{DB}.csv"
    return pd.read_csv(gzdata.resolve(p), low_memory=False, **kw) if gzdata.exists(p) else None


def load_run(run, trace=False):
    """One compare run: raw tables plus `entries`, one row per entry (cold start + warm-ups + N=1 + N=16 of a query).

    entries: entry (1-based run order), round, q (file stem), kind (probe / sqlstorm), outcome, t1/e1/t16/e16
    (time s / package J of the batches), st/se (slope per copy), core/dram/psys slopes, idle baseline before the
    entry (W), clock and temperature of the 16-copy batch, warm-up and cold-start times."""
    d = CACHE / run
    t = _csv(d, "query_timing")
    if "start_epoch" not in t:                   # runs before 2026-10-14: file order is run order
        t["start_epoch"] = np.arange(len(t), dtype=float)
        t["end_epoch"] = t["start_epoch"]
    for c in ["rapl_psys_j", "rapl_core_j", "rapl_dram_j", "pkg_temp_mean_c", "server_sum_ms"]:
        if c not in t:                           # older runs: no psys
            t[c] = np.nan
    t = t.dropna(subset=["end_epoch"]).sort_values("start_epoch", kind="stable").copy()
    t["q"] = t["query"].map(short)
    g = t.groupby("run_id", sort=False)
    e = g.agg(query=("query", "first"), q=("q", "first"), start=("start_epoch", "min"), end=("end_epoch", "max"),
              rows=("phase", "size"), failed=("failed", "sum"), wait_s=("preheat_s", "sum"),
              cool_s=("cooldown_wait_s", "sum"))
    e["wait_s"] += e.pop("cool_s")
    w = t[t["phase"] == "warmup"]
    e["cold_t"] = w[w["batch_index"] == 1].drop_duplicates("run_id").set_index("run_id")["elapsed_sec"]
    e["warm_t"] = w[w["batch_index"] == 2].drop_duplicates("run_id").set_index("run_id")["elapsed_sec"]
    e["start_c"] = w[w["batch_index"] == 1].drop_duplicates("run_id").set_index("run_id")["pkg_temp_start_c"]
    cols = [("elapsed_sec", "t"), ("rapl_pkg_j", "e"), ("rapl_core_j", "core"), ("rapl_dram_j", "dram"),
            ("rapl_psys_j", "psys"), ("mhz_mean", "mhz"), ("pkg_temp_mean_c", "temp"), ("server_sum_ms", "srv")]
    for n in (1, 16):
        m = t[(t["phase"] == "measured") & (t["batchnum"] == n)].drop_duplicates("run_id").set_index("run_id")
        e[f"ok{n}"] = m["failed"].reindex(e.index).eq(0)
        for col, name in cols:
            e[f"{name}{n}"] = m[col].reindex(e.index)
    for name, out in [("t", "st"), ("e", "se"), ("core", "s_core"), ("dram", "s_dram"), ("psys", "s_psys"),
                      ("srv", "s_srv_ms")]:
        e[out] = (e[f"{name}16"] - e[f"{name}1"]) / 15           # slope: one more copy
    e["outcome"] = np.where(e["ok1"] & e["ok16"], "ok", np.where(e["rows"] < 4, "incomplete", "failed"))
    e = e.reset_index().sort_values("start").reset_index(drop=True)
    e["entry"] = np.arange(1, len(e) + 1)
    e["round"] = (e["entry"] - 1) // ROUND + 1
    e["kind"] = np.where(e["query"].str.contains("probe"), "probe", "sqlstorm")

    idle = _csv(d, "query_idle")
    if idle is not None:
        if "position" not in idle:
            idle["position"] = "before"
        for pos in idle["position"].unique():
            x = idle[idle["position"] == pos].drop_duplicates("run_id").set_index("run_id")
            for c in ["idle_pkg_w", "idle_core_w", "idle_dram_w", "idle_psys_w"]:
                if c in x:
                    e[c.replace("idle_", f"idle_{pos}_")] = e["run_id"].map(x[c])
    e = e.rename(columns=lambda c: c.replace("idle_before_", "idle_"))

    s = _csv(d, "query_samples")
    s = s[s["phase"] == "measured"].copy()
    s["q"] = s["query"].map(short)
    summ = read_summary(d)
    r = dict(run=run, dir=d, timing=t, samples=s, idle=idle, entries=e, summary=summ,
             finished=(d / "summary.txt").exists(), cstate=_csv(d, "query_cstate"),
             runinfo=_csv(d, "query_runinfo", dtype=str), catalog=_csv(d, "query_catalog"),
             pg=int(float(summ.get("pg") or t["pg_version"].iloc[0])),
             pg_version=str(t["pg_version"].iloc[0]),
             policy=summ.get("cstate_policy", "none").split(" (")[0])
    if trace:
        r["trace"] = _csv(d, "query_trace")
    return r


def per_query(e, cols=("t1", "e1", "st", "se"), kind=None):
    """Mean, sd and n over the ok entries of each query (6 rounds)."""
    ok = e[e["outcome"] == "ok"]
    if kind:
        ok = ok[ok["kind"] == kind]
    g = ok.groupby("q")[list(cols)]
    return g.mean(), g.std(), g.size()


def ratio(ea, eb, col, queries=None):
    """Per query b / a of the mean over rounds, with a 95 % interval from the round-to-round spread (delta method)."""
    ma, sa, na = per_query(ea, [col])
    mb, sb, nb = per_query(eb, [col])
    qs = ma.index.intersection(mb.index)
    if queries is not None:
        qs = qs.intersection(queries)
    a, b = ma.loc[qs, col], mb.loc[qs, col]
    ok = (a > 0) & (b > 0)
    a, b = a[ok], b[ok]
    r = b / a
    se = r * np.sqrt((sa.loc[a.index, col] / a) ** 2 / na[a.index] + (sb.loc[a.index, col] / b) ** 2 / nb[a.index])
    return pd.DataFrame({"a": a, "b": b, "ratio": r, "lo": r - 1.96 * se, "hi": r + 1.96 * se})


def gmean(x):
    x = pd.Series(x).dropna()
    x = x[x > 0]
    return float(np.exp(np.log(x).mean())) if len(x) else np.nan
