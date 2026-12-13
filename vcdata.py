"""Fetch and load the large StackOverflow warm step-up runs, one per PostgreSQL version.

Shared by version_compare.ipynb (validation, aggregate summary), version_outliers.ipynb (queries that flip between
finishing and timing out, large per-query changes) and version_trend.ipynb (shape of the per-query differences,
general trend, fixed cost, planning time, power by workers).

    import vcdata
    D = vcdata.load()                      # {run_select} pins a run per version: {16: "so_uniform_..."}
    R, VERSIONS, COMMON = D["R"], D["VERSIONS"], D["COMMON"]

Runs are the folders logs/warm_stepup/so_uniform_1_16_r<R>_pg<V>_<ts> on both laptops (laptop 2 runs the benchmark,
laptop 1 holds the committed, gzipped copies). Per version the run in DEFAULT_SELECT (all on the MSR reader), else
the newest finished run, else the newest one; a notebook's RUN_SELECT overrides both.
A finished run is fetched once into cache/version_cache/ (git-ignored, CSVs gzipped); a run in progress is fetched
again on every load. Without a connection the cache is used.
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

HOSTS = {"laptop2": "192.168.1.59", "laptop1": "192.168.1.42"}
SSH_USER, SSH_PASS = "user01", "a"               # demo credential
REMOTE_WS = "/home/user01/GreenSQL/logs/warm_stepup"
RUN_RE = re.compile(r"^so_uniform_1_16_r(?P<repeats>\d+)_pg(?P<pg>\d+)_(?P<ts>\d{8}T\d{6}Z)$")
DB = "stackoverflow_1gb"
CACHE = Path("cache/version_cache")
FETCH_CONSOLE = False                            # console.log is large and not needed
TIMEOUT_S = 14.5                                 # a failed batch this long hit the 15 s statement timeout
STATEMENT_TIMEOUT_S = 15.0
# runs used unless a notebook's RUN_SELECT names another: every version on the same RAPL reader (MSR). The PG 16 r5 run
# (Oct, powercap reader) stays available for run-to-run and reader checks (version_reader.ipynb).
DEFAULT_SELECT = {16: "so_uniform_1_16_r3_pg16_20261130T101030Z"}

# reference categorical palette, fixed slot per major version (16 blue, 17 orange, 18 aqua, ...)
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
LIST_CMD = ("cd " + REMOTE_WS + " 2>/dev/null || exit 0; "
            "for d in so_uniform_*_r*_pg*_*/; do d=${d%/}; "
            "t=$(ls \"$d\"/query_timing_*.csv* 2>/dev/null | head -1); [ -n \"$t\" ] || continue; "
            "f=0; [ -f \"$d/summary.txt\" ] && f=1; printf '%s\\t%s\\t%s\\n' \"$d\" \"$f\" \"$(stat -c %Y \"$t\")\"; done")


def _ssh(host):
    import paramiko
    cl = paramiko.SSHClient()
    cl.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    cl.connect(host, username=SSH_USER, password=SSH_PASS, timeout=45, banner_timeout=45, auth_timeout=45)
    return cl


def list_remote():
    found, status = [], {}
    for name, host in HOSTS.items():
        try:
            cl = _ssh(host)
            try:
                _, out, _ = cl.exec_command(LIST_CMD)
                for line in out.read().decode().splitlines():
                    run, fin, mt = line.split("\t")
                    if RUN_RE.match(run):
                        found.append(dict(run=run, host=name, finished=fin == "1", mtime=float(mt)))
            finally:
                cl.close()
            status[name] = "reachable"
        except Exception as exc:
            status[name] = f"not reachable ({type(exc).__name__})"
    return pd.DataFrame(found, columns=["run", "host", "finished", "mtime"]), status


def cached(run):
    p = CACHE / run / ".fetched"
    return json.loads(p.read_text()) if p.exists() else None


def pull(run, host, finished, mtime):
    """One compressed tar stream of the run folder, plain CSVs gzipped in the cache, plus the console header."""
    excl = "" if FETCH_CONSOLE else "--exclude=console.log --exclude=console.log.gz "
    tmp = CACHE / f"{run}.new"
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir(parents=True)
    cl = _ssh(HOSTS[host])
    try:
        _, out, _ = cl.exec_command(f"cd {REMOTE_WS} && tar -czf - {excl}--exclude=clock_state {run}")
        with tarfile.open(fileobj=out, mode="r|gz") as tf:
            tf.extractall(tmp, filter="data")
        src = tmp / run
        if not gzdata.exists(src / f"query_timing_{DB}.csv"):
            raise RuntimeError(f"no timing CSV received for {run} from {host}")
        _, out, _ = cl.exec_command(f"cd {REMOTE_WS}/{run} && {{ if [ -f console.log.gz ]; then zcat console.log.gz; "
                                    "else cat console.log; fi; } 2>/dev/null | head -30")
        (src / "console_head.txt").write_bytes(out.read())
    finally:
        cl.close()
    for p in list(src.iterdir()):
        if p.suffix in (".csv", ".log"):
            gzdata.save(p.with_name(p.name + ".gz"), gzip.compress(p.read_bytes(), 6))
    dst = CACHE / run
    shutil.rmtree(dst, ignore_errors=True)
    src.rename(dst)
    shutil.rmtree(tmp, ignore_errors=True)
    (dst / ".fetched").write_text(json.dumps(dict(host=host, finished=bool(finished), mtime=mtime,
                                                  fetched_utc=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))))


def available(remote=True):
    """Every run on a reachable laptop or in the cache -> (table, laptop status)."""
    rem, status = list_remote() if remote else (pd.DataFrame(columns=["run", "host", "finished", "mtime"]), {})
    av = {}
    for run, g in rem.groupby("run"):
        av[run] = g.sort_values(["finished", "mtime"], ascending=False).iloc[0].to_dict()
    for p in CACHE.glob("*/.fetched") if CACHE.exists() else []:
        run = p.parent.name
        if run not in av and RUN_RE.match(run):
            c = cached(run)
            av[run] = dict(run=run, host=None, finished=c["finished"], mtime=c["mtime"])
    t = pd.DataFrame(list(av.values()), columns=["run", "host", "finished", "mtime"])
    t["pg"] = t["run"].map(lambda r: int(RUN_RE.match(r)["pg"]))
    t["repeats"] = t["run"].map(lambda r: int(RUN_RE.match(r)["repeats"]))
    t["ts"] = t["run"].map(lambda r: RUN_RE.match(r)["ts"])
    return t.sort_values(["pg", "ts"]).reset_index(drop=True), status


def select(avt, run_select=None):
    run_select = {**{v: r for v, r in DEFAULT_SELECT.items() if r in set(avt["run"])}, **(run_select or {})}
    return {int(pg): run_select.get(int(pg)) or g.sort_values(["finished", "ts"], ascending=False)["run"].iloc[0]
            for pg, g in avt.groupby("pg")}


def ensure(run, avt):
    """Make sure the cache holds the newest copy of a run; returns where the data came from."""
    a = avt.set_index("run").loc[run]
    c = cached(run)
    if c and c["finished"]:
        return "cache (finished run)"
    if a["host"] is None or (isinstance(a["host"], float) and np.isnan(a["host"])):
        if not c:
            raise RuntimeError(f"{run} is not cached and no reachable laptop has it")
        return "cache only (no laptop reachable has it)"
    if c and not a["finished"] and c["mtime"] >= a["mtime"]:
        return "cache (up to date)"
    t0 = time.time()
    try:
        pull(run, a["host"], a["finished"], a["mtime"])
        return f"fetched from {a['host']} ({time.time() - t0:.0f} s)"
    except Exception as exc:
        if not c:
            raise
        return f"cache from {c['fetched_utc']} ({type(exc).__name__})"


# ---------------------------------------------------------------- load --------------------------------------------
NUM_T = ["batch_index", "batchnum", "runs", "warmup", "elapsed_sec", "server_sum_ms", "failed", "rapl_pkg_j",
         "rapl_core_j", "rapl_dram_j", "rapl_psys_j", "pkg_temp_start_c", "pkg_temp_max_c", "mhz_mean",
         "throttle_core_delta", "throttle_pkg_delta", "idle_before_s", "preheat_s", "cooldown_wait_s",
         "pkg_watts_mean", "start_epoch", "end_epoch"]
S_COLS = ["run_id", "query", "phase", "batchnum", "copy_index", "failed", "server_planning_ms",
          "server_execution_ms", "plan_nodes", "rows_out", "rows_processed", "workers_launched",
          "shared_hit_blks", "shared_read_blks", "temp_written_blks"]


def qid(s):
    return s.astype(str).str.extract(r"(\d+)\.sql$")[0].astype(int)


def read_summary(d):
    p, out = d / "summary.txt", {}
    if p.exists():
        for line in p.read_text("utf-8", "replace").splitlines():
            m = re.match(r"^([a-z0-9_]+):\s+(.*)$", line)
            if m:
                out[m.group(1)] = m.group(2).strip()
    return out


def read_console_head(d):
    p = d / "console_head.txt"
    txt = p.read_text("utf-8", "replace") if p.exists() else ""
    return {m.group(1): m.group(2).strip() for m in re.finditer(r"^\s+([A-Z_]+)\s+=\s+(.*)$", txt, re.M)}


def read_order(d):
    p = next(iter(sorted(d.glob("run_order_*.txt"))), None)
    lines = p.read_text("utf-8", "replace").splitlines() if p else []
    return ("\n".join(l for l in lines if l.startswith("#")),
            [l.strip() for l in lines if l.strip() and not l.startswith("#")])


def build_entries(v, t):
    """One row per entry (2 warm-ups + N=1 + N=16 of one query): outcome, repeat number, time and energy."""
    t = t.sort_values("start_epoch")
    g = t.groupby("run_id", sort=False)
    e = g.agg(q=("q", "first"), n_q=("q", "nunique"), start=("start_epoch", "min"), end=("end_epoch", "max"),
              rows=("phase", "size"), batch_s=("elapsed_sec", "sum"), idle_s=("idle_before_s", "sum"),
              wait_s=("preheat_s", "sum"), cool_s=("cooldown_wait_s", "sum"), pkg_j=("rapl_pkg_j", "sum"),
              core_j=("rapl_core_j", "sum"), dram_j=("rapl_dram_j", "sum"), psys_j=("rapl_psys_j", "sum"))
    e["wait_s"] += e.pop("cool_s")
    w = t[t["phase"] == "warmup"].groupby("run_id").agg(n_warm=("phase", "size"), warm_s=("elapsed_sec", "sum"),
                                                        warm_j=("rapl_pkg_j", "sum"))
    e = e.join(w)
    f = t[t["failed"] == 1].groupby("run_id").first()            # the first failed batch of an entry
    stage = np.where(f["phase"] == "warmup", "warm-up", "N=" + f["batchnum"].fillna(0).astype(int).astype(str))
    e["fail_stage"] = pd.Series(stage, index=f.index, dtype=object).reindex(e.index)
    e["fail_s"] = f["elapsed_sec"].reindex(e.index)
    for n in (1, 16):
        m = t[(t["phase"] == "measured") & (t["batchnum"] == n)].drop_duplicates("run_id").set_index("run_id")
        e[f"ok{n}"] = m["failed"].reindex(e.index).eq(0)
        for col, name in [("elapsed_sec", "t"), ("rapl_pkg_j", "e"), ("rapl_psys_j", "psys"), ("mhz_mean", "mhz"),
                          ("pkg_temp_start_c", "temp")]:
            e[f"{name}{n}"] = m[col].reindex(e.index)
    ok = e["ok1"] & e["ok16"]
    kind = np.where(e["fail_s"] >= TIMEOUT_S, "timeout", "error")
    e["outcome"] = np.select([ok, e["fail_s"].notna()], ["ok", kind], "incomplete")
    e["repeat"] = e.groupby("q")["start"].rank(method="first").astype(int)
    e["st"] = (e["t16"] - e["t1"]) / 15                          # slope: one more copy
    e["se"] = (e["e16"] - e["e1"]) / 15
    e["v"] = v
    return e.reset_index()


def load_run(run, v=None):
    d = CACHE / run
    v = v if v is not None else int(RUN_RE.match(run)["pg"])
    t = pd.read_csv(gzdata.resolve(d / f"query_timing_{DB}.csv"), low_memory=False)
    for c in NUM_T:
        t[c] = pd.to_numeric(t[c], errors="coerce")
    t = t.dropna(subset=["end_epoch"]).copy()                    # a line still being written by a running run
    t["q"] = qid(t["query"])
    s = pd.read_csv(gzdata.resolve(d / f"query_samples_{DB}.csv"), usecols=S_COLS, low_memory=False)
    s = s[s["phase"] == "measured"].copy()
    for c in S_COLS[5:]:
        s[c] = pd.to_numeric(s[c], errors="coerce")
    s = s.dropna(subset=["failed"])
    s["q"] = qid(s["query"])
    head, order = read_order(d)
    r = dict(run=run, v=v, timing=t, samples=s, summary=read_summary(d), console=read_console_head(d),
             order_head=head, order=order, finished=(d / "summary.txt").exists(),
             runinfo=pd.read_csv(gzdata.resolve(d / f"query_runinfo_{DB}.csv"), dtype=str),
             catalog=pd.read_csv(gzdata.resolve(d / f"query_catalog_{DB}.csv")))
    r["entries"] = build_entries(v, t)
    r["queries"] = set(int(re.search(r"(\d+)\.sql$", p).group(1)) for p in order)
    r["repeats"] = int(r["summary"].get("repeats") or RUN_RE.match(run)["repeats"])
    r["rapl"] = " / ".join(r["runinfo"]["rapl"].dropna().str.split(",").str[0].unique())
    return r


# ---------------------------------------------------------------- per query ---------------------------------------
def q_status(e):
    """ok / timeout / error when every finished entry agrees, else mixed (entries still running are ignored)."""
    e = e[e["outcome"] != "incomplete"]
    return e.groupby("q")["outcome"].agg(lambda s: s.iloc[0] if s.nunique() == 1 else "mixed")


def q_time(e, queries):
    """Median single-copy time over all entries of a query; an entry that did not finish counts as infinite."""
    e = e[e["outcome"] != "incomplete"]
    t = e["t1"].where(e["outcome"] == "ok", np.inf)
    return t.groupby(e["q"]).median().reindex(sorted(queries), fill_value=np.inf)


def outcome_string(e):
    """'ooT' = ok, ok, timeout in repeat order (E = error, . = incomplete)."""
    code = {"ok": "o", "timeout": "T", "error": "E", "incomplete": "."}
    return e.sort_values("repeat").groupby("q")["outcome"].agg(lambda s: "".join(code[x] for x in s))


def per_query(e, queries=None, maxrep=None):
    """Mean over the ok repeats: t1, e1 (one copy), t16, e16 (16 copies), st, se (slope per copy)."""
    ok = e[e["outcome"] == "ok"]
    if queries is not None:
        ok = ok[ok["q"].isin(queries)]
    if maxrep:
        ok = ok[ok["repeat"] <= maxrep]
    return ok.groupby("q")[["t1", "e1", "t16", "e16", "st", "se", "psys1", "psys16", "start"]].mean()


def noise(e, queries=None):
    """Spread over the ok repeats of a query: standard deviation of log(t1), log(e1), log(st), log(se), and n."""
    ok = e[e["outcome"] == "ok"]
    if queries is not None:
        ok = ok[ok["q"].isin(queries)]
    lg = np.log(ok[["t1", "e1", "st", "se"]].where(ok[["t1", "e1", "st", "se"]] > 0))
    out = lg.groupby(ok["q"]).std()
    out["n"] = ok.groupby("q").size()
    return out


def change_table(D, old, new, col="se", k=3.0, floor=0.10):
    """Per common query: old and new value of col (mean over ok repeats), % change, and whether the change is large.

    Large = |log ratio| above both the floor (default 10 %) and k times the repeat noise of the ratio,
    sqrt(sd_old² / n_old + sd_new² / n_new) with sd the spread of log(col) over a query's repeats in each run
    (the median spread where a query has a single ok repeat)."""
    pa, pb = D["PQ"][old], D["PQ"][new]
    na = noise(D["R"][old]["entries"], D["COMMON"])
    nb = noise(D["R"][new]["entries"], D["COMMON"])
    t = pd.DataFrame({"old": pa[col], "new": pb[col]})
    t = t[(t["old"] > 0) & (t["new"] > 0)]
    t["lr"] = np.log(t["new"] / t["old"])
    t["pct"] = 100 * (np.exp(t["lr"]) - 1)
    sa, sb = na[col].fillna(na[col].median()), nb[col].fillna(nb[col].median())
    se_lr = np.sqrt(sa.reindex(t.index) ** 2 / na["n"].reindex(t.index) + sb.reindex(t.index) ** 2 / nb["n"].reindex(t.index))
    t["threshold_pct"] = 100 * (np.exp(np.maximum(np.log(1 + floor), k * se_lr)) - 1)
    t["large"] = t["lr"].abs() > np.log(1 + t["threshold_pct"] / 100)
    t["direction"] = np.where(~t["large"], "", np.where(t["lr"] < 0, "decrease", "increase"))
    return t


def sample_stats(r):
    """Per query, over the successful measured copies: rows returned, plan size, workers, planning/execution, buffers."""
    s = r["samples"]
    s = s[s["failed"] == 0]
    g = s.groupby("q")
    return pd.DataFrame({"rows_n": g["rows_out"].nunique(), "rows": g["rows_out"].median(),
                         "nodes_n": g["plan_nodes"].nunique(), "nodes": g["plan_nodes"].median(),
                         "workers_n": g["workers_launched"].nunique(), "workers": g["workers_launched"].median(),
                         "plan_ms": g["server_planning_ms"].median(), "exec_ms": g["server_execution_ms"].median(),
                         "rows_processed": g["rows_processed"].median(), "shared_hit": g["shared_hit_blks"].median(),
                         "shared_read": g["shared_read_blks"].median(), "temp_written": g["temp_written_blks"].median()})


def common_set(R):
    """Queries that ran on every version and succeeded in every entry there (strict), and with >= 1 ok entry (loose)."""
    qs = pd.DataFrame({v: q_status(R[v]["entries"]) for v in R})
    strict = sorted(qs.index[(qs == "ok").all(axis=1)])
    loose = sorted(set.intersection(*[set(R[v]["entries"].loc[R[v]["entries"]["outcome"] == "ok", "q"]) for v in R]))
    return strict, loose


def load(run_select=None, fetch=True, verbose=True):
    """Find, fetch and load the selected run of every version. Returns a dict (see the module docstring)."""
    avt, status = available(remote=fetch)
    if avt.empty:
        raise RuntimeError(f"no runs found on {status} and none cached in {CACHE}/")
    sel = select(avt, run_select)
    rows = []
    for v, run in sorted(sel.items()):
        rows.append(dict(version=v, run=run, finished=bool(avt.set_index("run").loc[run, "finished"]),
                         source=ensure(run, avt) if fetch else "cache"))
    fetch_t = pd.DataFrame(rows).set_index("version")
    R = {v: load_run(run, v) for v, run in sorted(sel.items())}
    versions = sorted(R)
    allq = set.union(*[R[v]["queries"] for v in versions])
    qs = pd.DataFrame({v: q_status(R[v]["entries"]) for v in versions})
    common, loose = common_set(R)
    D = dict(R=R, VERSIONS=versions, BASE=versions[0], VL={v: f"PG {v}" for v in versions},
             E=pd.concat([R[v]["entries"] for v in versions], ignore_index=True),
             AVT=avt, SEL=sel, FETCH=fetch_t, HOST_STATUS=status, ALLQ=allq, QS=qs, COMMON=common, LOOSE=loose,
             PQ={v: per_query(R[v]["entries"], common) for v in versions},
             SS={v: sample_stats(R[v]) for v in versions},
             QT={v: q_time(R[v]["entries"], allq) for v in versions})
    if verbose:
        print("laptops:", ", ".join(f"{k} {s}" for k, s in status.items()) or "not contacted (fetch=False)")
        print(f"runs found: {len(avt)} ({', '.join(avt['run'])})\n")
        print(fetch_t.to_string(), "\n")
        for v in versions:
            r = R[v]
            print(f"PG {v:<3} {r['run']}: {len(r['timing']):>7,} batch rows, {len(r['samples']):>9,} measured copies, "
                  f"{len(r['entries']):>6,} entries" + ("" if r["finished"] else "  (run in progress)"))
        print(f"\ncommon set (ok in every entry on every version): {len(common):,} of {len(allq):,} queries")
    return D


def other_runs(D, v):
    """Runs of version v besides the selected one (for run-to-run checks)."""
    t = D["AVT"]
    return [r for r in t.loc[t["pg"] == v, "run"] if r != D["SEL"][v]]


# ---------------------------------------------------------------- plans (optional) --------------------------------
NODE_RE = re.compile(r"^(?P<ind>\s*)(?:->\s+)?(?P<op>[A-Z][^(]*?)\s+\(cost=")


def plan_ops(txt):
    """Operator list of a text EXPLAIN / EXPLAIN ANALYZE plan ('Hash Join', 'Seq Scan on posts p' -> 'Seq Scan', ...)."""
    ops = []
    for line in txt.splitlines():
        m = NODE_RE.match(line)
        if m:
            op = re.sub(r"\s+(on|using)\s+.*$", "", m.group("op").strip())
            ops.append((len(m.group("ind")), op))
    return ops


def load_plans(sources, queries):
    """sources = {version: folder with <qid>.txt plan files}; returns {version: {qid: [ops]}} for the files present."""
    out = {}
    for v, folder in (sources or {}).items():
        folder = Path(folder)
        if not folder.exists():
            continue
        out[v] = {q: plan_ops((folder / f"{q}.txt").read_text("utf-8", "replace"))
                  for q in queries if (folder / f"{q}.txt").exists()}
    return out
