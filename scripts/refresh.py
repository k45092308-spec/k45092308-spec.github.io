#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
刘总的研究站 GitHub Pages 每日刷新脚本。

每天定时（GitHub Actions, 08:30 北京时间）运行，只用公开数据源重算，
把更新后的 data/*.json 写回仓库，Pages 自动重新发布。

原则：
- 只用标准库，不装任何包；不用任何密钥、账号、secret。
- 每个数据集独立 try/except：一个源失败只跳过该数据集，绝不让整个脚本崩掉。
- 只在数据真的变化时才写文件；写文件用临时文件 + 原子替换。
- 拿不到的数据写 null / 保留旧值并注明，绝不编造。
- 恐贪指数、策略池轮动/梯队、复盘、ETF 信号、热点/雷达、大单、公众号、简报、股票软件
  目前不在本脚本刷新范围（见各 data/*.json 的 refresh_note），保持快照。

可刷新：
- huijin.json：镜像站全历史份额 + 深交所快照 + 东财日 K 收盘价
- okx.json：OKX 公开行情（tickers / index tickers / open interest），只刷新数字，解读文字不动
- pool.json：仅 6 个指数点位（东财日 K），策略目录/轮动/梯队不动
"""

import json
import os
import sys
import time
import urllib.request
import urllib.error
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta

SITE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(SITE, "data")
BJ = timezone(timedelta(hours=8))
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}

LOG = []


def log(msg):
    print(msg, flush=True)
    LOG.append(msg)


def now_bj():
    return datetime.now(BJ)


def fetch_json(url, timeout=30, retries=2, headers=None):
    """GET JSON，带重试。失败抛异常，由调用方决定降级。"""
    h = dict(UA)
    if headers:
        h.update(headers)
    last = None
    for i in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers=h)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read().decode("utf-8"))
        except Exception as e:  # noqa: BLE001
            last = e
            log(f"  fetch fail ({i + 1}/{retries + 1}) {url[:90]}: {e}")
            time.sleep(3 * (2 ** i))
    raise last


def load_json(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def write_json(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
        f.write("\n")
    os.replace(tmp, path)


def changed(path, obj):
    if not os.path.exists(path):
        return True
    try:
        old = load_json(path)
    except Exception:  # noqa: BLE001
        return True
    return json.dumps(old, ensure_ascii=False, sort_keys=True) != json.dumps(
        obj, ensure_ascii=False, sort_keys=True
    )


# ---------------------------------------------------------------- 东财日 K
def eastmoney_kline(secid, beg, end, timeout=30):
    """东财日 K，返回 {date: close}。secid 如 1.510050 / 0.159922 / 1.000001。"""
    url = (
        "https://push2his.eastmoney.com/api/qt/stock/kline/get"
        f"?secid={secid}&klt=101&fqt=1&beg={beg}&end={end}"
        "&fields1=f1,f2,f3,f4,f5&fields2=f51,f52,f53,f54,f55,f56,f57"
    )
    d = fetch_json(url, timeout=timeout, retries=3)
    out = {}
    for kl in (d.get("data") or {}).get("klines") or []:
        parts = kl.split(",")
        if len(parts) >= 3:
            out[parts[0]] = float(parts[2])
    return out


def eastmoney_bars(secid, beg, end, timeout=30):
    """东财日 K 全字段，返回 {date: {open, close, high, low, volume, amount}}。"""
    url = (
        "https://push2his.eastmoney.com/api/qt/stock/kline/get"
        f"?secid={secid}&klt=101&fqt=1&beg={beg}&end={end}"
        "&fields1=f1,f2,f3,f4,f5&fields2=f51,f52,f53,f54,f55,f56,f57"
    )
    d = fetch_json(url, timeout=timeout, retries=3)
    out = {}
    for kl in (d.get("data") or {}).get("klines") or []:
        parts = kl.split(",")
        if len(parts) >= 7:
            out[parts[0]] = {"open": float(parts[1]), "close": float(parts[2]),
                             "high": float(parts[3]), "low": float(parts[4]),
                             "volume": float(parts[5]), "amount": float(parts[6])}
    return out


# ---------------------------------------------------------------- 汇金
HUIJIN_CODES = [
    ("上证50", "上证50ETF华夏", "510050", "SH"),
    ("沪深300", "300ETF", "510300", "SH"),
    ("沪深300", "HS300ETF", "510310", "SH"),
    ("沪深300", "华夏300", "510330", "SH"),
    ("中证500", "中证500ETF", "510500", "SH"),
    ("中证500", "500ETF", "512500", "SH"),
    ("中证1000", "1000ETF", "512100", "SH"),
    ("中证1000", "1000基金", "560010", "SH"),
    ("科创50", "科创50", "588000", "SH"),
    ("科创50", "科创板50", "588080", "SH"),
    ("中证500", "中证500ETF嘉实", "159922", "SZ"),
    ("中证1000", "中证1000ETF华夏", "159845", "SZ"),
    ("创业板", "创业板ETF易方达", "159915", "SZ"),
    ("创业板", "创业板ETF广发", "159952", "SZ"),
]
MIRROR_CODES = {c for _, _, c, _ in HUIJIN_CODES} - {"159922", "159952"}


def fetch_mirror():
    d = fetch_json("https://etf.maomaoci-a.com/data/data.json", timeout=40, retries=2)
    return d["dates"], d["series"]


def fetch_szse_snapshot():
    """深交所基金快照：按 code 升序翻页（20 行/页），用正则从 HTML 锚点里取
    代码与份额（万份→亿份），找到 4 只目标后提前停；返回 (snapshot_date, {code: shares_亿份}).
    行结构与 a-stock-data 的 _etf_shares_szse 一致（经实测）。"""
    import re
    targets = {"159922", "159845", "159915", "159952"}
    out = {}
    snap_date = None
    pagecount = None
    page = 1
    while True:
        url = (
            "https://fund.szse.cn/api/report/ShowReport/data"
            "?SHOWTYPE=JSON&CATALOGID=1000_lf&TABKEY=tab1&selectJjlb=ETF"
            f"&PAGENO={page}"
        )
        d = fetch_json(url, timeout=30, retries=1,
                       headers={"Referer": "https://fund.szse.cn/"})
        if not isinstance(d, list) or not d:
            raise ValueError(f"SZSE page {page}: bad structure")
        node = d[0]
        meta = node.get("metadata") or {}
        if snap_date is None:
            snap_date = meta.get("subname")
            pagecount = int(meta.get("pagecount") or 0)
            if not pagecount:
                raise ValueError("SZSE pagecount missing")
        elif meta.get("subname") != snap_date:
            raise ValueError("SZSE snapshot changed date mid-pagination")
        rows = node.get("data") or []
        if not rows:
            raise ValueError(f"SZSE page {page} empty")
        for r in rows:
            m_code = re.search(r"<u>(\d{6})</u>", r.get("sys_key") or "")
            m_sh = re.search(r">([\d,\.]+)</a>", r.get("dqgm") or "")
            if not (m_code and m_sh):
                continue
            code = m_code.group(1)
            if code in targets:
                out[code] = float(m_sh.group(1).replace(",", "")) / 10000.0
        if targets <= set(out):
            break
        page += 1
        if page > pagecount:
            break
        time.sleep(0.3)
    return snap_date, out


def signal_of(est_day, est_d5):
    if est_day is None or est_d5 is None:
        return None
    if est_day > 0 and est_d5 > 0:
        return "进场"
    if est_day < 0 and est_d5 < 0:
        return "出场"
    return "中性"


def overall_status(est_day, est_d5, est_d20):
    if est_day > 0 and est_d5 > 0 and est_d20 > 0:
        return "持续进场"
    if est_day < 0 and est_d5 < 0 and est_d20 < 0:
        return "持续出场"
    if est_d20 > 0 and (est_day <= 0 or est_d5 <= 0):
        return "进场放缓"
    return "观望"


def refresh_huijin():
    """干净口径刷新（08:30 运行：镜像站已更新到 T， 深交所快照为 T 的确认值）。
    12 只镜像 ETF 全量重算；159922/159952 无公开历史，份额历史在
    data.sz_daily 里逐日累积，未满 5/20 日前其近 5/20 日估算净额为 null
    并标 partial，绝不拿旧滚动值冒充当日值。"""
    path = os.path.join(DATA, "huijin.json")
    if not os.path.exists(path):
        log("[huijin] skip: file missing")
        return
    cur = load_json(path)
    dates, series = fetch_mirror()
    if len(dates) < 25:
        raise ValueError(f"mirror dates too short: {len(dates)}")
    target = dates[-1]
    log(f"[huijin] mirror latest date: {target}")
    cal = {d: i for i, d in enumerate(dates)}

    try:
        snap_date, sz = fetch_szse_snapshot()
    except Exception as e:  # noqa: BLE001
        log(f"[huijin] SZSE snapshot failed: {e}")
        snap_date, sz = None, {}
    log(f"[huijin] SZSE snapshot date: {snap_date}, rows: {len(sz)}")
    sz_usable = snap_date == target

    beg = dates[-25].replace("-", "")
    end = target.replace("-", "")
    closes = {}
    consec_fail = 0
    for _, _, code, ex in HUIJIN_CODES:
        if consec_fail >= 3:
            log(f"[huijin] kline circuit breaker: skip {code} (3 consecutive failures)")
            closes[code] = {}
            continue
        secid = ("1." if ex == "SH" else "0.") + code
        try:
            closes[code] = eastmoney_kline(secid, beg, end)
            consec_fail = 0
        except Exception as e:  # noqa: BLE001
            log(f"[huijin] kline fail {code}: {e}")
            closes[code] = {}
            consec_fail += 1

    # 镜像站 close（与 dates 同下标；约滞后 2 天，仅作 kline 缺失时的备用）
    mirror_close = {}
    for _code in MIRROR_CODES:
        _cl = (series.get(_code) or {}).get("close") or []
        for _i, _d in enumerate(dates):
            if _i < len(_cl) and _cl[_i] is not None:
                mirror_close[(_code, _d)] = _cl[_i]

    def close_on(code, date):
        v = (closes.get(code) or {}).get(date)
        if v is None:
            v = mirror_close.get((code, date))
        return v

    def trading_days_ago(n):
        """target 往前 n 个交易日（用镜像日历）。"""
        return dates[-1 - n]

    # ---- 159922/159952 份额历史（sz_daily），首次用当前行反推 -5/-20 日点播种
    sz_daily = {k: list(v) for k, v in (cur["data"].get("sz_daily") or {}).items()}
    if not sz_daily:
        for code in ("159922", "159952"):
            old = next((r for r in cur["data"].get("rows", []) if r.get("code") == code), None)
            if not old or old.get("share_latest") is None:
                continue
            pts = []
            if old.get("share_chg5") is not None:
                # 该行 chg5/chg20 是相对其名义日期 12-10 的 5/20 个交易日前；
                # 镜像日历末日为 12-09，故 -5 日 = dates[-5]，-20 日 = dates[-20]
                pts.append({"date": dates[-5],
                            "shares": round(old["share_latest"] - old["share_chg5"], 2)})
            if old.get("share_chg20") is not None:
                pts.append({"date": dates[-20],
                            "shares": round(old["share_latest"] - old["share_chg20"], 2)})
            pts.append({"date": target, "shares": round(old["share_latest"], 2)})
            sz_daily[code] = sorted(pts, key=lambda p: p["date"])
        log(f"[huijin] seeded sz_daily: { {k: len(v) for k, v in sz_daily.items()} }")

    def sz_lookup(code, date):
        for p in sz_daily.get(code, []):
            if p["date"] == date:
                return p["shares"]
        return None

    def sz_est_window(code, n):
        """近 n 日逐日估算净额（需窗口内每日份额齐全，否则 null）。"""
        idx_t = cal[target]
        total = 0.0
        for k in range(idx_t - n + 1, idx_t + 1):
            d0, d1 = dates[k - 1], dates[k]
            s0 = sz_lookup(code, d0)
            s1 = sz_lookup(code, d1)
            c = close_on(code, d1)
            if s0 is None or s1 is None or c is None:
                return None
            total += (s1 - s0) * c
        return total

    rows = []
    tot = {"share": 0.0, "scale": 0.0, "est_day": 0.0, "est_d5": 0.0, "est_d20": 0.0}
    partial = {"day": False, "chg5": False, "chg20": False}
    for zone, name, code, ex in HUIJIN_CODES:
        s = series.get(code, {})
        shares = s.get("shares") or []
        if code in MIRROR_CODES and len(shares) >= 22:
            latest, prev = shares[-1], shares[-2]
            d5, d20 = shares[-6], shares[-21]
            close = close_on(code, target)
            prev_close = close_on(code, dates[-2])
            est_d5 = est_d20 = 0.0
            ok5 = ok20 = True
            for k in range(-20, 0):
                chg = shares[k] - shares[k - 1]
                c = close_on(code, dates[k])
                if c is None:
                    if k >= -5:
                        ok5 = False
                    ok20 = False
                    continue
                if k >= -5:
                    est_d5 += chg * c
                est_d20 += chg * c
            est_day = (latest - prev) * close if close is not None else None
            if not ok5:
                est_d5 = None
            if not ok20:
                est_d20 = None
            scale = latest * close if close is not None else None
            prev_scale = prev * prev_close if prev_close is not None else None
            row = {
                "zone": zone, "code": code, "name": name, "exchange": ex,
                "date": target, "close": close,
                "share_latest": round(latest, 2),
                "share_day_change": round(latest - prev, 2),
                "share_day_pct": round((latest - prev) / prev * 100, 2) if prev else None,
                "share_chg5": round(latest - d5, 2),
                "share_chg20": round(latest - d20, 2),
                "scale_latest": round(scale, 2) if scale is not None else None,
                "scale_day_change": round(scale - prev_scale, 2) if (scale is not None and prev_scale is not None) else None,
                "est_day": round(est_day, 2) if est_day is not None else None,
                "est_d5": round(est_d5, 2) if est_d5 is not None else None,
                "est_d20": round(est_d20, 2) if est_d20 is not None else None,
                "signal": signal_of(est_day, est_d5),
            }
        elif ex == "SZ" and code in ("159922", "159952"):
            if not (sz_usable and code in sz):
                old = next((r for r in cur["data"].get("rows", []) if r.get("code") == code), None)
                if not old:
                    log(f"[huijin] no data for {code}, skipped")
                    partial["day"] = partial["chg5"] = partial["chg20"] = True
                    continue
                rows.append(dict(old, stale=True))
                for k in ("scale_latest", "est_day", "est_d5", "est_d20"):
                    if old.get(k) is not None:
                        tot[{"scale_latest": "scale", "est_day": "est_day",
                             "est_d5": "est_d5", "est_d20": "est_d20"}[k]] += old[k]
                tot["share"] += old.get("share_latest") or 0.0
                continue
            latest = sz[code]
            # 追加当日份额点（去重）
            pts = [p for p in sz_daily.get(code, []) if p["date"] != target]
            pts.append({"date": target, "shares": round(latest, 2)})
            sz_daily[code] = sorted(pts, key=lambda p: p["date"])
            close = close_on(code, target)
            s_prev = sz_lookup(code, trading_days_ago(1))
            s_d5 = sz_lookup(code, trading_days_ago(5))
            s_d20 = sz_lookup(code, trading_days_ago(20))
            share_day = (latest - s_prev) if s_prev is not None else None
            est_day = share_day * close if (share_day is not None and close is not None) else None
            est_d5 = sz_est_window(code, 5)
            est_d20 = sz_est_window(code, 20)
            scale = latest * close if close is not None else None
            row = {
                "zone": zone, "code": code, "name": name, "exchange": ex,
                "date": target, "close": close,
                "share_latest": round(latest, 2),
                "share_day_change": round(share_day, 2) if share_day is not None else None,
                "share_day_pct": round(share_day / s_prev * 100, 2) if (share_day is not None and s_prev) else None,
                "share_chg5": round(latest - s_d5, 2) if s_d5 is not None else None,
                "share_chg20": round(latest - s_d20, 2) if s_d20 is not None else None,
                "scale_latest": round(scale, 2) if scale is not None else None,
                "scale_day_change": None,
                "est_day": round(est_day, 2) if est_day is not None else None,
                "est_d5": round(est_d5, 2) if est_d5 is not None else None,
                "est_d20": round(est_d20, 2) if est_d20 is not None else None,
                "signal": signal_of(est_day, est_d5),
            }
        else:
            old = next((r for r in cur["data"].get("rows", []) if r.get("code") == code), None)
            if not old:
                log(f"[huijin] no data for {code}, skipped")
                partial["day"] = partial["chg5"] = partial["chg20"] = True
                continue
            rows.append(dict(old, stale=True))
            continue
        rows.append(row)
        if row.get("scale_latest") is not None:
            tot["scale"] += row["scale_latest"]
        tot["share"] += row["share_latest"] or 0.0
        for k in ("est_day", "est_d5", "est_d20"):
            v = row.get(k)
            if v is not None:
                tot[k] += v
            else:
                partial[{"est_day": "day", "est_d5": "chg5", "est_d20": "chg20"}[k]] = True

    # 守卫：目标日收盘价覆盖不足（东财 kline 拉不到）时绝不写回劣化文件，留旧文件不动。
    covered = sum(1 for r in rows if r.get("date") == target and r.get("close") is not None)
    if covered < 12:
        log(f"[huijin] SKIP write: only {covered}/14 closes on {target} (kline down?), keep old file")
        return

    est_day, est_d5, est_d20 = tot["est_day"], tot["est_d5"], tot["est_d20"]
    status = overall_status(est_day, est_d5, est_d20) if not (
        partial["day"] or partial["chg5"] or partial["chg20"]) else "观望（部分统计）"

    # 趋势：沿用旧 points，追加新一日（去重、保留近 60 点）
    trend = dict(cur["data"].get("trend") or {})
    points = list(trend.get("points") or [])
    covered = sum(1 for r in rows if r.get("est_day") is not None and not r.get("stale"))
    if not points or points[-1].get("date") != target:
        points.append({"date": target, "value": round(est_day, 2), "coveredCount": covered})
    points = points[-60:]
    trend["points"] = points

    streak_days, streak_dir = 1, ("in" if est_day > 0 else "out" if est_day < 0 else None)
    for pt in reversed(points[:-1]):
        v = pt.get("value")
        if streak_dir == "in" and v is not None and v > 0:
            streak_days += 1
        elif streak_dir == "out" and v is not None and v < 0:
            streak_days += 1
        else:
            break

    base = cur["data"].get("baseline_20251231")
    if not base:
        t = cur["data"].get("total", {})
        base = {
            "share_total": round(t.get("share", {}).get("latest", 0) - t.get("share", {}).get("yearChange", 0), 2),
            "scale_total": round(t.get("scale", {}).get("latest", 0) - t.get("scale", {}).get("yearChange", 0), 2),
        }
    total = {
        "share": {
            "latest": round(tot["share"], 2),
            "dayChange": None, "dayPct": None, "chg5": None, "chg20": None,
            "yearChange": round(tot["share"] - base["share_total"], 2),
            "yearPct": round(tot["share"] / base["share_total"] * 100, 2) if base["share_total"] else None,
        },
        "scale": {
            "latest": round(tot["scale"], 2),
            "dayChange": None, "dayPct": None, "chg5": None, "chg20": None,
            "yearChange": round(tot["scale"] - base["scale_total"], 2),
            "yearPct": round(tot["scale"] / base["scale_total"] * 100, 2) if base["scale_total"] else None,
        },
        "partial": {"day": partial["day"], "chg5": partial["chg5"],
                    "chg20": partial["chg20"], "year": True},
    }

    nd = dict(cur["data"])
    nd["headline_clean"] = {
        "date": target, "status": status,
        "streak_days": streak_days, "streak_direction": streak_dir,
        "est_day": round(est_day, 2), "est_d5": round(est_d5, 2), "est_d20": round(est_d20, 2),
    }
    nd["mixed_evening"] = None
    nd["total"] = total
    nd["rows"] = rows
    nd["trend"] = trend
    nd["baseline_20251231"] = base
    nd["sz_daily"] = sz_daily

    new = dict(cur)
    new["as_of"] = target
    new["status"] = "live-daily"
    new["note"] = (
        f"干净口径 {target}（08:30 运行，镜像站与深交所快照日期一致）：{status}，"
        f"当日估算净申购 {est_day:+.2f} 亿、近 5 日 {est_d5:+.2f} 亿、近 20 日 {est_d20:+.2f} 亿。"
        "份额变动是申赎净额代理指标，不是汇金买入明细；汇金持仓只在季报/年报披露。"
        + (" 159922/159952 近 5/20 日估算净额因无公开历史、待逐日累积，当前合计为部分统计。" if (partial["chg5"] or partial["chg20"]) else "")
        + (" 深市快照日期与镜像不一致，深市 4 只沿用旧值并标 stale。" if not sz_usable else "")
    )
    new["data"] = nd
    # 只有数据真正变化才写（generated_at 不参与比较，避免每天空提交）
    if (cur.get("data") == nd and cur.get("as_of") == target):
        log("[huijin] no data change")
        return
    new["generated_at"] = now_bj().isoformat(timespec="seconds")
    write_json(path, new)
    log(f"[huijin] updated as_of={target} status={status} est_day={est_day:+.2f}")


# ---------------------------------------------------------------- OKX
def refresh_okx():
    path = os.path.join(DATA, "okx.json")
    if not os.path.exists(path):
        log("[okx] skip: file missing")
        return
    cur = load_json(path)
    import copy as _copy
    rows = (cur.get("data") or {}).get("rows") or cur.get("data", {}).get("contracts") or []
    old_rows = _copy.deepcopy(rows)
    if not rows:
        log("[okx] skip: no rows in file")
        return
    inst_ids = []
    for r in rows:
        iid = r.get("instId") or r.get("inst_id") or r.get("code")
        if iid:
            inst_ids.append(iid)
    if not inst_ids:
        log("[okx] skip: no instId recorded")
        return

    tick = fetch_json("https://www.okx.com/api/v5/market/tickers?instType=SWAP",
                      timeout=30, retries=2)
    tmap = {t["instId"]: t for t in tick.get("data", [])}

    # 指数参考价：/tickers 不接受 instType=INDEX（返回 51000）。
    # 首选一次拉全量 /index-tickers?quoteCcy=USD（约 1400 条），失败再逐只补；
    # 仍失败的行 idxPx/premium 置 null，不用旧值冒充。
    def ref_candidates(iid):
        base = iid.replace("-USDT-SWAP", "").replace("-USD-SWAP", "")
        return (base + "-USD", base + "-USDT")

    idx_map = {}
    try:
        d = fetch_json("https://www.okx.com/api/v5/market/index-tickers?quoteCcy=USD",
                       timeout=30, retries=2)
        for t in d.get("data") or []:
            if t.get("instId") and t.get("idxPx"):
                idx_map[t["instId"]] = float(t["idxPx"])
        log(f"[okx] bulk index-tickers: {len(idx_map)} entries")
    except Exception as e:  # noqa: BLE001
        log(f"[okx] bulk index-tickers failed: {e}")

    def ref_px(iid):
        for cand in ref_candidates(iid):
            if cand in idx_map:
                return idx_map[cand]
        return None

    missing = [iid for iid in inst_ids if ref_px(iid) is None]
    if missing:
        def fetch_idx(iid):
            for cand in ref_candidates(iid):
                try:
                    d = fetch_json(
                        "https://www.okx.com/api/v5/market/index-tickers"
                        f"?instId={cand}", timeout=20, retries=1)
                    arr = d.get("data") or []
                    if arr and arr[0].get("idxPx"):
                        return cand, float(arr[0]["idxPx"])
                except Exception:  # noqa: BLE001
                    continue
            return None, None

        ex2 = ThreadPoolExecutor(max_workers=8)
        futs2 = {ex2.submit(fetch_idx, iid): iid for iid in missing}
        deadline2 = time.time() + 120
        try:
            for f in as_completed(futs2, timeout=125):
                if time.time() > deadline2:
                    break
                try:
                    cand, val = f.result(timeout=5)
                    if cand is not None:
                        idx_map[cand] = val
                except Exception:  # noqa: BLE001
                    pass
        except TimeoutError:
            pass
        finally:
            ex2.shutdown(wait=False, cancel_futures=True)
    log(f"[okx] idxPx available for {sum(1 for iid in inst_ids if ref_px(iid) is not None)}/{len(inst_ids)} rows")

    def fetch_oi(iid):
        try:
            d = fetch_json(
                "https://www.okx.com/api/v5/public/open-interest"
                f"?instType=SWAP&instId={iid}", timeout=20, retries=1)
            arr = d.get("data") or []
            return float(arr[0]["oiUsd"]) if arr else None
        except Exception:  # noqa: BLE001
            return None

    # 持仓量：逐只拉太慢，设 90 秒总预算，超时未取到的行写 null（缺失，不编数）。
    # 注意：ThreadPoolExecutor 的 with 会等全部任务完成，必须用 shutdown(wait=False)
    # 才能真正按预算提前走。
    oi_map = {}
    ex = ThreadPoolExecutor(max_workers=10)
    futs = {ex.submit(fetch_oi, iid): iid for iid in inst_ids}
    deadline = time.time() + 90
    try:
        for f in as_completed(futs, timeout=95):
            if time.time() > deadline:
                break
            try:
                oi_map[futs[f]] = f.result(timeout=5)
            except Exception:  # noqa: BLE001
                oi_map[futs[f]] = None
    except TimeoutError:
        pass
    finally:
        ex.shutdown(wait=False, cancel_futures=True)

    updated = 0
    for r in rows:
        iid = r.get("instId") or r.get("inst_id") or r.get("code")
        t = tmap.get(iid)
        if not t:
            continue
        try:
            last = float(t["last"])
            open24 = float(t["open24h"])
        except (KeyError, TypeError, ValueError):
            continue
        ref = ref_px(iid)
        r["last"] = last
        r["changePct"] = round((last - open24) / open24 * 100, 2) if open24 else None
        try:
            r["high24h"] = float(t["high24h"])
            r["low24h"] = float(t["low24h"])
        except (KeyError, TypeError, ValueError):
            pass
        try:
            r["volUsd"] = round(float(t["volCcy24h"]) * last, 2)
        except (KeyError, TypeError, ValueError):
            r["volUsd"] = None
        if ref:
            r["idxPx"] = ref
            r["premiumPct"] = round((last - ref) / ref * 100, 2)
        else:
            r["idxPx"] = None
            r["premiumPct"] = None
        if oi_map.get(iid) is not None:
            r["oiUsd"] = round(oi_map[iid], 2)
        else:
            r["oiUsd"] = None
        updated += 1

    new = dict(cur)
    new["status"] = "live-daily"
    new["prices_asof"] = now_bj().strftime("%Y-%m-%d %H:%M")
    _note = cur.get("note") or ""
    _add = "价格/偏离/成交额/持仓量由每日定时任务从 OKX 公开接口刷新；每条中文解读为快照时的分析，不随价格刷新。"
    if "由每日定时任务从 OKX 公开接口刷新" not in _note:
        _note = _note + " " + _add
    new["note"] = _note
    if old_rows == rows and cur.get("status") == "live-daily":
        log("[okx] no data change")
        return
    new["generated_at"] = now_bj().isoformat(timespec="seconds")
    write_json(path, new)
    log(f"[okx] updated {updated}/{len(rows)} rows")


# ---------------------------------------------------------------- 指数（策略池）
POOL_INDEX = [
    ("上证指数", "000001", "1.000001"),
    ("深证成指", "399001", "0.399001"),
    ("创业板指", "399006", "0.399006"),
    ("沪深300", "000300", "1.000300"),
    ("中证500", "000905", "1.000905"),
    ("科创50", "000688", "1.000688"),
]


def refresh_pool_indices():
    path = os.path.join(DATA, "pool.json")
    if not os.path.exists(path):
        log("[pool] skip: file missing")
        return
    cur = load_json(path)
    today = now_bj().strftime("%Y%m%d")
    beg = (now_bj() - timedelta(days=10)).strftime("%Y%m%d")
    out = []
    last_date = None
    consec_fail = 0
    for name, code, secid in POOL_INDEX:
        if consec_fail >= 3:
            log(f"[pool] kline circuit breaker: skip {name}")
            continue
        try:
            bars = eastmoney_bars(secid, beg, today)
            consec_fail = 0
        except Exception as e:  # noqa: BLE001
            log(f"[pool] kline fail {name}: {e}")
            consec_fail += 1
            continue
        ds = sorted(bars)
        if len(ds) < 2:
            continue
        if last_date is None:
            last_date = ds[-1]
        last, prev = ds[-1], ds[-2]
        b, pb = bars[last], bars[prev]
        out.append({
            "code": code, "name": name,
            "close": b["close"], "prevClose": pb["close"],
            "open": b["open"], "high": b["high"], "low": b["low"],
            "pctChg": round((b["close"] - pb["close"]) / pb["close"] * 100, 2),
            "amount": b["amount"], "source": "eastmoney",
        })
    if len(out) < 6 or not last_date:
        log(f"[pool] only {len(out)}/6 indices fetched, skip")
        return
    asof = f"{last_date[:4]}-{last_date[4:6]}-{last_date[6:]}"
    old_idx = (cur.get("data") or {}).get("indices")
    if old_idx == out and cur.get("data", {}).get("indices_asof") == asof:
        log("[pool] no data change")
        return
    new = dict(cur)
    nd = dict(cur.get("data") or {})
    nd["indices"] = out
    nd["indices_asof"] = asof
    new["data"] = nd
    new["generated_at"] = now_bj().isoformat(timespec="seconds")
    _note = cur.get("note") or ""
    for _m in ("6 指数点位于 ", "6 指数点位为 "):
        _i = _note.find(_m)
        if _i >= 0:
            _j = _note.find("。", _i)
            if _j >= 0:
                _note = (_note[:_i] + _note[_j + 1:]).strip()
    new["note"] = _note + (
        f" 6 指数点位为 {asof} 收盘，由每日定时任务从东财公开接口刷新；"
        "策略目录/赛道轮动/连板梯队为快照，不随刷新。")
    write_json(path, new)
    log(f"[pool] indices updated as_of={asof}")


def main():
    log(f"refresh start {now_bj().isoformat(timespec='seconds')}")
    for name, fn in (("huijin", refresh_huijin), ("okx", refresh_okx),
                     ("pool-indices", refresh_pool_indices)):
        try:
            fn()
        except Exception as e:  # noqa: BLE001
            log(f"[{name}] FAILED: {type(e).__name__}: {e}")
    # meta 生成时间
    mp = os.path.join(DATA, "meta.json")
    if os.path.exists(mp):
        try:
            m = load_json(mp)
            m["generated_at"] = now_bj().isoformat(timespec="seconds")
            write_json(mp, m)
        except Exception as e:  # noqa: BLE001
            log(f"[meta] update failed: {e}")
    log("refresh done")


if __name__ == "__main__":
    main()
