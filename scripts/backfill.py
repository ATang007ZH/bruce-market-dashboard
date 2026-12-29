# -*- coding: utf-8 -*-
"""
布鲁斯三层行情看板 · 历史数据回填

用法：
    python scripts/backfill.py --days 250
    python scripts/backfill.py --days 250 --overwrite
    python scripts/backfill.py --basis-only
    python scripts/backfill.py --pcr-only
    python scripts/backfill.py --fx-only
    python scripts/backfill.py --gc-only
    python scripts/backfill.py --lb-only
    python scripts/backfill.py --hsi-only
    python scripts/backfill.py --etf-only
    python scripts/backfill.py --gdp-only
    python scripts/backfill.py --eqpe-only
    python scripts/backfill.py --stable-only
"""
import urllib.request, json, ssl, time, sys, os, glob, argparse, re, bisect
from concurrent.futures import ThreadPoolExecutor
from collections import defaultdict

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

_SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if _SCRIPT_DIR not in sys.path:
    sys.path.insert(0, _SCRIPT_DIR)

from sources import (
    ROOT, DATA, HIST, STABLE_FILE, GDP_FILE,
    HDR, CTX, IDX, ETF_LIST,
    http_text, kline_sina, kline_tencent, kline as source_kline, stock_list,
    fetch_yields, yields_map, pcr_of, fetch_if_daily, fetch_gc_daily,
    fetch_cnh_map, fetch_hs300pe_hist, fetch_eq_pe_hist_map,
    fetch_dr007, fetch_shibor_1y, dr007_series, shibor1y_series, stable_fund_chg,
    sf_series_all, sf_avail_quarter,
    fetch_mkt_erp,
    if_near_code, if_next_code, if_contract_expiry, kline_if_contract,
)

# 落盘结构（主结构、主流程键序、默认值）统一取 schema，与 fetch_all 引用同一份。
import schema


# HTTP 取数函数已迁至 sources.py：http_text


# kline_sina 已迁至 sources.py


# kline_tencent 已迁至 sources.py


def kline(sym, n):
    """回填用：新浪优先（>=15 根），否则腾讯；保持返回纯 list 的旧接口。"""
    kl, _src = source_kline(sym, None, n, ("sina", "tencent"), 15, keep_short=True)
    return kl


def kline_if_main(n=800):
    u = ("https://stock2.finance.sina.com.cn/futures/api/jsonp.php/"
         "var%20_IF0=/InnerFuturesNewService.getDailyKLine?symbol=IF0")
    for enc in ("gbk", "utf-8"):
        try:
            t = http_text(u, ref="https://finance.sina.com.cn", enc=enc)
            m = re.search(r"var\s+_IF0=\((.*)\);?\s*$", t, re.S)
            if not m:
                continue
            body = m.group(1).strip()
            if body in ("null", ""):
                continue
            arr = json.loads(body)
            out = []
            for x in arr:
                try:
                    out.append({"d": x["d"], "c": float(x["c"])})
                except Exception:
                    continue
            if out:
                return out[-n:] if n else out
        except Exception:
            continue
    return []


def kline_if_main_em(n=800):
    for secid in ("8.IF0", "1.IF0"):
        try:
            u = ("https://push2his.eastmoney.com/api/qt/stock/kline/get?secid=%s"
                 "&fields1=f1&fields2=f51,f53&klt=101&fqt=1&lmt=%d&end=20500101" % (secid, n))
            j = json.loads(http_text(u, ref="https://quote.eastmoney.com/", enc="utf-8"))
            ks = (j.get("data") or {}).get("klines") or []
            out = []
            for k in ks:
                p = k.split(",")
                if len(p) >= 2:
                    try:
                        out.append({"d": p[0], "c": float(p[1])})
                    except Exception:
                        continue
            if out:
                return out
        except Exception:
            continue
    return []


# stock_list 已迁至 sources.py


def load_yields(n=600):
    return yields_map(fetch_yields(n))


def xget(url, timeout=15):
    h = dict(HDR)
    h["Referer"] = "http://www.cffex.com.cn/"
    with urllib.request.urlopen(urllib.request.Request(url, headers=h),
                                timeout=timeout, context=CTX) as r:
        return r.read().decode("utf-8", "ignore")


# pcr_of 已从 sources import，删除本地实现


def fill_pcr(autoendday=False, overwrite=False):
    files = sorted(glob.glob(os.path.join(HIST, "*.json")))
    dates = [os.path.basename(f)[:-5] for f in files
             if len(os.path.basename(f)) == len("2000-01-01.json")]
    if autoendday and not overwrite:
        todo = []
        for d in dates:
            try:
                with open(os.path.join(HIST, d + ".json"), encoding="utf-8") as fh:
                    obj = json.load(fh)
                if not obj.get("pcr"):
                    todo.append(d)
            except Exception:
                continue
        print("  autoendday：%d 天缺 pcr" % len(todo), file=sys.stderr)
        dates = todo
    print("  待补 %d 个交易日" % len(dates))
    got = {}
    done = 0
    with ThreadPoolExecutor(max_workers=6) as ex:
        for ds, r in zip(dates, ex.map(pcr_of, dates)):
            done += 1
            if r:
                got[ds] = r
            if done % 100 == 0:
                print("    %d/%d 已取到 %d" % (done, len(dates), len(got)))

    n = 0
    for ds, r in got.items():
        f = os.path.join(HIST, ds + ".json")
        try:
            with open(f, encoding="utf-8") as fh:
                rec = json.load(fh)
        except Exception:
            continue
        rec["pcr"] = r
        with open(f, "w", encoding="utf-8") as fh:
            json.dump(rec, fh, ensure_ascii=False, separators=(",", ":"))
        n += 1
    print("  写入 PCR %d / %d" % (n, len(dates)))


def cnh_map():
    return fetch_cnh_map()


def fill_fx():
    m = cnh_map()
    keys = sorted(m)
    if not keys:
        print("  汇率历史取不到")
        return
    print("  汇率 %d 条 %s~%s" % (len(keys), keys[0], keys[-1]))
    files = sorted(glob.glob(os.path.join(HIST, "*.json")))
    dates = [os.path.basename(f)[:-5] for f in files
             if len(os.path.basename(f)) == len("2000-01-01.json")]
    n = 0
    for ds in dates:
        i = bisect.bisect_right(keys, ds) - 1
        if i < 0:
            continue
        val = round(m[keys[i]], 4)
        rec = {"value": val, "date": keys[i]}
        if i >= 20:
            prev = m[keys[i - 20]]
            rec["chg20"] = round((val - prev) / prev * 100, 2)
        f = os.path.join(HIST, ds + ".json")
        try:
            with open(f, encoding="utf-8") as fh:
                obj = json.load(fh)
        except Exception:
            continue
        obj["usdcnh"] = rec
        lo = max(0, i - 19)
        obj.setdefault("spark", {})
        obj["spark"]["cnh"] = [round(m[k], 4) for k in keys[lo:i + 1]]
        with open(f, "w", encoding="utf-8") as fh:
            json.dump(obj, fh, ensure_ascii=False, separators=(",", ":"))
        n += 1
    print("  写入汇率 %d / %d" % (n, len(dates)))


def fill_gc():
    kl = fetch_gc_daily(600)
    m = {x["d"]: x["c"] for x in kl}
    keys = sorted(m)
    if not keys:
        print("  GC007 历史取不到")
        return
    print("  GC007 %d 条 %s~%s" % (len(keys), keys[0], keys[-1]))
    files = sorted(glob.glob(os.path.join(HIST, "*.json")))
    dates = [os.path.basename(f)[:-5] for f in files
             if len(os.path.basename(f)) == len("2000-01-01.json")]
    n = 0
    for ds in dates:
        i = bisect.bisect_right(keys, ds) - 1
        if i < 0:
            continue
        f = os.path.join(HIST, ds + ".json")
        try:
            with open(f, encoding="utf-8") as fh:
                obj = json.load(fh)
        except Exception:
            continue
        obj["gc007"] = {"value": m[keys[i]], "date": keys[i]}
        lo = max(0, i - 19)
        obj.setdefault("spark", {})
        obj["spark"]["gc"] = [m[k] for k in keys[lo:i + 1]]
        with open(f, "w", encoding="utf-8") as fh:
            json.dump(obj, fh, ensure_ascii=False, separators=(",", ":"))
        n += 1
    print("  写入 GC007 %d / %d" % (n, len(dates)))


def fill_basis():
    kl = fetch_if_daily(800)
    if not kl:
        print("  IF 主力日线为空，放弃")
        return
    m = {x["d"]: x["c"] for x in kl}
    keys = sorted(m)
    if not keys:
        print("  IF 主力日线为空，放弃")
        return
    print("  IF 主力 %d 条 %s~%s" % (len(keys), keys[0], keys[-1]))
    files = sorted(glob.glob(os.path.join(HIST, "*.json")))
    dates = [os.path.basename(f)[:-5] for f in files
             if len(os.path.basename(f)) == len("2000-01-01.json")]
    n = 0
    for ds in dates:
        if ds not in m:
            continue
        f = os.path.join(HIST, ds + ".json")
        try:
            with open(f, encoding="utf-8") as fh:
                obj = json.load(fh)
        except Exception:
            continue
        hs = None
        for it in obj.get("indices") or []:
            if it.get("code") == "000300":
                hs = it.get("price")
                break
        if not isinstance(hs, (int, float)) or hs <= 0:
            continue
        fut = m[ds]
        cur = obj.get("if") if isinstance(obj.get("if"), dict) else {}
        cur.update({"last": round(fut, 2),
                    "basis": round(fut - hs, 2),
                    "basisPct": round((fut - hs) / hs * 100, 3)})
        obj["if"] = cur
        with open(f, "w", encoding="utf-8") as fh:
            json.dump(obj, fh, ensure_ascii=False, separators=(",", ":"))
        n += 1
    print("  写入基差 %d / %d" % (n, len(dates)))


def fill_hsi():
    kl = kline_tencent("hkHSI", 800)
    m = {x["d"]: x["c"] for x in kl}
    keys = sorted(m)
    if not keys:
        print("  恒生指数取不到")
        return
    print("  恒生 %d 条 %s~%s" % (len(keys), keys[0], keys[-1]))
    files = sorted(glob.glob(os.path.join(HIST, "*.json")))
    dates = [os.path.basename(f)[:-5] for f in files
             if len(os.path.basename(f)) == len("2000-01-01.json")]
    n = 0
    for ds in dates:
        i = bisect.bisect_right(keys, ds) - 1
        if i < 0:
            continue
        val = round(m[keys[i]], 2)
        rec = {"value": val, "date": keys[i]}
        if i >= 20:
            prev = m[keys[i - 20]]
            rec["chg20"] = round((val - prev) / prev * 100, 2)
        f = os.path.join(HIST, ds + ".json")
        try:
            with open(f, encoding="utf-8") as fh:
                obj = json.load(fh)
        except Exception:
            continue
        obj["hsi"] = rec
        lo = max(0, i - 19)
        obj.setdefault("spark", {})
        obj["spark"]["hsi"] = [round(m[k], 2) for k in keys[lo:i + 1]]
        with open(f, "w", encoding="utf-8") as fh:
            json.dump(obj, fh, ensure_ascii=False, separators=(",", ":"))
        n += 1
    print("  写入恒生 %d / %d" % (n, len(dates)))


def fill_etf_share():
    """从 data/fetch_daily/*.json 读 etfShare 写到 history（不走东财 push2his，不卡）。"""
    fd_dir = os.path.join(DATA, "fetch_daily")
    files = sorted(glob.glob(os.path.join(fd_dir, "*.json")))
    if not files:
        print("  fetch_daily 为空，跳过 etfShare 回填")
        return
    n = 0
    for f in files:
        ds = os.path.basename(f)[:-5]
        try:
            with open(f, encoding="utf-8") as fh:
                fd = json.load(fh)
        except Exception:
            continue
        es = fd.get("etfShare")
        if not isinstance(es, dict):
            continue
        hf = os.path.join(HIST, ds + ".json")
        try:
            with open(hf, encoding="utf-8") as fh:
                obj = json.load(fh)
        except Exception:
            continue
        obj["etfShare"] = es
        with open(hf, "w", encoding="utf-8") as fh:
            json.dump(obj, fh, ensure_ascii=False, separators=(",", ":"))
        n += 1
    print("  从 fetch_daily 写 etfShare %d 个" % n)



def fill_gdp():
    gdp_rows = []
    if os.path.exists(GDP_FILE):
        with open(GDP_FILE, encoding="utf-8") as f:
            gdp_rows = json.load(f).get("data") or []
    gdp_rows.sort(key=lambda x: x["date"])
    gdp_keys = [x["date"] for x in gdp_rows]
    if not gdp_rows:
        print("  GDP 季度序列缺失，先写 data/gdp.json")
        return
    files = sorted(glob.glob(os.path.join(HIST, "*.json")))
    dates = [os.path.basename(f)[:-5] for f in files
             if len(os.path.basename(f)) == len("2000-01-01.json")]
    n = 0
    for ds in dates:
        i = bisect.bisect_right(gdp_keys, ds) - 1
        if i < 0:
            continue
        g = gdp_rows[i]
        f = os.path.join(HIST, ds + ".json")
        try:
            with open(f, encoding="utf-8") as fh:
                obj = json.load(fh)
        except Exception:
            continue
        obj["mktCapGdp"] = {"gdp": g["gdp"], "gdpDate": g["date"],
                            "totalMv": None, "ratio": None, "backfill": True}
        with open(f, "w", encoding="utf-8") as fh:
            json.dump(obj, fh, ensure_ascii=False, separators=(",", ":"))
        n += 1
    print("  写入 GDP 对齐 %d / %d" % (n, len(dates)))


def fill_eq_pe():
    """用 AKShare 历史序列按日期写 eqPe。"""
    try:
        pe_map = fetch_eq_pe_hist_map()
    except Exception as e:
        print("  ! akshare 失败: %s" % e)
        return
    if not pe_map:
        print("  ! akshare 空")
        return
    files = sorted(glob.glob(os.path.join(HIST, "*.json")))
    dates = [os.path.basename(f)[:-5] for f in files
             if len(os.path.basename(f)) == len("2000-01-01.json")]
    n = 0
    for ds in dates:
        if ds not in pe_map:
            continue
        f = os.path.join(HIST, ds + ".json")
        try:
            with open(f, encoding="utf-8") as fh:
                obj = json.load(fh)
        except Exception:
            continue
        obj["eqPe"] = pe_map[ds]
        if isinstance(obj["eqPe"], dict) and "pct10y" not in obj["eqPe"] and "pct" in obj["eqPe"]:
            obj["eqPe"]["pct10y"] = obj["eqPe"].get("pct")
        with open(f, "w", encoding="utf-8") as fh:
            json.dump(obj, fh, ensure_ascii=False, separators=(",", ":"))
        n += 1
    print("  eqPe 回填 %d / %d" % (n, len(dates)))



def _prev_quarter_hit(q):
    """从 history 找上一季 stableFund.hit。q 形如 'YYYY-MM-DD'（季末）。"""
    try:
        y, m = int(q[:4]), int(q[5:7])
        if m == 3:
            pq = f"{y-1}-12-31"
        elif m == 6:
            pq = f"{y}-03-31"
        elif m == 9:
            pq = f"{y}-06-30"
        else:
            pq = f"{y}-09-30"
        files = sorted(glob.glob(os.path.join(HIST, "*.json")), reverse=True)
        for f in files:
            try:
                with open(f, encoding="utf-8") as fh:
                    obj = json.load(fh)
                sf = obj.get("stableFund")
                if isinstance(sf, dict) and sf.get("quarter") == pq and isinstance(sf.get("hit"), (int, float)):
                    return sf["hit"]
            except Exception:
                continue
    except Exception:
        pass
    return None


def fill_stable_fund():
    # [patch_stable_series_source] 按报告期重建稳定资金季序列（写那个单独数据文件 data/stable_fund.json）。
    # 数据/算法解耦：只存各季“汇金/证金在场家数”，方向由页面现算；不改 history 记录、不落算出来的字段。
    sers = sf_series_all()
    if not sers:
        print("  稳定资金季序列：未取到任何季，跳过（不写 history 记录）")
        return
    import datetime as _sfdt
    upto = sf_avail_quarter(_sfdt.date.today().isoformat())
    ks = [k for k in sorted(sers) if not upto or k <= str(upto)]
    if not ks:
        print("  稳定资金季序列：闸门 %s 内无可用季，跳过（不写 history 记录）" % upto)
        return
    cur = ks[-1]
    hist = [{"quarter": k, "hit": sers[k]} for k in ks if k < cur]
    payload = {"quarter": cur, "hit": int(sers[cur]), "shares": float(sers[cur]),
               "ts": time.strftime("%Y-%m-%d %H:%M:%S"), "hist": hist}
    with open(STABLE_FILE, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, separators=(",", ":"))
    print("  写入稳定资金季序列 %d 季（本季 %s hit=%d，覆盖 %s ~ %s；不写 history 记录）"
          % (len(hist), cur, sers[cur], ks[0], cur))


def lb_of(kl, i):
    if i is None or i < 20 or not kl:
        return {}
    m20 = sum(x["vol"] for x in kl[i - 20:i]) / 20.0
    m5 = sum(x["vol"] for x in kl[i - 5:i]) / 5.0
    if not m20 or not m5:
        return {}
    return {"liangbi": round(kl[i]["vol"] / m20, 2),
            "liangbi5": round(kl[i]["vol"] / m5, 2),
            "ma20vol": round(m20 / 1e8, 2)}

def fill_pe():
    """用 AKShare 补历史 PE 与 ERP。月度 PE 按最近月末匹配到日度文件。"""
    import bisect
    try:
        import akshare as ak
    except ImportError:
        print("  ! 需要 pip install akshare")
        return

    print("  → 拉 stock_a_ttm_lyr ...")
    try:
        df = ak.stock_a_ttm_lyr()
        print("  ✓ stock_a_ttm_lyr %d 行" % len(df))
    except Exception as e:
        print("  ! stock_a_ttm_lyr 失败：%s" % e)
        return

    pe_map = {}
    for _, row in df.iterrows():
        d = str(row.get("date"))[:10]
        v = row.get("middlePETTM")
        if d and v is not None:
            try:
                pe_map[d] = {"median": float(v)}
            except Exception:
                pass
    import bisect
    all_vals = sorted([x["median"] for x in pe_map.values() if x["median"] is not None])[-120:]
    for d, x in pe_map.items():
        if x["median"] is not None and len(all_vals) > 0:
            x["pct"] = round(bisect.bisect_right(all_vals, x["median"]) / len(all_vals) * 100, 1)
        else:
            x["pct"] = None
    print("  pe_map %d 条，样例：%s" % (len(pe_map), list(pe_map.items())[:2]))

    print("  → 拉 stock_index_pe_lg ...")
    pe300 = {}
    try:
        df300 = ak.stock_index_pe_lg(symbol="沪深300")
        print("  ✓ stock_index_pe_lg %d 行" % len(df300))
        for _, r in df300.iterrows():
            d = str(r.get("日期"))[:10]
            v = r.get("滚动市盈率")
            if d and v is not None:
                try:
                    pe300[d] = float(v)
                except Exception:
                    pass
        print("  pe300 %d 条，样例：%s" % (len(pe300), list(pe300.items())[:2]))
    except Exception as e:
        print("  ! stock_index_pe_lg 失败：%s" % e)

    pe_keys = sorted(pe_map)
    pe300_keys = sorted(pe300)

    files = sorted(glob.glob(os.path.join(HIST, "*.json")))
    dates = [os.path.basename(f)[:-5] for f in files if len(os.path.basename(f)) == 15]
    print("  历史文件 %d 个" % len(dates))

    n = 0
    hit_eq = hit_pe = hit_erp = 0
    for ds in dates:
        f = os.path.join(HIST, ds + ".json")
        try:
            with open(f, encoding="utf-8") as fh:
                obj = json.load(fh)
        except Exception:
            continue

        i = bisect.bisect_right(pe_keys, ds) - 1
        if i >= 0:
            k = pe_keys[i]
            obj["eqPe"] = {"median": round(pe_map[k]["median"], 2),
                           "pct": pe_map[k]["pct"],
                           "date": k,
                           "peSrc": schema.EQPE_SRC_AKSHARE}
            hit_eq += 1

        j = bisect.bisect_right(pe300_keys, ds) - 1
        if j >= 0:
            k = pe300_keys[j]
            obj["hs300pe"] = round(pe300[k], 2)
            hit_pe += 1
            y = obj.get("yields") or {}
            if isinstance(y.get("cn10y"), (int, float)):
                obj["erp"] = round(100.0 / pe300[k] - y["cn10y"], 3)
                hit_erp += 1

        with open(f, "w", encoding="utf-8") as fh:
            json.dump(obj, fh, ensure_ascii=False, separators=(",", ":"))
        n += 1

    print("  写入 eqPe %d / pe300 %d / erp %d / 总 %d" % (hit_eq, hit_pe, hit_erp, n))

def fill_lb():
    ser, pos = {}, {}
    for sym, code, name in IDX:
        kl = kline(sym, 700)
        if len(kl) < 22:
            print("   ! %s %s 只有 %d 根，跳过" % (code, name, len(kl)), file=sys.stderr)
            continue
        ser[code] = kl
        pos[code] = {x["d"]: i for i, x in enumerate(kl)}
        print("   %s %s %d 根 %s~%s" % (code, name, len(kl), kl[0]["d"], kl[-1]["d"]))
    if "000300" not in ser:
        print("  沪深300 取不到，放弃")
        return
    files = sorted(glob.glob(os.path.join(HIST, "*.json")))
    objs, amts = {}, {}
    for f in files:
        d = os.path.basename(f)[:-5]
        if len(d) != 10:
            continue
        try:
            with open(f, encoding="utf-8") as fh:
                objs[d] = json.load(fh)
        except Exception:
            continue
        a = (objs[d].get("breadth") or {}).get("amtAll")
        if isinstance(a, (int, float)) and a > 0:
            amts[d] = a
    days = sorted(objs)
    kl300 = ser["000300"]
    n = 0
    for di, d in enumerate(days):
        obj = objs[d]
        for it in obj.get("indices") or []:
            code = it.get("code")
            i = pos.get(code, {}).get(d)
            lb = lb_of(ser.get(code) or [], i)
            it["liangbi"] = lb.get("liangbi")
            it["liangbi5"] = lb.get("liangbi5")
            it["ma20vol"] = lb.get("ma20vol")
            it["unit"] = "vol"
        obj.setdefault("spark", {})
        hs = pos["000300"].get(d)
        if hs is not None and hs >= 20:
            obj["spark"]["lb"] = [
                round(kl300[j]["vol"] / (sum(x["vol"] for x in kl300[j - 20:j]) / 20.0), 2)
                for j in range(max(20, hs - 19), hs + 1)]
        b = obj.get("breadth")
        if b and isinstance(b.get("amtAll"), (int, float)):
            prev = [amts[x] for x in days[:di] if x in amts][-20:]
            if len(prev) >= 10:
                ma = sum(prev) / len(prev)
                b["amtMa20"] = round(ma, 1)
                b["liangbi"] = round(b["amtAll"] / ma, 2)
                b["lbn"] = len(prev)
        with open(os.path.join(HIST, d + ".json"), "w", encoding="utf-8") as fh:
            json.dump(obj, fh, ensure_ascii=False, separators=(",", ":"))
        n += 1
    print("  写入量比 %d / %d" % (n, len(days)))


def fill_dr007():
    """用 sources.dr007_series() 全量序列按日期写 dr007。"""
    try:
        rows = dr007_series()
    except Exception as e:
        print("  FDR007 失败: %s" % e)
        return
    m = {d: v for d, v in rows}
    keys = sorted(m)
    files = sorted(glob.glob(os.path.join(HIST, "*.json")))
    dates = [os.path.basename(f)[:-5] for f in files
             if len(os.path.basename(f)) == len("2000-01-01.json")]
    n = 0
    for ds in dates:
        if ds not in m:
            continue
        i = keys.index(ds)
        chg20 = None
        if i >= 20:
            base = m[keys[i - 20]]
            if base:
                chg20 = round((m[ds] - base) / base * 100, 3)
        rec = {"value": m[ds], "date": ds, "chg20": chg20,
               "hist": [m[k] for k in keys[max(0, i - 19):i + 1]]}
        f = os.path.join(HIST, ds + ".json")
        try:
            with open(f, encoding="utf-8") as fh:
                obj = json.load(fh)
        except Exception:
            continue
        obj["dr007"] = rec
        with open(f, "w", encoding="utf-8") as fh:
            json.dump(obj, fh, ensure_ascii=False, separators=(",", ":"))
        n += 1
    print("  dr007 回填 %d / %d" % (n, len(dates)))



def fill_shibor1y():
    """用 sources.shibor1y_series(30) 按日期写 shibor1y。"""
    try:
        m = shibor1y_series(30)
    except Exception as e:
        print("  SHIBOR 失败: %s" % e)
        return
    keys = sorted(m)
    files = sorted(glob.glob(os.path.join(HIST, "*.json")))
    dates = [os.path.basename(f)[:-5] for f in files
             if len(os.path.basename(f)) == len("2000-01-01.json")]
    n = 0
    for ds in dates:
        if ds not in m:
            continue
        i = keys.index(ds)
        rec = {"value": m[ds], "date": ds,
               "hist": [m[k] for k in keys[max(0, i - 19):i + 1]]}
        f = os.path.join(HIST, ds + ".json")
        try:
            with open(f, encoding="utf-8") as fh:
                obj = json.load(fh)
        except Exception:
            continue
        obj["shibor1y"] = rec
        with open(f, "w", encoding="utf-8") as fh:
            json.dump(obj, fh, ensure_ascii=False, separators=(",", ":"))
        n += 1
    print("  shibor1y 回填 %d / %d" % (n, len(dates)))



# >>> IF 近月/次月 历史回补  (generated by patch_if_curve.py)

def _if_contract_close_map(codes):
    """批量取指定 IF 合约日线 -> {code: {date: close}}；取不到的合约给空 dict。"""
    m = {}
    for c in codes:
        try:
            kl = kline_if_contract(c, 900)
        except Exception:
            kl = []
        m[c] = {x["d"]: x["c"] for x in kl
                if isinstance(x.get("c"), (int, float)) and x.get("d")}
    return m


def _if_needed_codes(dates):
    """给定交易日集合，返回需要抓日线的 IF 合约代码（近月 + 次月）。"""
    codes = set()
    for d in dates:
        nc = if_near_code(d)
        codes.add(nc)
        codes.add(if_next_code(nc))
    return sorted(codes)


def if_near_next_pack(ds, hs, cmap):
    """单日的近月/次月合约基差年化；hs 为当日沪深300现货收盘。"""
    import datetime
    nc = if_near_code(ds)
    pack = {}
    for key, code in (("near", nc), ("next", if_next_code(nc))):
        c = (cmap.get(code) or {}).get(ds)
        if not isinstance(c, (int, float)) or not isinstance(hs, (int, float)) or hs <= 0:
            pack[key] = None
            continue
        exp = if_contract_expiry(code)
        try:
            dte = (datetime.date.fromisoformat(exp) - datetime.date.fromisoformat(ds)).days
        except Exception:
            dte = None
        bp = round((c - hs) / hs * 100, 3)
        if not dte or dte <= 5:
            ann, comp = None, False
        else:
            ann, comp = round(bp * 365 / dte, 1), True
        pack[key] = {"code": code, "last": round(c, 2), "basisPct": bp,
                     "exp": exp, "dte": dte, "ann": ann, "comparable": comp}
    return pack


def fill_if_near_next(overwrite=False):
    """按日回补 history 里 if.near / if.next（近月/次月真实合约的基差年化）。

    现货取当日记录 indices 里的 000300 收盘；期货取该日「近月 / 次月」合约日线。
    已存在 near 且 next 的日期默认跳过（--overwrite 才重写）。
    """
    files = sorted(glob.glob(os.path.join(HIST, "*.json")))
    dates = [os.path.basename(f)[:-5] for f in files
             if len(os.path.basename(f)) == len("2000-01-01.json")]
    if not dates:
        print("  history 为空，跳过 IF 近月/次月")
        return
    codes = _if_needed_codes(dates)
    print("  IF 近月/次月：需 %d 个合约日线 %s" % (len(codes), ",".join(codes)))
    cmap = _if_contract_close_map(codes)
    n = 0
    for ds in dates:
        f = os.path.join(HIST, ds + ".json")
        try:
            with open(f, encoding="utf-8") as fh:
                obj = json.load(fh)
        except Exception:
            continue
        io = obj.get("if")
        if not isinstance(io, dict):
            continue
        if (not overwrite and isinstance(io.get("near"), dict)
                and isinstance(io.get("next"), dict)):
            continue
        hs = None
        for it in obj.get("indices") or []:
            if it.get("code") == "000300":
                hs = it.get("price")
                break
        pack = if_near_next_pack(ds, hs, cmap)
        io["near"] = pack["near"]
        io["next"] = pack["next"]
        obj["if"] = io
        with open(f, "w", encoding="utf-8") as fh:
            json.dump(obj, fh, ensure_ascii=False, separators=(",", ":"))
        n += 1
    print("  IF 近月/次月回补 %d / %d 个交易日" % (n, len(dates)))

# <<< IF 近月/次月 历史回补


def main():
    os.makedirs(HIST, exist_ok=True)
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=250)
    ap.add_argument("--startday", type=str, default=None,
                    help="回填起始日期 YYYY-MM-DD，例如 2023-01-12")
    ap.add_argument("--autoendday", action="store_true",
                    help="以 history 最早日期为上界（不含该日）截断，用于往前补空洞")
    ap.add_argument("--overwrite", action="store_true")
    ap.add_argument("--workers", type=int, default=10)
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--pcr-only", action="store_true")
    ap.add_argument("--fx-only", action="store_true")
    ap.add_argument("--gc-only", action="store_true")
    ap.add_argument("--lb-only", action="store_true")
    ap.add_argument("--basis-only", action="store_true")
    ap.add_argument("--if-only", action="store_true",
                    help="只回补 history 里 if.near/if.next（近月/次月真实合约基差年化）")
    ap.add_argument("--hsi-only", action="store_true")
    ap.add_argument("--etf-only", action="store_true")
    ap.add_argument("--gdp-only", action="store_true")
    ap.add_argument("--eqpe-only", action="store_true")
    ap.add_argument("--stable-only", action="store_true")
    ap.add_argument("--with-slow", action="store_true", help="含耗时长的项：宽度逐股、PCR 逐日")
    ap.add_argument("--test", action="store_true", help="全跑含慢项、不写 history、写 data/test_backfill.json")
    ap.add_argument("--pe-only", action="store_true", help="用 AKShare 补历史 PE 与 ERP")
    args = ap.parse_args()

    TEST_MODE = args.test
    WITH_SLOW = args.with_slow or TEST_MODE
    if TEST_MODE:
        print("TEST_MODE：全跑（含慢项），不写 history，写 data/test_backfill.json", file=sys.stderr)
    if args.pe_only:
        fill_pe(); return
    if args.basis_only:
        fill_basis(); return
    if args.if_only:
        fill_if_near_next(args.overwrite); return
    if args.hsi_only:
        fill_hsi(); return
    if args.etf_only:
        fill_etf_share(); return
    if args.gdp_only:
        fill_gdp(); return
    if args.eqpe_only:
        fill_eq_pe(); return
    if args.stable_only:
        fill_stable_fund(); return
    if args.lb_only:
        fill_lb(); return
    if args.pcr_only:
        fill_pcr(args.autoendday, args.overwrite); return
    if args.fx_only:
        fill_fx(); return
    if args.gc_only:
        fill_gc(); return

    if args.startday:
        try:
            from datetime import date
            y, m, d = map(int, args.startday.split("-"))
            span = (date.today() - date(y, m, d)).days
            need = max(args.days + 40, span + 80)
        except Exception:
            need = max(args.days + 40, 2200)
    else:
        need = args.days + 400
    t0 = time.time()
    print("[1/4] 指数与国债指数日线 ...")
    idx_ser = {}
    for sym, code, name in IDX:
        try:
            kl = kline(sym, need)
            idx_ser[code] = kl
            print("   %s %s %d 根 %s~%s" % (code, name, len(kl),
                  kl[0]["d"] if kl else "-", kl[-1]["d"] if kl else "-"))
        except Exception as e:
            print("   ! %s %s" % (code, e), file=sys.stderr)
    bond_ser = []
    try:
        bond_ser = kline("sh000012", need)
        print("   国债指数 %d 根" % len(bond_ser))
    except Exception as e:
        print("   ! 国债指数 %s" % e, file=sys.stderr)

    base = idx_ser.get("000300") or []
    if not base:
        print("沪深300 日线拿不到，终止", file=sys.stderr)
        sys.exit(1)
    all_dates = [x["d"] for x in base]

    if args.startday:
        start = args.startday.strip()
        trade_dates = [d for d in all_dates if d >= start]
        print("   --startday=%s，候选 %d 个交易日（%s ~ %s）"
              % (start, len(trade_dates),
                 trade_dates[0] if trade_dates else "-",
                 trade_dates[-1] if trade_dates else "-"))
    else:
        trade_dates = all_dates[-args.days:]
        print("   --days=%d，候选 %d 个交易日（%s ~ %s）"
              % (args.days, len(trade_dates),
                 trade_dates[0] if trade_dates else "-",
                 trade_dates[-1] if trade_dates else "-"))

    if args.autoendday and not args.overwrite:
        files = glob.glob(os.path.join(HIST, "*.json"))
        hist_dates = [os.path.basename(f)[:-5] for f in files
                      if len(os.path.basename(f)) == len("2000-01-01.json")]
        if hist_dates:
            first = min(hist_dates)
            before = len(trade_dates)
            trade_dates = [d for d in trade_dates if d < first]
            print("   autoendday：history 最早 %s，只补该日之前，%d -> %d 天"
                  % (first, before, len(trade_dates)), file=sys.stderr)
        else:
            print("   autoendday：history 为空，不做上界截断", file=sys.stderr)
    # backfill 永远不写今日：今日数据只由 fetch_all.py 写；backfill 只回填 d < today
    import datetime as _dt
    today_cn = (_dt.datetime.now(_dt.timezone.utc) + _dt.timedelta(hours=8)).date().isoformat()
    before = len(trade_dates)
    trade_dates = [d for d in trade_dates if d < today_cn]
    if len(trade_dates) != before:
        print("   去掉今日 %s（今日只由 fetch_all 写），%d -> %d 天" % (today_cn, before, len(trade_dates)), file=sys.stderr)
    dset = set(trade_dates)
    if trade_dates:
        print("   交易日 %s ~ %s，共 %d 个" % (trade_dates[0], trade_dates[-1], len(trade_dates)))
    else:
        print("   交易日为空，跳过", file=sys.stderr)
        sys.exit(0)

    print("[2/4] 中美国债收益率历史 ...")
    try:
        cn10, us10 = load_yields(max(600, args.days * 2))
        print("   中国 %d 条 / 美国 %d 条" % (len(cn10), len(us10)))
    except Exception as e:
        cn10, us10 = {}, {}
        print("   ! 收益率取回失败：%s" % e, file=sys.stderr)

    print("[2.5/4] IF 主力日线 ...")
    if_kl = []
    try:
        if_kl = fetch_if_daily(need)
        print("   IF 主力 %d 根" % len(if_kl))
    except Exception as e:
        print("   ! IF 主力日线失败：%s" % e, file=sys.stderr)
    if_map = {x["d"]: x["c"] for x in if_kl}

    print("[3/4] 逐股日线聚合全市场宽度 ...")
    if not WITH_SLOW:
        print("  慢项跳过：宽度逐股（需 --with-slow 或 --test）", file=sys.stderr)
        syms = []
    else:
        syms = stock_list()
    if args.limit:
        syms = syms[:args.limit]
    print("   沪深股票 %d 只，开始抓取（约 3-5 分钟）" % len(syms))

    stat = defaultdict(lambda: {"up": 0, "dn": 0, "fl": 0, "ua": 0.0, "da": 0.0,
                                "ta": 0.0, "zt": 0, "dt": 0, "n": 0})

    def one(sym):
        try:
            return sym, kline(sym, need)
        except Exception:
            return sym, []

    done = 0
    with ThreadPoolExecutor(max_workers=args.workers) as ex:
        for sym, arr in ex.map(one, syms):
            done += 1
            if done % 500 == 0:
                print("   %d/%d  %.0fs" % (done, len(syms), time.time() - t0))
            if len(arr) < 2:
                continue
            for i in range(1, len(arr)):
                d = arr[i]["d"]
                if d not in dset:
                    continue
                prev, cur = arr[i - 1]["c"], arr[i]["c"]
                if prev <= 0:
                    continue
                pct = (cur - prev) / prev * 100
                vol = arr[i]["vol"]
                avg = (arr[i]["o"] + arr[i]["h"] + arr[i]["l"] + arr[i]["c"]) / 4
                amt = vol * avg / 1e8
                s = stat[d]
                s["n"] += 1
                s["ta"] += amt
                if pct > 0.0001:
                    s["up"] += 1
                    s["ua"] += amt
                elif pct < -0.0001:
                    s["dn"] += 1
                    s["da"] += amt
                else:
                    s["fl"] += 1
                if pct >= 9.8:
                    s["zt"] += 1
                elif pct <= -9.8:
                    s["dt"] += 1
    print("   聚合完成，%.0fs，有效交易日 %d" % (time.time() - t0, len(stat)))

    pcr_map = {}
    if not WITH_SLOW:
        print("   慢项跳过：PCR 逐日（需 --with-slow 或 --test）", file=sys.stderr)
    else:
        print("   开始 PCR，共 %d 天（并发 6，约 10-30 分钟）..." % len(trade_dates), file=sys.stderr)
        try:
            done = 0
            with ThreadPoolExecutor(max_workers=6) as ex:
                for ds, r in zip(trade_dates, ex.map(pcr_of, trade_dates)):
                    done += 1
                    if r:
                        pcr_map[ds] = r
                    if done % 50 == 0:
                        print("   PCR %d/%d 已取到 %d" % (done, len(trade_dates), len(pcr_map)), file=sys.stderr)
            print("   期权 PCR %d/%d 天" % (len(pcr_map), len(trade_dates)), file=sys.stderr)
        except Exception as e:
            print("   ! PCR 取回失败：%s" % e, file=sys.stderr)

    print("[4/4] 写历史快照 ...")

    def pct_of(kl, i):
        if i <= 0:
            return 0.0
        prev, cur = kl[i - 1]["c"], kl[i]["c"]
        return round((cur - prev) / prev * 100, 2) if prev else 0.0

    def day_liangbi(kl, i):
        return lb_of(kl, i)

    idx_pos = {}
    for code, kl in idx_ser.items():
        idx_pos[code] = {x["d"]: i for i, x in enumerate(kl)}
    bond_pos = {x["d"]: i for i, x in enumerate(bond_ser)}

    wrote = skipped = 0
    for di, d in enumerate(trade_dates):
        if di % 50 == 0:
            print("   写文件 %d/%d" % (di, len(trade_dates)), file=sys.stderr)
        fpath = os.path.join(HIST, d + ".json")
        if os.path.exists(fpath) and not args.overwrite:
            skipped += 1
            continue
        indices = []
        for sym, code, name in IDX:
            kl = idx_ser.get(code) or []
            i = idx_pos.get(code, {}).get(d)
            if i is None:
                indices.append({"code": code, "name": name, "price": None, "pct": None,
                                "amt": None, "ma20amt": None, "liangbi": None,
                                "liangbi5": None, "ma20vol": None, "unit": "vol"})
                continue
            lb = day_liangbi(kl, i)
            indices.append({"code": code, "name": name,
                            "price": round(kl[i]["c"], 2), "pct": pct_of(kl, i),
                            "amt": None, "ma20amt": None,
                            "liangbi": lb.get("liangbi"),
                            "liangbi5": lb.get("liangbi5"),
                            "ma20vol": lb.get("ma20vol"), "unit": "vol"})
        s = stat.get(d)
        if s and s["n"] > 100:
            trin = (s["up"] / max(s["dn"], 1)) / max(s["ua"] / max(s["da"], 1e-9), 1e-9)
            breadth = {
                "total": s["n"], "up": s["up"], "down": s["dn"], "flat": s["fl"],
                "upRatio": round(s["up"] / max(s["n"], 1), 4),
                "upAmt": round(s["ua"], 1), "downAmt": round(s["da"], 1),
                "upAmtRatio": round(s["ua"] / max(s["ta"], 1e-9), 4),
                "amtAll": round(s["ta"], 1), "trin": round(trin, 3),
                "zt": s["zt"], "dt": s["dt"],
                "amtAllSrc": schema.AMTALL_SRC_EST,
            }
        else:
            breadth = None
        bond = None
        bi = bond_pos.get(d)
        if bi is not None and bi >= 20:
            bond = {"level": round(bond_ser[bi]["c"], 2),
                    "chg20": round((bond_ser[bi]["c"] / bond_ser[bi - 20]["c"] - 1) * 100, 3)}
        ys = None
        if d in cn10:
            usd = max([x for x in us10 if x <= d], default=None)
            ys = {"date": d, "cn10y": cn10[d],
                  "us10y": us10.get(usd) if usd else None, "usDate": usd}
            if ys["us10y"] is not None:
                ys["spreadBp"] = round((ys["cn10y"] - ys["us10y"]) * 100, 1)
        hs = idx_pos.get("000300", {}).get(d)
        spark = {"hs300": [], "bond": [], "cnh": [], "lb": [], "hsi": []}
        if hs is not None:
            spark["hs300"] = [round(x["c"], 2) for x in base[max(0, hs - 19):hs + 1]]
            kl3 = idx_ser.get("000300") or []
            if hs >= 20:
                spark["lb"] = [round(kl3[j]["vol"] /
                                     (sum(x["vol"] for x in kl3[j - 20:j]) / 20.0), 2)
                               for j in range(max(20, hs - 19), hs + 1)]
        if bi is not None:
            spark["bond"] = [round(x["c"], 2) for x in bond_ser[max(0, bi - 19):bi + 1]]
        if_val = None
        hs_price = None
        for it in indices:
            if it.get("code") == "000300":
                hs_price = it.get("price")
                break
        if d in if_map and isinstance(hs_price, (int, float)) and hs_price > 0:
            fut = if_map[d]
            if_val = {"last": round(fut, 2),
                      "basis": round(fut - hs_price, 2),
                      "basisPct": round((fut - hs_price) / hs_price * 100, 3)}
        # 记录骨架由主结构派生（键名、顺序、默认值均取自 schema，与 fetch 共用一份）
        rec = schema.blank_record("backfill", d)
        rec["ts"] = d + " 15:10:00"
        rec["indices"] = indices
        rec["breadth"] = breadth
        rec["if"] = if_val
        rec["bond"] = bond
        rec["yields"] = ys
        rec["pcr"] = pcr_map.get(d)
        rec["spark"] = spark
        # 新 index 结构占位：backfill 不取 omo/cnhHibor/mktErp，写 null（页面按待补处理）
        rec["omo"] = {"date": d, "net": None}
        rec["cnhHibor"] = {"date": d, "value": None}
        rec["mktErp"] = None
        rec["mktErpHist"] = []
        if TEST_MODE:
            tfile = os.path.join(DATA, "test_backfill.json")
            with open(tfile, "w", encoding="utf-8") as f:
                json.dump(rec, f, ensure_ascii=False, indent=2, separators=(",", ":"))
            print("TEST_MODE：写 %s，不写 history" % tfile, file=sys.stderr)
            return
        with open(fpath, "w", encoding="utf-8") as f:
            json.dump(rec, f, ensure_ascii=False, separators=(",", ":"))
        wrote += 1
    print("   写入 %d 个，跳过已存在 %d 个" % (wrote, skipped))

    dates = sorted({os.path.basename(f)[:-5] for f in glob.glob(os.path.join(HIST, "*.json"))
                    if len(os.path.basename(f)) == len("2000-01-01.json")}, reverse=True)
    with open(os.path.join(DATA, "index.json"), "w", encoding="utf-8") as f:
        json.dump({"latest": dates[0] if dates else None, "dates": dates,
                   "count": len(dates)}, f, ensure_ascii=False, separators=(",", ":"))
    print("   日期清单 %d 个，最新 %s" % (len(dates), dates[0] if dates else "-"))
    # 主流程末尾自动跑快的 fill_*（结构对齐 fetch_all）
    print("[5/5] 自动补快项 ...", file=sys.stderr)
    for name, fn in (("hsi", fill_hsi), ("gc", fill_gc), ("fx", fill_fx),
                     ("etf", fill_etf_share), ("gdp", fill_gdp),
                     ("stable", fill_stable_fund), ("eqpe", fill_eq_pe),
                     ("dr007", fill_dr007), ("shibor1y", fill_shibor1y),
                     ("ifnn", fill_if_near_next)):
        try:
            fn()
        except Exception as e:
            print("  ! %s: %s" % (name, e), file=sys.stderr)
    print("完成，总耗时 %.0fs" % (time.time() - t0))


if __name__ == "__main__":
    main()
