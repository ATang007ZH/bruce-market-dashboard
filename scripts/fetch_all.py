# -*- coding: utf-8 -*-
"""
布鲁斯三层行情看板 · 数据抓取

用法：python scripts/fetch_all.py
      python scripts/fetch_all.py --force-stable   # 强制重抓稳定资金季度数据
      python scripts/fetch_all.py --force           # 忽略时间门（非盘后/周末也执行并写盘）
输出：data/latest.json + data/history/<交易日>.json

稳健性设计
1. 多源降级：指数优先腾讯（最稳），东财兜底；国债指数用腾讯 ifzq 兜底。
2. 缺项不写空：某一块抓不到时沿用上一份 latest.json 的值，并打 stale 标记。
3. 只有指数一个都拿不到才 exit 1，让 Action 失败报警。
4. PE 历史分位靠 history 目录自己攒，样本 <60 时返回 null。
5. 稳定资金按季度缓存到 data/stable_fund.json，每日检查是否已生成，已生成跳过；
   --force-stable 强制重抓。
"""
import urllib.request, json, ssl, time, sys, os, glob, datetime, argparse, re
from concurrent.futures import ThreadPoolExecutor

_SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if _SCRIPT_DIR not in sys.path:
    sys.path.insert(0, _SCRIPT_DIR)

from sources import (
    ROOT, DATA, HIST, LATEST, STABLE_FILE, GDP_FILE,
    HDR, CTX, IDX, ETF_LIST,
    http_text, http_json,
    kline_sina, kline_tencent, kline_em, kline,
    stock_list,
    fetch_dr007, fetch_shibor_1y,
    fetch_yields, yields_latest, pcr_of, fetch_if_live, fetch_gc_live,
    fetch_cnh_live, fetch_hs300pe_live, fetch_eq_pe_latest, fetch_mkt_erp,
    fetch_omo, fetch_cnh_hibor,
    fetch_gdp_series, gdp_need_quarter, gdp_prev_quarter_end,
    fetch_etf_flow,
    if_near_code, if_next_code, if_contract_expiry, fetch_if_contract, if_basis_pack,
    sf_series_all, sf_series_cached, fetch_sf_quarter, sf_avail_quarter,
)

# 落盘结构（主结构 TRADE_RECORD_KEYS、spark 键序、写盘前剥除规则）统一取 schema，
# 与 backfill 引用同一份，避免键名/默认值两边漂移。
import schema


# HTTP 取数函数已迁至 sources.py：http_json / http_text


def safe(name, fn, default=None):
    t0 = time.time()
    print("  → %s ..." % name, file=sys.stderr)
    try:
        r = fn()
        print("  ✓ %s %.1fs" % (name, time.time() - t0), file=sys.stderr)
        return r
    except Exception as e:
        print("  ! %s: %s %s (%.1fs)" % (name, type(e).__name__, str(e)[:90], time.time() - t0), file=sys.stderr)
        return default




def idx_tencent():
    q = ",".join(x[0] for x in IDX)
    t = http_text("https://qt.gtimg.cn/q=" + q, "https://gu.qq.com/")
    res = []
    for line in t.split(";"):
        if '="' not in line:
            continue
        body = line.split('="')[1].strip('"\n ')
        a = body.split("~")
        if len(a) < 40:
            continue
        code = a[2]
        name = next((n for _s, c, n in IDX if c == code), None)
        if not name:
            continue
        res.append({"code": code, "name": name, "price": float(a[3]),
                    "pct": float(a[32]), "amt": round(float(a[37]) / 1e4, 1)})
    order = {c: i for i, (_s, c, _n) in enumerate(IDX)}
    res.sort(key=lambda x: order.get(x["code"], 99))
    return res or None


def idx_eastmoney():
    u = ("https://push2.eastmoney.com/api/qt/ulist.np/get?fltt=2&secids="
         + ",".join(("0." if s.startswith("sz") or s.startswith("bj") else "1.") + c
                    for s, c, _n in IDX)
         + "&fields=f2,f3,f4,f6,f12,f14")
    q = http_json(u)
    m = {x["f12"]: x for x in q["data"]["diff"]}
    res = []
    for _s, code, _n in IDX:
        x = m.get(code)
        if not x or not isinstance(x.get("f2"), (int, float)):
            continue
        res.append({"code": code, "name": x["f14"], "price": x["f2"],
                    "pct": x["f3"], "amt": round(x["f6"] / 1e8, 1)})
    return res or None


# K 线取数函数已迁至 sources.py：kline_sina / kline_tencent / kline_em


def _intraday_factor():
    now = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=8)
    if now.date().isoformat() != TD:
        return 1.0
    t = now.hour * 60 + now.minute
    if t < 570:
        return 1.0
    if t <= 690:
        m = t - 570
    elif t < 780:
        m = 120
    elif t <= 900:
        m = 120 + (t - 780)
    else:
        return 1.0
    return min(240.0 / max(m, 1), 4.0)


# 多源调度 kline_for 已由 sources.py 的 kline(sym, code, need) 取代


def liangbi_of(kl, td, factor=1.0):
    key = "amt" if kl and "amt" in kl[0] else ("vol" if kl and "vol" in kl[0] else None)
    if not key or len(kl) < 22:
        return {}
    vals = [x.get(key) or 0.0 for x in kl]
    dates = [x.get("d") for x in kl]
    i = len(kl) - 1
    if dates[i] != td and td in dates:
        i = dates.index(td)
    if i < 20:
        return {}
    b20 = sum(vals[i - 20:i]) / 20.0
    b5 = sum(vals[i - 5:i]) / 5.0
    a20 = sum(vals[i - 20:i]) / 20.0 if key == "amt" else None
    if not b20 or not b5:
        return {}
    today = vals[i] * (factor if dates[i] == td else 1.0)
    ser = [round(vals[j] / (sum(vals[j - 20:j]) / 20.0), 2)
           for j in range(max(20, i - 19), i + 1) if sum(vals[j - 20:j])]
    return {"key": key, "liangbi": round(today / b20, 2),
            "liangbi5": round(today / b5, 2),
            "ma20amt": round(a20 / 1e8, 1) if a20 else None,
            "ma20vol": round(b20 / 1e8, 2), "ser": ser}

FS = "m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23"


def page(pn):
    u = (f"https://push2.eastmoney.com/api/qt/clist/get?pn={pn}&pz=100&po=0&np=1"
         f"&fltt=2&invt=2&fid=f3&fs={FS}&fields=f2,f3,f6,f12")
    for attempt in range(3):
        try:
            d = http_json(u, tries=1, timeout=8)
            if d.get("data") and d["data"].get("diff"):
                return d["data"]
        except Exception:
            pass
        time.sleep(0.4 + 0.4 * attempt)
    return None


def calc_breadth(rows, kp, ka, amt_src):
    """按行统计市场宽度；amt_src 标记 amtAll 的来源口径（em/sina/est），就地内嵌。"""
    def f(v):
        try:
            return float(v)
        except Exception:
            return None

    up = [r for r in rows if f(r.get(kp)) is not None and f(r.get(kp)) > 0]
    dn = [r for r in rows if f(r.get(kp)) is not None and f(r.get(kp)) < 0]
    fl = [r for r in rows if f(r.get(kp)) is not None and f(r.get(kp)) == 0]
    ua = sum(f(r.get(ka)) or 0 for r in up)
    da = sum(f(r.get(ka)) or 0 for r in dn)
    allamt = sum(f(r.get(ka)) or 0 for r in rows)
    trin = (len(up) / max(len(dn), 1)) / max(ua / max(da, 1), 1e-9)
    return {
        "total": len(rows), "up": len(up), "down": len(dn), "flat": len(fl),
        "upRatio": round(len(up) / max(len(rows), 1), 4),
        "upAmt": round(ua / 1e8, 1), "downAmt": round(da / 1e8, 1),
        "upAmtRatio": round(ua / max(allamt, 1e-9), 4),
        "amtAll": round(allamt / 1e8, 1),
        "trin": round(trin, 3),
        "zt": len([r for r in rows if (f(r.get(kp)) or 0) >= 9.8]),
        "dt": len([r for r in rows if (f(r.get(kp)) or 0) <= -9.8]),
        "amtAllSrc": amt_src,
    }


def breadth_eastmoney():
    from concurrent.futures import as_completed
    t0 = time.time()
    first = page(1)
    if not first:
        return None
    total = first["total"]
    pages = (total + 99) // 100
    rows = list(first["diff"])
    got = {1}
    with ThreadPoolExecutor(max_workers=1) as ex:
        futs = {ex.submit(page, p): p for p in range(2, pages + 1)}
        try:
            for fu in as_completed(futs, timeout=90):
                p = futs[fu]
                d = fu.result()
                if d:
                    rows.extend(d["diff"])
                    got.add(p)
        except Exception:
            print("  东财分页超时，已拿到 %d/%d 页" % (len(got), pages), file=sys.stderr)
            for fu in futs:
                fu.cancel()
    if len(got) < pages * 0.95:
        print("  东财宽度只拿到 %d/%d 页" % (len(got), pages), file=sys.stderr)
        return None
    print("  东财宽度 %d 页耗时 %.1fs" % (pages, time.time() - t0), file=sys.stderr)
    return calc_breadth(rows, "f3", "f6", schema.AMTALL_SRC_EM)


def breadth_sina():
    total = int(str(http_text(
        "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
        "Market_Center.getHQNodeStockCount?node=hs_a", ref="https://finance.sina.com.cn")).strip().strip('"'))
    pages = (total + 99) // 100

    def pg(p):
        u = ("https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
             "Market_Center.getHQNodeData?page=%d&num=100&sort=symbol&asc=1"
             "&node=hs_a&symbol=&_s_r_a=page" % p)
        for i in range(4):
            try:
                s = http_text(u, ref="https://finance.sina.com.cn")
                if s.strip().startswith("["):
                    return json.loads(s)
            except Exception:
                pass
            time.sleep(0.4 + 0.6 * i)
        return None

    rows, got = [], 0
    with ThreadPoolExecutor(max_workers=5) as ex:
        for d in ex.map(pg, range(1, pages + 1)):
            if d:
                rows.extend(d)
                got += 1
    if got < pages * 0.95:
        print("  新浪宽度只拿到 %d/%d 页" % (got, pages), file=sys.stderr)
        return None
    seen, uniq = set(), []
    for r in rows:
        k = r.get("symbol") or r.get("code")
        if not k or k in seen:
            continue
        if not str(k).lower().startswith(("sh", "sz")):
            continue
        seen.add(k)
        uniq.append(r)
    return calc_breadth(uniq, "changepercent", "amount", schema.AMTALL_SRC_SINA)


def breadth_liangbi(cur_amt):
    vals = []
    for f in sorted(glob.glob(os.path.join(HIST, "*.json"))):
        d = os.path.basename(f)[:-5]
        if d >= TD:
            continue
        try:
            with open(f, encoding="utf-8") as fh:
                x = json.load(fh)
        except Exception:
            continue
        a = (x.get("breadth") or {}).get("amtAll")
        if isinstance(a, (int, float)) and a > 0:
            vals.append(a)
    vals = vals[-20:]
    if len(vals) < 10 or not isinstance(cur_amt, (int, float)) or cur_amt <= 0:
        return {}
    ma = sum(vals) / len(vals)
    return {"amtMa20": round(ma, 1),
            "liangbi": round(cur_amt / ma, 2),
            "lbn": len(vals)}


# >>> IF 近月/次月 12 个月年化曲线  (generated by patch_if_curve.py)

def attach_if_curve(out, span=250):
    """把 history 里逐日 if.near / if.next 的年化拼成曲线，写进 out["if"]["curve"]。

    曲线项为 [date, 近月年化, 次月年化, 近月−次月]；年化不可比（临近交割）时为 None，
    页面据此断开折线。近月/次月由 fetch_all 每日追写、backfill 按日回补，
    本函数只做「读 history + 追加当日」，不额外发请求。
    """
    io = out.get("if")
    if not isinstance(io, dict):
        return
    td = out.get("tradeDate")

    def _pair(d):
        n = d.get("near") if isinstance(d.get("near"), dict) else {}
        x = d.get("next") if isinstance(d.get("next"), dict) else {}
        a, b = n.get("ann"), x.get("ann")
        a = a if isinstance(a, (int, float)) else None
        b = b if isinstance(b, (int, float)) else None
        return a, b

    curve = []
    for f in sorted(glob.glob(os.path.join(HIST, "*.json")))[-400:]:
        dd = os.path.basename(f)[:-5]
        if len(dd) != 10 or dd == td:
            continue
        try:
            with open(f, encoding="utf-8") as fh:
                o = json.load(fh)
        except Exception:
            continue
        oi = o.get("if")
        if not isinstance(oi, dict):
            continue
        a, b = _pair(oi)
        if a is None and b is None:
            continue
        curve.append([dd, a, b, (round(a - b, 1) if (a is not None and b is not None) else None)])

    if td:
        a, b = _pair(io)
        if a is not None or b is not None:
            item = [td, a, b, (round(a - b, 1) if (a is not None and b is not None) else None)]
            if curve and curve[-1][0] == td:
                curve[-1] = item
            else:
                curve.append(item)
    curve = curve[-span:]
    if curve:
        io["curve"] = curve
    out["if"] = io

# <<< IF 近月/次月 12 个月年化曲线


def fetch_if():
    live = fetch_if_live()
    seg = live["raw"]
    dtxt = ""
    for i, s in enumerate(seg):
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", s.strip()):
            dtxt = s.strip() + " " + (seg[i + 1].strip() if i + 1 < len(seg) else "")
            break
    last = live["last"]
    hs = [i for i in out["indices"] if i["code"] == "000300"][0]
    spot = hs["price"]
    pack = {"open": live["open"], "high": live["high"], "low": live["low"],
            "last": last, "time": dtxt,
            "basis": round(last - spot, 2),
            "basisPct": round((last - spot) / spot * 100, 3)}
    # 近月 / 次月「真实合约」的基差年化：主连 IF0 会随持仓切换标的、与到期日易错配，
    # 故方向判定改以真实近月/次月为准；任一合约取不到都不影响上面的主值。
    td = out.get("tradeDate")
    if td:
        _nc = if_near_code(td)
        pack["near"] = if_basis_pack(_nc, spot, td)
        pack["next"] = if_basis_pack(if_next_code(_nc), spot, td)
    return pack


def fetch_cnh():
    return fetch_cnh_live()


def merge_cnh_history():
    cur = out.get("usdcnh") or {}
    if len(cur.get("hist") or []) >= 21:
        cur["hist"] = cur["hist"][-30:]
        out["usdcnh"] = cur
        return
    vals = []
    for f in sorted(glob.glob(os.path.join(HIST, "*.json"))):
        try:
            with open(f, encoding="utf-8") as fh:
                v = (json.load(fh).get("usdcnh") or {}).get("value")
            if isinstance(v, (int, float)) and v > 0:
                vals.append(v)
        except Exception:
            pass
    cur = out.get("usdcnh") or {}
    if isinstance(cur.get("value"), (int, float)) and cur["value"] > 0:
        if not vals or vals[-1] != cur["value"]:
            vals.append(cur["value"])
    if len(vals) >= 21:
        cur["chg20"] = round((vals[-1] - vals[-21]) / vals[-21] * 100, 2)
    cur["hist"] = [{"d": "", "c": x} for x in vals[-30:]]
    out["usdcnh"] = cur


def fetch_bond():
    kl = safe("bond-tx", lambda: kline_tencent("sh000012", 90), []) or []
    if not kl:
        kl = safe("bond-sina", lambda: kline_sina("sh000012", 90), []) or []
    if len(kl) < 21:
        raise RuntimeError("insufficient")
    ser = [{"d": x["d"], "c": x["c"]} for x in kl]
    chg20 = round((ser[-1]["c"] - ser[-21]["c"]) / ser[-21]["c"] * 100, 3)
    return {"level": ser[-1]["c"], "chg20": chg20, "hist": ser[-40:]}


def fetch_pe():
    return fetch_hs300pe_live()


def fetch_gc():
    res = fetch_gc_live()
    kl = safe("gc-kline", lambda: kline_sina("sh204007", 30), []) or []
    if kl:
        ser = [x["c"] for x in kl]
        if ser and abs(ser[-1] - res["value"]) > 1e-9:
            ser.append(res["value"])
        res["hist"] = [{"d": "", "c": x} for x in ser[-30:]]
    return res



def xget(url, timeout=15):
    h = dict(HDR)
    h["Referer"] = "http://www.cffex.com.cn/"
    req = urllib.request.Request(url, headers=h)
    with urllib.request.urlopen(req, timeout=timeout, context=CTX) as r:
        return r.read().decode("utf-8", "ignore")


def fetch_pcr():
    """当日 PCR；当日未发布时只回溯最近 3 个交易日（自动跳过周末），单次 6 秒超时。"""
    d = datetime.date.today()
    tried = 0
    for back in range(0, 6):
        dd = d - datetime.timedelta(days=back)
        if dd.weekday() >= 5:                     # 跳过周六/周日
            continue
        r = pcr_of(dd.isoformat())
        if r and r.get("items"):
            print("  pcr 命中 %s" % dd.isoformat(), file=sys.stderr, flush=True)
            return r
        tried += 1
        if tried >= 3:                            # 最多试 3 个交易日
            break
    print("  pcr 回溯 3 个交易日均未取到（当日数据可能尚未发布）", file=sys.stderr, flush=True)
    return None


def pe_percentile(cur):
    if not isinstance(cur, (int, float)):
        return None, 0
    vals = []
    for f in sorted(glob.glob(os.path.join(HIST, "*.json")))[-1500:]:
        try:
            with open(f, encoding="utf-8") as fh:
                v = json.load(fh).get("hs300pe")
            if isinstance(v, (int, float)) and v > 0:
                vals.append(v)
        except Exception:
            pass
    if len(vals) < 60:
        return None, len(vals)
    return round(sum(1 for v in vals if v <= cur) / len(vals) * 100, 1), len(vals)


def eq_pe_percentile(cur):
    """全 A 等权 PE 中位数的历史分位；样本 <60 返回 null（口径与 pe_percentile 一致）。"""
    if not isinstance(cur, (int, float)):
        return None, 0
    vals = []
    for f in sorted(glob.glob(os.path.join(HIST, "*.json")))[-1500:]:
        try:
            with open(f, encoding="utf-8") as fh:
                v = (json.load(fh).get("eqPe") or {}).get("median")
            if isinstance(v, (int, float)) and v > 0:
                vals.append(v)
        except Exception:
            pass
    if len(vals) < 60:
        return None, len(vals)
    return round(sum(1 for v in vals if v <= cur) / len(vals) * 100, 1), len(vals)


# ---------- 14. 恒生指数 ----------
def fetch_hsi():
    kl = safe("hsi-tx", lambda: kline_tencent("hkHSI", 90), []) or []
    if len(kl) < 21:
        raise RuntimeError("hsi insufficient")
    ser = [{"d": x["d"], "c": x["c"]} for x in kl]
    chg20 = round((ser[-1]["c"] - ser[-21]["c"]) / ser[-21]["c"] * 100, 2)
    return {"value": round(ser[-1]["c"], 2), "chg20": chg20, "hist": ser[-40:]}


# ---------- 15. 宽基 ETF 份额 ----------



ETF_SSE_CACHE = os.path.join(DATA, "etf_share_sse.json")
ETF_SZSE_CACHE = os.path.join(DATA, "etf_share_szse.json")

def _sse_share_for(date_str):
    u = ("https://query.sse.com.cn/commonQuery.do?isPagination=true"
         "&pageHelp.pageSize=10000&pageHelp.pageNo=1&pageHelp.beginPage=1"
         "&pageHelp.cacheSize=1&pageHelp.endPage=1"
         "&sqlId=COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L"
         "&STAT_DATE=" + date_str)
    h = dict(HDR); h["Referer"] = "https://www.sse.com.cn/"
    req = urllib.request.Request(u, headers=h)
    with urllib.request.urlopen(req, timeout=20, context=CTX) as r:
        j = json.loads(r.read().decode("utf-8", "ignore"))
    return j.get("result") or []


def _fetch_sse_share():
    """上交所 ETF 份额 T+1 发布，从 TD 往前试到有数据为止。
    返回 (cur, used_date)。"""
    import datetime
    d0 = datetime.date.fromisoformat(TD)
    rows = []
    used_date = None
    for back in range(0, 6):
        ds = (d0 - datetime.timedelta(days=back)).isoformat()
        try:
            rows = _sse_share_for(ds)
        except Exception:
            rows = []
        if rows:
            used_date = ds
            break
    if not rows:
        return {}, None
    want = {c for c in ETF_LIST if c.startswith("5")}
    cur = {}
    for r in rows:
        code = str(r.get("SEC_CODE") or "").strip()
        vol = r.get("TOT_VOL")
        if isinstance(vol, str):
            vol = vol.replace(",", "").strip()
        try:
            vol = float(vol)
        except Exception:
            continue
        if code in want and vol > 0:
            cur[code] = vol
    return cur, used_date


def _fetch_szse_share():
    import urllib.parse
    from io import BytesIO
    u = "https://fund.szse.cn/api/report/ShowReport"
    params = {"SHOWTYPE": "xlsx", "CATALOGID": "1000_lf", "TABKEY": "tab1",
              "random": "0.07610353191740105"}
    url = u + "?" + urllib.parse.urlencode(params)
    h = dict(HDR); h["Referer"] = "https://fund.szse.cn/marketdata/fundslist/index.html"
    req = urllib.request.Request(url, headers=h)
    with urllib.request.urlopen(req, timeout=25, context=CTX) as r:
        b = r.read()
    import pandas as pd
    df = pd.read_excel(BytesIO(b), engine="openpyxl", dtype={"基金代码": str})
    want = {c for c in ETF_LIST if c.startswith("1") or c.startswith("16")}
    cur = {}
    for _, row in df.iterrows():
        code = str(row.get("基金代码") or "").strip()
        if code not in want:
            continue
        v = row.get("当前规模(份)")
        if isinstance(v, str):
            v = v.replace(",", "")
        try:
            v = float(v)
        except Exception:
            continue
        if v > 0:
            cur[code] = v
    return cur


def _update_cache(path, cur, date_key=None):
    hist = {}
    if os.path.exists(path):
        try:
            with open(path, encoding="utf-8") as f:
                hist = json.load(f) or {}
        except Exception:
            hist = {}
    hist[date_key or TD] = cur
    keys = sorted(hist.keys())[-30:]
    hist = {k: hist[k] for k in keys}
    try:
        with open(path, "w", encoding="utf-8") as f:
            json.dump(hist, f, ensure_ascii=False, separators=(",", ":"))
    except Exception:
        pass
    return hist


def fetch_etf_share():
    cur_sse, cur_szse = {}, {}
    sse_date = None
    try:
        cur_sse, sse_date = _fetch_sse_share()
    except Exception as e:
        print("  ! SSE ETF share: %s" % e, file=sys.stderr)
    try:
        cur_szse = _fetch_szse_share()
    except Exception as e:
        print("  ! SZSE ETF share: %s" % e, file=sys.stderr)
    if not cur_sse and not cur_szse:
        raise RuntimeError("etf share empty both sse/szse")

    hist_sse = _update_cache(ETF_SSE_CACHE, cur_sse, sse_date) if cur_sse else {}
    hist_szse = _update_cache(ETF_SZSE_CACHE, cur_szse) if cur_szse else {}

    def calc_chg20(hist, cur):
        keys = sorted(hist.keys())
        if len(keys) < 21:
            return None, 0
        base = hist[keys[-21]]
        rates, weights = [], []
        for code, v in cur.items():
            if code in base and base[code] > 0:
                rates.append((v - base[code]) / base[code] * 100)
                weights.append(v)
        if not rates:
            return None, 0
        wsum = sum(weights) or 1
        return round(sum(r * w for r, w in zip(rates, weights)) / wsum, 2), len(rates)

    chg_sse, n_sse = calc_chg20(hist_sse, cur_sse) if cur_sse else (None, 0)
    chg_szse, n_szse = calc_chg20(hist_szse, cur_szse) if cur_szse else (None, 0)

    parts = []
    if chg_sse is not None and n_sse:
        parts.append((chg_sse, sum(cur_sse.values())))
    if chg_szse is not None and n_szse:
        parts.append((chg_szse, sum(cur_szse.values())))
    if parts:
        wsum = sum(w for _, w in parts) or 1
        chg20 = round(sum(c * w for c, w in parts) / wsum, 2)
    else:
        chg20 = None
    return {"chg20": chg20,
            "count": (n_sse + n_szse) if (n_sse or n_szse) else (len(cur_sse) + len(cur_szse)),
            "date": TD,
            "sse": {"n": len(cur_sse), "histDays": len(hist_sse), "chg20": chg_sse},
            "szse": {"n": len(cur_szse), "histDays": len(hist_szse), "chg20": chg_szse}}

def gdp_latest(td=None):
    """取"不晚于 td 的最近一个季度"的 GDP；td 为空时取序列最后一条。

    必须按 td 对齐：gdp.json 里可能有尚未到期的季度（如 2026-12-31），
    直接取最后一条会把未来季度值当成当日值，历史记录随即失真。
    """
    if not os.path.exists(GDP_FILE):
        return None
    try:
        with open(GDP_FILE, encoding="utf-8") as f:
            d = json.load(f)
        rows = d.get("data") or []
        if not rows:
            return None
        rows.sort(key=lambda x: x["date"])
        if not td:
            return rows[-1]
        import bisect
        keys = [x["date"] for x in rows]
        i = bisect.bisect_right(keys, td) - 1
        return rows[i] if i >= 0 else None
    except Exception:
        return None


# >>> GDP 季度触发与落盘
def _load_gdp():
    if not os.path.exists(GDP_FILE):
        return []
    try:
        with open(GDP_FILE, encoding="utf-8") as f:
            return (json.load(f).get("data")) or []
    except Exception:
        return []


def _save_gdp(rows):
    rows = sorted(rows, key=lambda x: x["date"])
    with open(GDP_FILE, "w", encoding="utf-8") as f:
        json.dump({"data": rows, "src": "eastmoney",
                   "updated": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")},
                  f, ensure_ascii=False, indent=1)


def ensure_gdp(td, rebuild=False):
    """季度触发：每进入新季度，检查"上一季度"的 GDP 是否已取到，已取到就跳过；
    未取到则抓一次东财季度序列，把缺失/未标来源的季度补录进 data/gdp.json。

    - 只认带 src 来源标记（或 manual:true）的条目为"已取到"；纯手填预测值会被
      东财真值覆盖，避免用预测值当分母。
    - 只补录"季度末日期 ≤ td"的季度，不写入未来季度。
    - --rebuild-gdp：忽略判断，用东财序列整条重建 gdp.json。
    返回 {'action','quarter','added','updated','total'}。
    """
    rows = _load_gdp()
    need = gdp_need_quarter(rows, td)

    if rebuild:
        got = fetch_gdp_series()
        if not got:
            print("  GDP 抓取为空，保留原 gdp.json", file=sys.stderr)
            return {"action": "fail", "quarter": None, "added": 0, "updated": 0,
                    "total": len(rows)}
        new = [{"date": x["date"], "quarter": x["quarter"], "gdp": x["ttm"],
                "cum": x["cum"], "q": x["q"], "ttm": x["ttm"], "yoy": x["yoy"],
                "src": "eastmoney"} for x in got if x["ttm"] is not None and x["date"] <= td]
        _save_gdp(new)
        return {"action": "rebuild", "quarter": need, "added": len(new),
                "updated": 0, "total": len(new)}

    if not need:
        return {"action": "skip", "quarter": None, "added": 0, "updated": 0,
                "total": len(rows)}

    got = fetch_gdp_series()
    if not got:
        print("  GDP 抓取为空，本次不补录（下个交易日再试）", file=sys.stderr)
        return {"action": "fail", "quarter": need, "added": 0, "updated": 0,
                "total": len(rows)}

    idx = {x["date"]: i for i, x in enumerate(rows)}
    added = updated = 0
    for x in got:
        if x["ttm"] is None or x["date"] > td:
            continue
        item = {"date": x["date"], "quarter": x["quarter"], "gdp": x["ttm"],
                "cum": x["cum"], "q": x["q"], "ttm": x["ttm"], "yoy": x["yoy"],
                "src": "eastmoney"}
        i = idx.get(x["date"])
        if i is None:
            rows.append(item)
            idx[x["date"]] = len(rows) - 1
            added += 1
        elif not (rows[i].get("src") or rows[i].get("manual")):
            rows[i] = item
            updated += 1
    if added or updated:
        _save_gdp(rows)
    return {"action": "fetch", "quarter": need, "added": added,
            "updated": updated, "total": len(rows)}
# <<< GDP 季度触发与落盘

def fetch_mktcap_gdp():
    total = int(str(http_text(
        "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
        "Market_Center.getHQNodeStockCount?node=hs_a",
        ref="https://finance.sina.com.cn")).strip().strip('"'))
    pages = (total + 99) // 100

    def pg(p):
        u = ("https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
             "Market_Center.getHQNodeData?page=%d&num=100&sort=symbol&asc=1"
             "&node=hs_a&symbol=&_s_r_a=page" % p)
        try:
            s = http_text(u, ref="https://finance.sina.com.cn")
            if s.strip().startswith("["):
                return json.loads(s)
        except Exception:
            pass
        return []

    rows = []
    with ThreadPoolExecutor(max_workers=5) as ex:
        for d in ex.map(pg, range(1, pages + 1)):
            rows.extend(d)
    total_mv_wan = sum(float(r.get("mktcap") or 0) for r in rows)
    total_mv = total_mv_wan * 1e4
    g = gdp_latest(TD)
    if not g or not g.get("gdp"):
        raise RuntimeError("gdp missing")
    gdp_yi = g["gdp"]
    ratio = round(total_mv / 1e8 / gdp_yi * 100, 2)
    return {"totalMv": round(total_mv / 1e12, 2), "gdp": gdp_yi,
            "gdpDate": g["date"], "ratio": ratio}


# ---------- 17. 稳定资金（季度缓存） ----------
def quarter_of(d):
    y, m = int(d[:4]), int(d[5:7])
    if m <= 3: return f"{y-1}-12-31"
    if m <= 6: return f"{y}-03-31"
    if m <= 9: return f"{y}-06-30"
    return f"{y}-09-30"


def stable_cached():
    if not os.path.exists(STABLE_FILE):
        return None
    try:
        with open(STABLE_FILE, encoding="utf-8") as f:
            d = json.load(f)
        return d if d.get("quarter") else None
    except Exception:
        return None

# stock_list 已迁至 sources.py

def fetch_stable_fund_quarter(quarter):
    # [patch_stable_series_source] 改为按报告期取数：一次扫描得到全部季序列，口径见 sources.sf_series_all
    return fetch_sf_quarter(quarter)


def _stable_fund_scan_sina(quarter):
    """（旧实现，保留备查）遍历全A前十大股东，汇总汇金/证金“在场”家数。"""
    syms = safe("syms", stock_list, []) or []
    print("  稳定资金：首次进入本季，将遍历 %d 只股票（并发 8，约 10-15 分钟；期间无输出属正常，"
          "急跑可加 --skip-stable）" % len(syms), file=sys.stderr, flush=True)

    def one(sym):
        code = sym[2:] if sym[:2] in ("sh", "sz") else sym
        try:
            u = ("https://vip.stock.finance.sina.com.cn/corp/go.php/vCI_StockHolder/"
                 "stockid/%s.phtml" % code)
            t = http_text(u, ref="https://finance.sina.com.cn", tries=1, timeout=8)
            if "中央汇金" in t or "中国证券金融" in t:
                return 1
        except Exception:
            pass
        return 0

    hit = 0
    done = 0
    with ThreadPoolExecutor(max_workers=8) as ex:
        for r in ex.map(one, syms):
            hit += r
            done += 1
            if done % 500 == 0:
                print("  stableFund %d/%d hit=%d" % (done, len(syms), hit), file=sys.stderr)
    return {"quarter": quarter, "hit": hit, "shares": float(hit),
            "ts": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")}


def fetch_stable_fund(force=False):
    # [patch_stable_series_source] 稳定资金：按报告期取“汇金/证金在场家数”，一次扫描得到全部季序列。
    # 闸门：只在季报法定截止日 +2 天后才扫新季，避免滞后窗口里每天重扫。
    q = sf_avail_quarter(TD)
    cached = stable_cached()
    if not force and cached and cached.get("quarter") and str(cached.get("quarter")) >= str(q or ""):
        return {k: cached.get(k) for k in ("quarter", "hit", "shares", "ts")}
    r = fetch_stable_fund_quarter(q)
    if r:
        return r
    if cached and cached.get("quarter"):
        print("  stableFund：%s 季尚未取到，沿用 %s" % (q, cached.get("quarter")),
              file=sys.stderr, flush=True)
        return {k: cached.get(k) for k in ("quarter", "hit", "shares", "ts")}
    return None


def _sf_q_num(q):
    # 'YYYY-MM-DD' 季末 -> 绝对季序号（季末月份只可能是 3/6/9/12）
    y, m = int(q[:4]), int(q[5:7])
    return y * 4 + {3: 1, 6: 2, 9: 3, 12: 4}.get(m, 0)


def _sf_q_str(n):
    y, k = (n - 1) // 4, (n - 1) % 4 + 1
    return "%d-%s" % (y, {1: "03-31", 2: "06-30", 3: "09-30", 4: "12-31"}[k])


def _sf_quarter_back(q, k):
    # q 往前 k 个季末，返回 'YYYY-MM-DD'
    return _sf_q_str(_sf_q_num(q) - k)


def _sf_quarter_hit(pq):
    # 从 history 各日记录里找指定季末的 stableFund.hit（每天只存本季单点，同季取最新那天）
    try:
        for f in sorted(glob.glob(os.path.join(HIST, "*.json")), reverse=True):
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


def _prev_quarter_hit(q):
    # 从 history 找上一季 stableFund.hit。q 形如 'YYYY-MM-DD'（季末）
    return _sf_quarter_hit(_sf_quarter_back(q, 1))


def _build_sf_hist(q, cached):
    # 稳定资金季序列（不含本季），按季升序、全量保留（供页面回看任意历史日的当季与前两季）。
    # 来源：① 单独数据文件 data/stable_fund.json 里已有的 hist；② 该文件里已过季的当季结转；
    #      ③ history 各日记录兜底补最近 3 季。数据侧只存 hit，方向由页面现算。
    seq = {}
    if isinstance(cached, dict):
        for it in (cached.get("hist") or []):
            if isinstance(it, dict) and it.get("quarter") and isinstance(it.get("hit"), (int, float)):
                seq[str(it["quarter"])] = it["hit"]
        cq = cached.get("quarter")
        if cq and str(cq) != str(q) and isinstance(cached.get("hit"), (int, float)):
            seq[str(cq)] = cached["hit"]
    for kk, vv in sf_series_cached().items():
        if isinstance(vv, (int, float)) and kk not in seq:
            seq[kk] = vv
    for k in (1, 2, 3):
        pq = _sf_quarter_back(q, k)
        if pq not in seq:
            _h = _sf_quarter_hit(pq)
            if isinstance(_h, (int, float)):
                seq[pq] = _h
    return [{"quarter": kk, "hit": seq[kk]} for kk in sorted(seq) if kk < str(q)]


# ---------- 18. 等权 PE 分位（全A PE 中位数） ----------
def fetch_eq_pe():
    try:
        r = fetch_eq_pe_latest()
        if not r.get("date"):
            r["date"] = TD
        return r
    except Exception as e:
        print("  ! akshare stock_a_ttm_lyr 失败: %s，回退新浪" % e, file=sys.stderr)
    total = int(str(http_text(
        "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
        "Market_Center.getHQNodeStockCount?node=hs_a",
        ref="https://finance.sina.com.cn")).strip().strip('"'))
    pages = (total + 99) // 100

    def pg(p):
        u = ("https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
             "Market_Center.getHQNodeData?page=%d&num=100&sort=symbol&asc=1"
             "&node=hs_a&symbol=&_s_r_a=page" % p)
        try:
            s = http_text(u, ref="https://finance.sina.com.cn")
            if s.strip().startswith("["):
                return json.loads(s)
        except Exception:
            pass
        return []

    rows = []
    with ThreadPoolExecutor(max_workers=5) as ex:
        for d in ex.map(pg, range(1, pages + 1)):
            rows.extend(d)
    pes = []
    for r in rows:
        try:
            v = float(r.get("per"))
            if 0 < v < 300:
                pes.append(v)
        except Exception:
            continue
    if len(pes) < 100:
        raise RuntimeError("eq pe insufficient")
    pes.sort()
    mid = pes[len(pes) // 2]
    return {"median": round(mid, 2), "count": len(pes), "date": TD, "peSrc": schema.EQPE_SRC_SINA}

# ---------- 模块级状态占位 ----------
# 由 main() 在运行时填充；保留占位是为了让本模块可被 import / 单独调用取数函数，
# 同时保证 import 期间不产生任何网络请求与文件写入。
PREV = {}
stale = []
FORCE_STABLE = False
FORCE_MODE = False
TEST_MODE = False
out = {}
TD = None
FACTOR = 1.0
indices = []


def main():
    global TEST_MODE, PREV, stale, FORCE_STABLE, FORCE_MODE, out, TD, FACTOR, indices
    TEST_MODE = "--test" in sys.argv
    FORCE_MODE = "--force" in sys.argv
    os.makedirs(HIST, exist_ok=True)

    # 时间门（最前）：盘后 16:00 后且工作日才继续，否则直接退出不抓数据
    import datetime as _dt
    now_cn = _dt.datetime.now(_dt.timezone.utc) + _dt.timedelta(hours=8)
    today_cn = now_cn.date().isoformat()
    is_weekday = now_cn.weekday() < 5
    is_after_close = is_weekday and now_cn.hour >= 16
    if not is_after_close and not TEST_MODE and not FORCE_MODE:
        print("时间门：now=%s weekday=%s hour=%d，非盘后（需工作日 16:00 后），直接退出"
              % (now_cn.strftime("%Y-%m-%d %H:%M"), is_weekday, now_cn.hour), file=sys.stderr)
        sys.exit(0)
    if TEST_MODE:
        print("TEST_MODE：忽略时间门，全部执行，不写正式数据", file=sys.stderr)
    elif FORCE_MODE:
        print("FORCE_MODE：忽略时间门，按最近交易日执行并写盘（当前非盘后，数据为最近一次收盘快照）", file=sys.stderr)

    # PREV：读 history 最新 + fetch_daily 最新合并（不再读 latest.json）
    PREV = {}
    try:
        hfiles = sorted(glob.glob(os.path.join(HIST, "*.json")), reverse=True)
        if hfiles:
            with open(hfiles[0], encoding="utf-8") as f:
                PREV = json.load(f)
            # 用 fetch_daily 最新的独有键覆盖/补
            fd_dir = os.path.join(DATA, "fetch_daily")
            fdfiles = sorted(glob.glob(os.path.join(fd_dir, "*.json")), reverse=True)
            if fdfiles:
                with open(fdfiles[0], encoding="utf-8") as f:
                    fd = json.load(f)
                for k in ("dr007", "shibor1y", "etfShare", "mktCapGdp", "stableFund", "eqPe", "hsi"):
                    if fd.get(k) is not None:
                        PREV[k] = fd[k]
    except Exception:
        PREV = {}

    stale = []
    FORCE_STABLE = "--force-stable" in sys.argv


    out = {}
    out["ts"] = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")


    indices = safe("indices/tencent", idx_tencent) or safe("indices/eastmoney", idx_eastmoney)

    if not indices:
        if PREV.get("indices"):
            indices = PREV["indices"]
            stale.append("indices")
            print("  指数全部失败，沿用上一份 %s" % PREV.get("tradeDate"), file=sys.stderr)
        else:
            print("指数一个都没取到且无历史可沿用，放弃写入", file=sys.stderr)
            sys.exit(1)

    kl300 = safe("kline300t", lambda: kline_tencent("sh000300", 3), []) or \
            safe("kline300s", lambda: kline_sina("sh000300", 3), [])
    out["tradeDate"] = (kl300[-1]["d"] if kl300 else
                        PREV.get("tradeDate") or datetime.date.today().isoformat())
    TD = out["tradeDate"]

    # tradeDate 必须等于今天（北京时间），否则不写盘直接退出
    if out.get("tradeDate") != today_cn and not TEST_MODE and not FORCE_MODE:
        print("时间门：tradeDate=%s != today=%s，不写盘直接退出"
              % (out.get("tradeDate"), today_cn), file=sys.stderr)
        sys.exit(0)


    FACTOR = _intraday_factor()
    for it in indices:
        sym = next((s for s, c, _n in IDX if c == it["code"]), None)
        kl, src = (kline(sym, it["code"]) if sym else ([], None))
        lb = liangbi_of(kl, TD, FACTOR)
        it["unit"] = lb.get("key")
        it["ma20amt"] = lb.get("ma20amt")
        it["liangbi"] = lb.get("liangbi")
        it["liangbi5"] = lb.get("liangbi5")
        it["ma20vol"] = lb.get("ma20vol")
        it["lbsrc"] = src
        it["hist"] = kl[-40:] if kl else []
        if lb.get("ser"):
            it["lbSer"] = lb["ser"]

    out["indices"] = indices


    br = safe("breadth/sina", breadth_sina)
    if not br:
        br = PREV.get("breadth")
        stale.append("breadth")
        print("  宽度失败，沿用上一份（可能为空）", file=sys.stderr)
    out["breadth"] = br


    if out.get("breadth"):
        amt_now = out["breadth"].get("amtAll")
        if isinstance(amt_now, (int, float)) and FACTOR != 1.0:
            out["breadth"]["amtAll"] = round(amt_now * FACTOR, 1)
        out["breadth"].update(breadth_liangbi(out["breadth"].get("amtAll")))


    out["if"] = safe("if", fetch_if) or PREV.get("if")
    if out["if"] is PREV.get("if") and out["if"]:
        stale.append("if")

    # IF 近月/次月 12 个月年化曲线（从 history 攒；不额外发请求）
    attach_if_curve(out)


    out["usdcnh"] = safe("usdcnh", fetch_cnh) or PREV.get("usdcnh")
    if out["usdcnh"] is PREV.get("usdcnh") and out["usdcnh"]:
        stale.append("usdcnh")


    merge_cnh_history()


    out["bond"] = safe("bond", fetch_bond) or PREV.get("bond")
    if out["bond"] is PREV.get("bond") and out["bond"]:
        stale.append("bond")


    out["hs300pe"] = safe("pe", fetch_pe) or PREV.get("hs300pe")


    out["gc007"] = safe("gc007", fetch_gc) or PREV.get("gc007")


    out["dr007"] = safe("dr007", fetch_dr007) or PREV.get("dr007")
    if out["dr007"] is PREV.get("dr007") and out["dr007"]:
        stale.append("dr007")

    out["shibor1y"] = safe("shibor1y", fetch_shibor_1y) or PREV.get("shibor1y")
    if out["shibor1y"] is PREV.get("shibor1y") and out["shibor1y"]:
        stale.append("shibor1y")

    out["yields"] = safe("yields", lambda: yields_latest(fetch_yields(8))) or PREV.get("yields")
    if out["yields"] is PREV.get("yields") and out["yields"]:
        stale.append("yields")


    out["pcr"] = safe("pcr", fetch_pcr) or PREV.get("pcr")

    # ---- 数据/算法解耦：PCR 只落盘原始 vol/oi；3 日趋势与单日变化改由页面现算 ----
    # （patch_pcr_front_calc.py）页面 index.html 按 history 前两个交易日算 oi3/volChg/oiChg。

    def _pcr_io(obj):
        """从 pcr 对象取 IO 的 vol/oi（兼容旧单一口径 {vol,oi}）。"""
        if not isinstance(obj, dict):
            return None
        items = obj.get("items")
        if isinstance(items, list) and items:
            for it in items:
                if isinstance(it, dict) and it.get("code") == "IO":
                    return {"vol": it.get("vol"), "oi": it.get("oi"),
                            "date": obj.get("date")}
            return {"vol": items[0].get("vol"), "oi": items[0].get("oi"),
                    "date": obj.get("date")}
        if "vol" in obj or "oi" in obj:
            return {"vol": obj.get("vol"), "oi": obj.get("oi"),
                    "date": obj.get("date")}
        return None

    # ---- pcrPrev 逻辑改 items[IO] 比较 ----
    def _io_key(obj):
        io = _pcr_io(obj)
        if not io:
            return None
        return (io.get("vol"), io.get("oi"), io.get("date"))
    if out.get("pcr") and isinstance(PREV.get("pcr"), dict):
        if _io_key(PREV["pcr"]) != _io_key(out["pcr"]):
            out["pcrPrev"] = PREV["pcr"]
    if not out.get("pcrPrev") and out.get("pcr"):
        try:
            prevs = sorted([f for f in glob.glob(os.path.join(HIST, "*.json"))
                            if os.path.basename(f)[:10] < out.get("tradeDate", "")])
            if prevs:
                with open(prevs[-1], encoding="utf-8") as fh:
                    pr = json.load(fh).get("pcr")
                if isinstance(pr, dict) and _io_key(pr) != _io_key(out["pcr"]):
                    out["pcrPrev"] = pr
        except Exception:
            pass


    pct, nsample = pe_percentile(out.get("hs300pe"))
    out["pePct"] = pct
    out["peSamples"] = nsample

    y = out.get("yields") or {}
    if isinstance(out.get("hs300pe"), (int, float)) and out["hs300pe"] > 0 \
            and isinstance(y.get("cn10y"), (int, float)):
        out["erp"] = round(100.0 / out["hs300pe"] - y["cn10y"], 3)


    out["hsi"] = safe("hsi", fetch_hsi) or PREV.get("hsi")
    if out["hsi"] is PREV.get("hsi") and out["hsi"]:
        stale.append("hsi")


    out["etfShare"] = safe("etfShare", fetch_etf_share) or PREV.get("etfShare")
    if out["etfShare"] is PREV.get("etfShare") and out["etfShare"]:
        stale.append("etfShare")

    out["etfFlow"] = safe("etfFlow", fetch_etf_flow) or PREV.get("etfFlow")
    if out["etfFlow"] is PREV.get("etfFlow") and out["etfFlow"]:
        stale.append("etfFlow")


    _gdp = ensure_gdp(TD, rebuild="--rebuild-gdp" in sys.argv)
    if _gdp.get("action") != "skip":
        print("  GDP 季度补录：%s" % _gdp, file=sys.stderr)

    out["mktCapGdp"] = safe("mktCapGdp", fetch_mktcap_gdp) or PREV.get("mktCapGdp")
    if out["mktCapGdp"] is PREV.get("mktCapGdp") and out["mktCapGdp"]:
        stale.append("mktCapGdp")


    # 稳定资金：数据 / 算法解耦
    #   · 单独数据文件 data/stable_fund.json = 本季单点 + 季序列 hist（供页面现算方向）
    #   · 当日记录只留本季单点，不写季序列、不写任何算出来的字段（chg 已去掉）
    _SF_PT = ("quarter", "hit", "shares", "ts")
    if "--skip-stable" in sys.argv:
        out["stableFund"] = PREV.get("stableFund") or out.get("stableFund")
        print("  stableFund：--skip-stable 已跳过全量遍历（沿用历史）", file=sys.stderr, flush=True)
    else:
        out["stableFund"] = safe("stableFund", lambda: fetch_stable_fund(FORCE_STABLE))
    if not isinstance(out["stableFund"], dict) or not out["stableFund"].get("quarter"):
        out["stableFund"] = PREV.get("stableFund")
        if out["stableFund"]:
            stale.append("stableFund")
    if isinstance(out["stableFund"], dict):
        _sf_hist = []
        try:
            _sf_hist = _build_sf_hist(out["stableFund"].get("quarter") or quarter_of(TD), stable_cached())
        except Exception:
            _sf_hist = []
        try:
            _payload = {k: out["stableFund"].get(k) for k in _SF_PT}
            _payload["hist"] = _sf_hist
            with open(STABLE_FILE, "w", encoding="utf-8") as f:
                json.dump(_payload, f, ensure_ascii=False, separators=(",", ":"))
        except Exception:
            pass
        out["stableFund"] = {k: out["stableFund"].get(k) for k in _SF_PT}


    out["eqPe"] = safe("eqPe", fetch_eq_pe) or PREV.get("eqPe")
    if isinstance(out["eqPe"], dict):
        if out["eqPe"].get("peSrc") != "akshare" or not isinstance(out["eqPe"].get("pct"), (int, float)):
            epct, _en = eq_pe_percentile(out["eqPe"].get("median"))
            if epct is not None:
                out["eqPe"]["pct"] = epct
                out["eqPe"].setdefault("pct10y", epct)
    if out["eqPe"] is PREV.get("eqPe") and out["eqPe"]:
        stale.append("eqPe")

    # 股债利差（全市场加权PE倒数 − 10Y，bls2 轨道用）
    try:
        yv = out.get("yields") or {}
        if isinstance(yv.get("cn10y"), (int, float)) and isinstance(out.get("eqPe"), dict) and out["eqPe"].get("median"):
            med = out["eqPe"]["median"]
            if med > 0:
                erp_val = round(100.0 / med - yv["cn10y"], 3)
                erp_hist = []
                # 从 history 攒 mktErp 历史
                for f in sorted(glob.glob(os.path.join(HIST, "*.json")))[-400:]:
                    try:
                        with open(f, encoding="utf-8") as fh:
                            e = (json.load(fh).get("mktErp") or {}).get("value")
                        if isinstance(e, (int, float)):
                            erp_hist.append(e)
                    except Exception:
                        pass
                if not erp_hist or erp_hist[-1] != erp_val:
                    erp_hist.append(erp_val)
                out["mktErp"] = {"value": erp_val, "date": out.get("tradeDate"),
                                 "erpSrc": "median_approx",
                                 "peDate": (out.get("eqPe") or {}).get("date"),
                                 "yieldDate": yv.get("date")}
                out["mktErpHist"] = erp_hist[-120:]
            else:
                out["mktErp"] = PREV.get("mktErp")
                out["mktErpHist"] = PREV.get("mktErpHist") or []
        else:
            out["mktErp"] = PREV.get("mktErp")
            out["mktErpHist"] = PREV.get("mktErpHist") or []
    except Exception as e:
        print("  ! mktErp: %s" % e, file=sys.stderr)
        out["mktErp"] = PREV.get("mktErp")
        out["mktErpHist"] = PREV.get("mktErpHist") or []

    # omo：央行公开市场操作净投放/净回笼（B 组辅助）。取得到用当日值；
    # 取不到沿用 PREV 并标 stale，绝不硬造。
    _omo = safe("omo", fetch_omo)
    if isinstance(_omo, dict) and isinstance(_omo.get("net"), (int, float)):
        out["omo"] = _omo
    else:
        out["omo"] = PREV.get("omo") or {"date": out.get("tradeDate"), "inject": None,
                                         "redeem": None, "net": None}
        # 仅当 PREV 本身带数值（确实沿用了上一日的真实值）才标 stale；
        # PREV 是占位 null 时不算"沿用"，否则页面会误显"沿用前值"。
        if isinstance((PREV.get("omo") or {}).get("net"), (int, float)):
            stale.append("omo")

    # cnhHibor：离岸人民币 1 周拆息（C 组辅助）。口径为香港银行同业拆借市场 CNH，
    # 数据本身滞后 1~2 个交易日，故其 date 可能早于 tradeDate，属正常。
    _cb = safe("cnhHibor", fetch_cnh_hibor)
    if isinstance(_cb, dict) and isinstance(_cb.get("value"), (int, float)):
        out["cnhHibor"] = _cb
    else:
        out["cnhHibor"] = PREV.get("cnhHibor") or {"date": out.get("tradeDate"),
                                                   "term": "1周", "value": None}
        if isinstance((PREV.get("cnhHibor") or {}).get("value"), (int, float)):
            stale.append("cnhHibor")


    # ---------- 19. 迷你走势 ----------
    pspark = PREV.get("spark") or {}
    out["spark"] = {
        "hs300": [x["c"] for x in (out["indices"][1].get("hist") or [])][-20:]
        if len(out["indices"]) > 1 else [],
        "bond": [x["c"] for x in ((out.get("bond") or {}).get("hist") or [])][-20:],
        "cnh": [x["c"] for x in ((out.get("usdcnh") or {}).get("hist") or [])][-20:],
        "gc": [x["c"] for x in ((out.get("gc007") or {}).get("hist") or [])][-20:],
        "lb": ([x for x in (out["indices"][1].get("lbSer") or [])][-20:]
               if len(out["indices"]) > 1 else []),
        "hsi": [x["c"] for x in ((out.get("hsi") or {}).get("hist") or [])][-20:],
    }
    for k in schema.SPARK_KEYS_FETCH:
        if not out["spark"][k]:
            out["spark"][k] = pspark.get(k) or []
    # 写盘前剥除中间字段（规则集中在 schema.INTERNAL_ONLY_FIELDS）
    schema.strip_internal(out)

    out["stale"] = stale

    if TEST_MODE:
        tfile = os.path.join(DATA, "test_output.json")
        with open(tfile, "w", encoding="utf-8") as f:
            json.dump(out, f, ensure_ascii=False, indent=2, separators=(",", ":"))
        print("TEST_MODE：已写 %s（不写 history/fetch_daily/index）" % tfile, file=sys.stderr)
        return out

    hfile = os.path.join(HIST, out["tradeDate"] + ".json")
    with open(hfile, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, separators=(",", ":"))

    # 单独保存一份 fetch 每日快照，backfill 不碰
    fetch_daily_dir = os.path.join(DATA, "fetch_daily")
    os.makedirs(fetch_daily_dir, exist_ok=True)
    fdfile = os.path.join(fetch_daily_dir, out["tradeDate"] + ".json")
    with open(fdfile, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, separators=(",", ":"))

    dates = sorted({os.path.basename(f)[:-5] for f in glob.glob(os.path.join(HIST, "*.json"))
                    if len(os.path.basename(f)) == len("2000-01-01.json")}, reverse=True)
    with open(os.path.join(DATA, "index.json"), "w", encoding="utf-8") as f:
        json.dump({"latest": out["tradeDate"], "dates": dates, "count": len(dates)},
                  f, ensure_ascii=False, separators=(",", ":"))

    print(json.dumps({k: bool(out.get(k)) for k in
                      ("hsi", "etfShare", "mktCapGdp", "stableFund", "eqPe")},
                     ensure_ascii=False))
    print(json.dumps({k: out.get(k) for k in
                      ("tradeDate", "hs300pe", "pePct", "peSamples", "erp", "yields", "stale")},
                     ensure_ascii=False))
    print("written -> %s , %s" % (hfile, fdfile), file=sys.stderr)
    return out



if __name__ == "__main__":
    main()
