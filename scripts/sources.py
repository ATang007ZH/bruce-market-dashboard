# -*- coding: utf-8 -*-
"""共享取数层（第一批）：常量 / HTTP / K 线 / 全 A 股票列表。

设计原则：
- 只负责"把数据取回来"，纯取数、不落盘、不引用"今天"等运行期全局状态；
- fetch_all.py 与 backfill.py 均从本模块 import 复用，消除两边重复定义；
- 编排语义（fetch 的 safe/out/stale、backfill 的 fill_*）留在各自脚本，不搬进这里。

fetch 与 backfill 的既有差异，通过参数保留：
- K 线成功阈值：backfill 判 >=15 根、fetch 判 >=22 根，由 kline() 的 min_len 传入；
- 多源降级顺序：backfill 为 sina→tencent，fetch 为 tx→sina→em，由 order 传入；
- 取不到时的收尾：fetch 丢弃过短结果返回 ([], None)，backfill 保留最后一源结果，
  由 keep_short 控制。
统一的口径（已核实对产物字段无影响）：
- 成交量键名统一为 "vol"（仅腾讯源在 kline_tencent 内做 vol×100）；
- 腾讯源 Referer 统一为 https://gu.qq.com/（fetch 原用东财 Referer，实测不影响取数）；
- CTX 采用"不校验证书"的宽松版本（是 backfill 原行为，也是 fetch 原 try/except 的兜底分支），
  取数端点为国内财经站点，属安全超集，不会因收紧校验而新增失败。
"""
import os
import re
import sys
import urllib.request, json, ssl, time
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(ROOT, "data")
HIST = os.path.join(DATA, "history")
LATEST = os.path.join(DATA, "latest.json")
STABLE_FILE = os.path.join(DATA, "stable_fund.json")
GDP_FILE = os.path.join(DATA, "gdp.json")

HDR = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/120.0 Safari/537.36",
}

SINA_REF = "https://finance.sina.com.cn"
TENCENT_REF = "https://gu.qq.com/"
EM_REF = "https://quote.eastmoney.com/"
CHINAMONEY_REF = "https://www.chinamoney.com.cn/chinese/bkfrr/"

try:
    CTX = ssl.create_default_context()
except Exception:
    CTX = ssl._create_unverified_context()
CTX.check_hostname = False
CTX.verify_mode = ssl.CERT_NONE

IDX = [("sh000001", "000001", "上证指数"), ("sh000300", "000300", "沪深300"),
       ("sh000852", "000852", "中证1000"), ("sz399006", "399006", "创业板指"),
       ("sh000688", "000688", "科创50"), ("sh000016", "000016", "上证50"),
       ("bj899050", "899050", "北证50")]

ETF_LIST = ["510300", "510500", "510050", "159915", "512100", "588000", "159949",
            "510880", "512880", "159901", "510180", "159845", "512500", "588080",
            "159922", "512040", "515180", "563300", "159633"]


def http_text(url, ref=None, tries=3, timeout=20, enc=None):
    """取文本。ref=None 时沿用 fetch 侧 sget 的历史默认（新浪）。

    enc 指定则按该编码 decode(ignore)；不指定则先 gbk 再 utf-8，
    再退化为 utf-8(ignore)——与 fetch 侧 sget 行为一致。
    """
    if ref is None:
        ref = SINA_REF
    h = dict(HDR)
    h["Referer"] = ref
    last = None
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers=h)
            with urllib.request.urlopen(req, timeout=timeout, context=CTX) as r:
                b = r.read()
            if enc:
                return b.decode(enc, "ignore")
            for e in ("gbk", "utf-8"):
                try:
                    return b.decode(e)
                except Exception:
                    pass
            return b.decode("utf-8", "ignore")
        except Exception as e:
            last = e
            time.sleep(1.0 + i * 1.2)
    raise last


def http_json(url, ref=None, tries=4, timeout=20):
    """取 JSON。ref=None 时沿用 fetch 侧 jget 的历史默认（东财）。"""
    if ref is None:
        ref = EM_REF
    h = dict(HDR)
    h["Referer"] = ref
    last = None
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers=h)
            with urllib.request.urlopen(req, timeout=timeout, context=CTX) as r:
                b = r.read()
            for e in ("utf-8", "gbk"):
                try:
                    return json.loads(b.decode(e))
                except Exception:
                    pass
            return json.loads(b.decode("utf-8", "ignore"))
        except Exception as e:
            last = e
            time.sleep(1.2 + i * 1.8)
    raise last


# ---------- DR007 / SHIBOR 1Y（bls1 环境层 B 组） ----------
def dr007_series():
    """FDR007 全量序列 [(date, value), ...] 升序。"""
    u = "https://www.chinamoney.com.cn/r/cms/www/chinamoney/data/currency/fdr-chrt.csv"
    t = http_text(u, ref=CHINAMONEY_REF, tries=3, timeout=15)
    rows = []
    for line in t.splitlines():
        p = line.split(",")
        if len(p) == 9 and p[0] and p[7]:
            try:
                rows.append((p[0].strip(), float(p[7])))
            except ValueError:
                pass
    if not rows:
        raise RuntimeError("FDR007 empty")
    rows.sort(key=lambda x: x[0])
    return rows


def fetch_dr007():
    """最新 DR007：{value, date, chg20, hist}。"""
    rows = dr007_series()
    last_date, last_val = rows[-1]
    chg20 = None
    if len(rows) >= 21:
        base = rows[-21][1]
        if base:
            chg20 = round((last_val - base) / base * 100, 3)
    return {"value": last_val, "date": last_date, "chg20": chg20,
            "hist": [v for _, v in rows[-20:]]}



def shibor1y_series(days=30):
    """SHIBOR 1Y 序列 {date: value}（30 天窗口）。"""
    import urllib.request, urllib.parse
    u = "https://www.chinamoney.com.cn/ags/ms/cm-u-bk-shibor/ShiborHis"
    h = dict(HDR); h["Referer"] = CHINAMONEY_REF
    h["Content-Type"] = "application/x-www-form-urlencoded"
    end = time.strftime("%Y-%m-%d")
    start = time.strftime("%Y-%m-%d", time.localtime(time.time() - days * 86400))
    body = urllib.parse.urlencode({"lang": "cn", "startDate": start, "endDate": end}).encode()
    req = urllib.request.Request(u, data=body, headers=h)
    with urllib.request.urlopen(req, timeout=15, context=CTX) as r:
        j = json.loads(r.read().decode("utf-8", "ignore"))
    recs = j.get("records") or []
    if not recs:
        raise RuntimeError("shibor empty")
    m = {}
    for x in recs:
        d = x.get("showDateCN"); v = x.get("1Y")
        if d and v is not None:
            try:
                m[d[:10]] = float(v)
            except Exception:
                pass
    return m


def fetch_shibor_1y():
    """最新 SHIBOR 1Y：{value, date, hist}。"""
    m = shibor1y_series(30)
    keys = sorted(m)
    if not keys:
        raise RuntimeError("shibor empty")
    return {"value": m[keys[-1]], "date": keys[-1],
            "hist": [m[k] for k in keys[-20:]]}



def kline_sina(symbol, n, ref=SINA_REF):
    """新浪日 K，返回 [{d,o,c,h,l,vol}]。"""
    u = ("https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/"
         "CN_MarketData.getKLineData?symbol=%s&scale=240&ma=no&datalen=%d"
         % (symbol, n))
    t = http_text(u, ref, enc="utf-8")
    arr = json.loads(t) if t.strip().startswith("[") else []
    out = []
    for x in arr:
        try:
            out.append({"d": x["day"], "o": float(x["open"]), "c": float(x["close"]),
                        "h": float(x["high"]), "l": float(x["low"]),
                        "vol": float(x.get("volume") or 0)})
        except Exception:
            continue
    return out


def kline_tencent(symbol, n, ref=TENCENT_REF):
    """腾讯日 K，返回 [{d,o,c,h,l,vol}]，成交量在此处统一 ×100。"""
    u = ("https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param=%s,day,,,%d,"
         % (symbol, n))
    j = http_json(u, ref)
    node = (j.get("data") or {}).get(symbol) or {}
    arr = node.get("day") or node.get("qfqday") or []
    out = []
    for r in arr:
        try:
            out.append({"d": r[0], "o": float(r[1]), "c": float(r[2]),
                        "h": float(r[3]), "l": float(r[4]),
                        "vol": (float(r[5]) if len(r) > 5 and r[5] not in ("", None) else 0.0) * 100})
        except Exception:
            continue
    return out


def kline_em(secid, n, ref=EM_REF, tries=1, timeout=4):
    """东财日 K，返回 [{d,c,amt}]（amt 为成交额）。"""
    u = ("https://push2his.eastmoney.com/api/qt/stock/kline/get?secid=%s"
         "&fields1=f1,f2,f3&fields2=f51,f53,f57&klt=101&fqt=1&lmt=%d&end=20500101" % (secid, n))
    d = http_json(u, ref, tries=tries, timeout=timeout)
    ks = d["data"]["klines"] if d.get("data") else []
    return [{"d": p[0], "c": float(p[1]), "amt": float(p[2])}
            for p in (k.split(",") for k in ks)]


def _em_secid(code):
    return ("0." if code in ("399006", "899050") else "1.") + code


_KLINE_SRC = {
    "tx": lambda sym, code, n: kline_tencent(sym, n),
    "tencent": lambda sym, code, n: kline_tencent(sym, n),
    "sina": lambda sym, code, n: kline_sina(sym, n),
    "em": lambda sym, code, n: kline_em(_em_secid(code), n),
}


def kline(sym, code, need=60, order=("tx", "sina", "em"), min_len=22, keep_short=False):
    """多源 K 线调度器，返回 (kl, src)。

    - 依次尝试 order 中的源，取到 >= min_len 根即返回该源；
    - 都不达标时：keep_short=False 返回 ([], None)（fetch 语义）；
      keep_short=True 返回最后一源的结果（backfill 语义）。
    """
    last_kl, last_src = [], None
    for nm in order:
        fn = _KLINE_SRC.get(nm)
        if not fn:
            continue
        try:
            kl = fn(sym, code, need) or []
        except Exception:
            kl = []
        last_kl, last_src = kl, nm
        if len(kl) >= min_len:
            return kl, nm
    if keep_short:
        return last_kl, last_src
    return [], None


def stock_list():
    """沪深全 A 代码列表（sh/sz 前缀）。"""
    total = int(str(http_text(
        "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
        "Market_Center.getHQNodeStockCount?node=hs_a", SINA_REF)).strip().strip('"'))
    pages = (total + 99) // 100

    def pg(p):
        u = ("https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
             "Market_Center.getHQNodeData?page=%d&num=100&sort=symbol&asc=1"
             "&node=hs_a&symbol=&_s_r_a=page" % p)
        try:
            s = http_text(u, SINA_REF, enc="gbk")
            if s.strip().startswith("["):
                return json.loads(s)
        except Exception:
            pass
        return []

    rows = []
    with ThreadPoolExecutor(max_workers=5) as ex:
        for d in ex.map(pg, range(1, pages + 1)):
            rows.extend(d)
    seen, out = set(), []
    for r in rows:
        k = str(r.get("symbol") or r.get("code") or "")
        if not k.lower().startswith(("sh", "sz")) or k in seen:
            continue
        seen.add(k)
        out.append(k)
    return out


# ---------- 业务取数（fetch/backfill 共用） ----------

def fetch_yields(n=8):
    """中美国债收益率，东财 datacenter。n=8 fetch 最新，n=600 backfill 历史。"""
    u = ("https://datacenter-web.eastmoney.com/api/data/v1/get?columns=ALL"
         "&pageSize=%d&sortColumns=SOLAR_DATE&sortTypes=-1"
         "&reportName=RPTA_WEB_TREASURYYIELD" % n)
    h = dict(HDR); h["Referer"] = "https://data.eastmoney.com/"
    req = urllib.request.Request(u, headers=h)
    with urllib.request.urlopen(req, timeout=25, context=CTX) as r:
        j = json.loads(r.read().decode("utf-8", "ignore"))
    return ((j.get("result") or {}).get("data")) or []


def yields_latest(rows=None):
    """从收益率 rows 取最新中美国债。fetch 用。"""
    rows = rows if rows is not None else fetch_yields(8)
    cn = us = None; cn_date = us_date = None
    for r in rows:
        if cn is None and isinstance(r.get("EMM00166466"), (int, float)):
            cn, cn_date = r["EMM00166466"], r["SOLAR_DATE"][:10]
        if us is None and isinstance(r.get("EMG00001310"), (int, float)):
            us, us_date = r["EMG00001310"], r["SOLAR_DATE"][:10]
        if cn is not None and us is not None:
            break
    res = {"date": cn_date, "cn10y": cn, "us10y": us, "usDate": us_date}
    if isinstance(cn, (int, float)) and isinstance(us, (int, float)):
        res["spreadBp"] = round((cn - us) * 100, 1)
    return res


def yields_map(rows):
    """收益率 rows 转 {date: cn10y} / {date: us10y}。backfill 用。"""
    cn, us = {}, {}
    for x in rows:
        d = str(x.get("SOLAR_DATE") or "")[:10]
        if not d:
            continue
        if isinstance(x.get("EMM00166466"), (int, float)):
            cn[d] = float(x["EMM00166466"])
        if isinstance(x.get("EMG00001310"), (int, float)):
            us[d] = float(x["EMG00001310"])
    return cn, us


def pcr_of(ds):
    """中金所股指期权 PCR，按品种 HO/IO/MO 拆 items（不混算）。
    返回 {date, items:[{code,name,vol,oi,callVol,putVol}]}。
    """
    y, m, d = ds.split("-")
    u = "http://www.cffex.com.cn/sj/hqsj/rtj/%s%s/%s/index.xml" % (y, m, d)
    h = dict(HDR); h["Referer"] = "http://www.cffex.com.cn/"
    try:
        req = urllib.request.Request(u, headers=h)
        with urllib.request.urlopen(req, timeout=12, context=CTX) as r:
            t = r.read().decode("utf-8", "ignore")
    except Exception as e:
        print("  pcr_of %s 请求失败：%s" % (ds, type(e).__name__), file=sys.stderr, flush=True)
        return None
    if "<dailydata" not in t:
        return None
    ids = re.findall(r"<instrumentid>([^<]+)</instrumentid>", t)
    vols = re.findall(r"<volume>([^<]+)</volume>", t)
    ois = re.findall(r"<openinterest>([^<]+)</openinterest>", t)
    if not ids or len(ids) != len(vols) or len(ids) != len(ois):
        return None
    # 按品种聚合：HO 上证50 / IO 沪深300 / MO 中证1000
    agg = {}
    for i, v, o in zip(ids, vols, ois):
        p = i.split("-")[0][:2]  # 品种码：去掉合约年月（HO2612/HO2701 -> HO）
        if not p.startswith(("HO", "IO", "MO")):
            continue
        try:
            v = float(v); o = float(o)
        except Exception:
            continue
        a = agg.setdefault(p, {"cv": 0.0, "pv": 0.0, "co": 0.0, "po": 0.0})
        if "-C-" in i:
            a["cv"] += v; a["co"] += o
        elif "-P-" in i:
            a["pv"] += v; a["po"] += o
    names = {"HO": "上证50", "IO": "沪深300", "MO": "中证1000"}
    items = []
    for p in ("HO", "IO", "MO"):
        a = agg.get(p)
        if not a or a["cv"] <= 0:
            continue
        items.append({"code": p, "name": names[p],
                      "vol": round(a["pv"] / a["cv"], 3),
                      "oi": round(a["po"] / a["co"], 3) if a["co"] else None,
                      "callVol": int(a["cv"]), "putVol": int(a["pv"])})
    if not items:
        return None
    return {"date": ds, "items": items}



# >>> IF 合约（近月/次月）基差年化  (generated by patch_if_curve.py)

def _third_friday(y, m):
    """某年某月第三个周五（IF 交割日），返回 YYYY-MM-DD。"""
    import datetime
    d = datetime.date(y, m, 15)
    while d.weekday() != 4:          # 4 = Friday；15~21 号里的第一个周五即为第三个周五
        d += datetime.timedelta(days=1)
    return d.isoformat()


def if_near_code(d):
    """交易日对应的「近月」合约代码（4 位 yymm）：当月未交割取当月，已交割取下月。"""
    y, m = int(d[:4]), int(d[5:7])
    if d > _third_friday(y, m):
        m += 1
        if m > 12:
            m, y = 1, y + 1
    return "%02d%02d" % (y % 100, m)


def if_next_code(code):
    """给定合约代码的下一个自然月合约（IF 的「次月」；IF 挂牌必含下月）。"""
    y, m = 2000 + int(code[:2]), int(code[2:])
    m += 1
    if m > 12:
        m, y = 1, y + 1
    return "%02d%02d" % (y % 100, m)


def if_contract_expiry(code):
    """IF 合约到期日 = 合约月份的第三个周五。"""
    return _third_friday(2000 + int(code[:2]), int(code[2:]))


def fetch_if_contract(code):
    """指定 IF 合约的实时行情（新浪 hq nf_IFyymm）。code 传 "0" 为主连。取不到返回 None。"""
    t = http_text("https://hq.sinajs.cn/list=nf_IF" + str(code))
    if '"' not in t:
        return None
    v = t.split('"')[1]
    if not v.strip():
        return None
    seg = v.split(",")
    try:
        last = float(seg[3])
    except Exception:
        return None
    return {"code": str(code), "open": float(seg[0]), "high": float(seg[1]),
            "low": float(seg[2]), "last": last}


def if_basis_pack(code, spot, trade_date):
    """单个 IF 合约的基差率与年化基差率（相对现货指数）。

    basisPct =（期货 − 现货）/ 现货 × 100，贴水为负；ann = basisPct × 365 ÷ 距交割自然日数。
    距交割 ≤ 5 天时年化不可比：ann 置 None 且 comparable=False。
    返回 {'code','last','basisPct','exp','dte','ann','comparable'}；行情取不到返回 None。
    """
    import datetime
    q = fetch_if_contract(code)
    if not q or not spot:
        return None
    exp = if_contract_expiry(code)
    try:
        dte = (datetime.date.fromisoformat(exp) - datetime.date.fromisoformat(trade_date)).days
    except Exception:
        dte = None
    bp = round((q["last"] - spot) / spot * 100, 3)
    if not dte or dte <= 5:
        ann, comparable = None, False
    else:
        ann, comparable = round(bp * 365 / dte, 1), True
    return {"code": code, "last": q["last"], "basisPct": bp, "exp": exp,
            "dte": dte, "ann": ann, "comparable": comparable}


def kline_if_contract(code, n=900):
    """指定 IF 合约（4 位 yymm）的日线，返回 [{'d','c'}] 按日期升序；取不到返回 []。

    走新浪 InnerFuturesNewService.getDailyKLine，与主连 IF0 同一条链路。
    注意：合约日线只覆盖该合约挂牌期（如 IF2607 只有 2026-05-18 起），
    更早的日期取不到属正常，回补时该日 near/next 写 None。
    """
    sym = "IF" + str(code)
    u = ("https://stock2.finance.sina.com.cn/futures/api/jsonp.php/var%20_" + sym +
         "=/InnerFuturesNewService.getDailyKLine?symbol=" + sym)
    for enc in ("gbk", "utf-8"):
        try:
            t = http_text(u, ref=SINA_REF, enc=enc, tries=1, timeout=20)
            m = re.search(r"var\s+_" + re.escape(sym) + r"=\((.*)\);?\s*$", t, re.S)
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
                out.sort(key=lambda x: x["d"])
                return out[-n:] if n else out
        except Exception:
            continue
    return []

# <<< IF 合约（近月/次月）基差年化


def fetch_if_live():
    """IF 主连实时（新浪 hq），返回 dict。"""
    t = http_text("https://hq.sinajs.cn/list=nf_IF0")
    seg = t.split('"')[1].split(",")
    return {"open": float(seg[0]), "high": float(seg[1]), "low": float(seg[2]),
            "last": float(seg[3]), "raw": seg}


def fetch_if_daily(n=800):
    """IF 主连日线（新浪 InnerFutures），backfill 用。失败东财兜底。"""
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
    # 东财兜底
    for secid in ("8.IF0", "1.IF0"):
        try:
            u2 = ("https://push2his.eastmoney.com/api/qt/stock/kline/get?secid=%s"
                  "&fields1=f1&fields2=f51,f53&klt=101&fqt=1&lmt=%d&end=20500101" % (secid, n))
            j = json.loads(http_text(u2, ref="https://quote.eastmoney.com/", enc="utf-8"))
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


def fetch_gc_live():
    """GC007 实时（新浪 sh204007）。"""
    t = http_text("https://hq.sinajs.cn/list=sh204007")
    seg = t.split('"')[1].split(",")
    return {"value": float(seg[1]), "time": seg[-3] + " " + seg[-2]}


def fetch_gc_daily(n=600):
    """GC007 日线（新浪 sh204007）。"""
    return [{"d": x["d"], "c": x["c"]} for x in kline_sina("sh204007", n)]


def fetch_cnh_live():
    """USDCNH 实时/日 K（新浪 forex jsonp → 东财 → 新浪实时）。"""
    try:
        u = ("https://vip.stock.finance.sina.com.cn/forex/api/jsonp.php/"
             "var%20_fx_susdcnh=/NewForexService.getDayKLine?symbol=fx_susdcnh")
        t = http_text(u, ref="https://finance.sina.com.cn")
        body = t.split('("', 1)[1].split('")', 1)[0]
        ser = []
        for x in body.split("|"):
            p = x.split(",")
            if len(p) > 2 and p[0]:
                try:
                    ser.append({"d": p[0], "c": float(p[2])})
                except Exception:
                    pass
        if len(ser) >= 2:
            res = {"value": round(ser[-1]["c"], 4), "hist": ser[-30:]}
            if len(ser) >= 21:
                a, b = ser[-21]["c"], ser[-1]["c"]
                res["chg20"] = round((b - a) / a * 100, 2)
            return res
    except Exception:
        pass
    try:
        kl = http_json("https://push2his.eastmoney.com/api/qt/stock/kline/get?secid=133.USDCNH"
                  "&fields1=f1&fields2=f51,f53&klt=101&fqt=1&lmt=30&end=20500101")
        ks = [k.split(",") for k in kl["data"]["klines"]]
        ser = [{"d": k[0], "c": float(k[1])} for k in ks]
        res = {"value": ser[-1]["c"], "hist": ser}
        if len(ser) >= 21:
            a, b = ser[-21]["c"], ser[-1]["c"]
            res["chg20"] = round((b - a) / a * 100, 2)
        return res
    except Exception:
        pass
    t = http_text("https://hq.sinajs.cn/list=fx_susdcnh")
    seg = t.split('"')[1].split(",")
    return {"value": round(float(seg[8]), 4)}


def fetch_cnh_map():
    """USDCNH 日 K 字典 {date: value}，backfill fill_fx 用。"""
    u = ("https://vip.stock.finance.sina.com.cn/forex/api/jsonp.php/"
         "var%20_fx_susdcnh=/NewForexService.getDayKLine?symbol=fx_susdcnh")
    t = http_text(u, ref="https://finance.sina.com.cn", enc="gbk")
    body = t.split('("', 1)[1].split('")', 1)[0]
    out = {}
    for x in body.split("|"):
        p = x.split(",")
        if len(p) > 2 and p[0]:
            try:
                out[p[0]] = float(p[2])
            except Exception:
                pass
    return out


def fetch_hs300pe_live():
    """沪深300 PE 实时（腾讯 sh000300 seg[39]）。"""
    t = http_text("https://qt.gtimg.cn/q=sh000300", "https://gu.qq.com/")
    seg = t.split('"')[1].split("~")
    if len(seg) > 39 and seg[39]:
        return float(seg[39])
    raise RuntimeError("no pe")


def fetch_hs300pe_hist():
    """沪深300 PE 历史（AKShare stock_index_pe_lg），返回 {date: pe}。"""
    import akshare as ak
    df = ak.stock_index_pe_lg(symbol="沪深300")
    out = {}
    for _, r in df.iterrows():
        d = str(r.get("日期"))[:10]
        v = r.get("滚动市盈率")
        if d and v is not None:
            try:
                out[d] = float(v)
            except Exception:
                pass
    return out


def fetch_mkt_erp():
    """全市场加权 PE 倒数 − 10Y 国债收益率（股债利差，bls2 轨道用）。
    用 AKShare stock_a_ttm_lyr() 的加权 PE 或全A PE 中位数倒数近似；
    返回 {value, date, hist:[...]}（hist 用 history 里的 mktErp 攒）。
    """
    import akshare as ak
    df = ak.stock_a_ttm_lyr()
    if df is None or len(df) == 0:
        raise RuntimeError("akshare empty")
    last = df.iloc[-1]
    med = last.get("middlePETTM")
    d = str(last.get("date"))[:10] if last.get("date") is not None else None
    if med is None or float(med) <= 0:
        raise RuntimeError("no pe")
    return {"pe": float(med), "date": d}


def fetch_eq_pe_latest():
    """全A等权 PE 中位数 + 近10年分位（pct10y）+ 近5年分位（pct5y，用历史序列自算）。"""
    import akshare as ak
    df = ak.stock_a_ttm_lyr()
    if df is None or len(df) == 0:
        raise RuntimeError("akshare empty")
    last = df.iloc[-1]
    med = last.get("middlePETTM")
    pct10 = last.get("quantileInRecent10YearsMiddlePeTtm")
    d = str(last.get("date"))[:10] if last.get("date") is not None else None
    if med is None:
        raise RuntimeError("no median")
    out = {"median": round(float(med), 2), "count": int(len(df)), "peSrc": "akshare"}
    if d:
        out["date"] = d
    if pct10 is not None:
        try:
            out["pct10y"] = round(float(pct10), 1)
            out["pct"] = out["pct10y"]  # 兼容旧字段
        except Exception:
            pass
    # 近5年分位：用 df 的 date 过滤最近 5 年，自算
    try:
        med_cur = float(med)
        df5 = df.copy()
        df5["date"] = df5["date"].astype(str).str[:10]
        import datetime as _dt
        d0 = _dt.date.today() - _dt.timedelta(days=5 * 365)
        vals5 = []
        for _, row in df5.iterrows():
            ds = str(row.get("date"))[:10]
            if ds < d0.isoformat():
                continue
            v = row.get("middlePETTM")
            if v is not None:
                try:
                    vals5.append(float(v))
                except Exception:
                    pass
        if len(vals5) >= 60:
            vals5.sort()
            out["pct5y"] = round(sum(1 for v in vals5 if v <= med_cur) / len(vals5) * 100, 1)
        else:
            out["pct5y"] = None
    except Exception:
        out["pct5y"] = None
    return out



def fetch_eq_pe_hist_map():
    """全A等权 PE 历史序列 {date: {median,pct10y,pct,date,peSrc}}，backfill 用。"""
    import akshare as ak
    df = ak.stock_a_ttm_lyr()
    out = {}
    if df is None or len(df) == 0:
        return out
    for _, row in df.iterrows():
        d = str(row.get("date"))[:10]
        med = row.get("middlePETTM")
        pct = row.get("quantileInRecent10YearsMiddlePeTtm")
        if d and med is not None:
            try:
                p10 = round(float(pct), 1) if pct is not None else None
                out[d] = {"median": round(float(med), 2),
                          "pct10y": p10, "pct": p10,
                          "date": d, "peSrc": "akshare"}
            except Exception:
                pass
    return out



# >>> OMO / CNH HIBOR 取数  (generated by patch_omo_cnh_hibor.py)

PBC_BASE = "https://www.pbc.gov.cn"
OMO_NOTICE_SEC = "/zhengcehuobisi/125207/125213/125431/125475"   # 公开市场业务交易公告（每日逆回购）
OMO_BID_SEC = "/zhengcehuobisi/125207/125213/125431/5492845"     # 公开市场逆回购招标公告（买断式/7天/14天）
OMO_TERM_DAYS = {"隔夜": 1, "7天": 7, "14天": 14, "21天": 21, "28天": 28,
                 "1个月": 30, "3个月": 91, "6个月": 182, "1年": 365}


def _pbc_plain(sec, aid):
    """读取央行公告正文并压成纯文本。"""
    import html as _html
    u = "%s%s/%s/index.html" % (PBC_BASE, sec, aid)
    t = http_text(u, ref=PBC_BASE + "/", tries=2, timeout=20, enc="utf-8")
    t = re.sub(r"(?is)<script.*?</script>|<style.*?</style>", " ", t)
    t = re.sub(r"(?s)<[^>]+>", " ", t)
    return re.sub(r"\s+", " ", _html.unescape(t))


def _pbc_ids(sec, n=20):
    """某栏目下最近 n 条公告的 id（按页面顺序，新→旧）。"""
    t = http_text("%s%s/index.html" % (PBC_BASE, sec), ref=PBC_BASE + "/",
                  tries=2, timeout=20, enc="utf-8")
    out, seen = [], set()
    for i in re.findall(r'href=["\'][^"\']*%s/(\d+)/index\.html' % sec, t):
        if i not in seen:
            seen.add(i)
            out.append(i)
    return out[:n]


def _omo_parse(txt):
    """解析公告正文 → {'date': 操作日, 'ops': [{kind, amount, term, termDays, mature}]}。金额单位亿元。"""
    d = re.search(r"(\d{4})年(\d{1,2})月(\d{1,2})日", txt)
    if not d:
        return None
    date = "%s-%02d-%02d" % (d.group(1), int(d.group(2)), int(d.group(3)))
    ops = []
    for m in re.finditer(r"开展(?:了)?\s*([0-9][0-9,\.]*)\s*亿元\s*"
                         r"([\u4e00-\u9fa5\d、]{0,16}?)(?:操作|招标)([^。]{0,140})", txt):
        kind, tail = m.group(2), m.group(3)
        td = tname = None
        tm = re.search(r"期限为\s*([^，。（(]{1,16})[（(](\d+)\s*天[)）]", tail)
        if tm:
            tname, td = tm.group(1), int(tm.group(2))
        else:
            for k, v in OMO_TERM_DAYS.items():
                if k in kind:
                    tname, td = k, v
                    break
        mm = re.search(r"到期日为\s*(\d{4})年(\d{1,2})月(\d{1,2})日", tail)
        mature = ("%s-%02d-%02d" % (mm.group(1), int(mm.group(2)), int(mm.group(3)))) if mm else None
        ops.append({"kind": kind, "amount": float(m.group(1).replace(",", "")),
                    "term": tname, "termDays": td, "mature": mature})
    return {"date": date, "ops": ops} if ops else None


def _omo_mature(op_date, term_days, given):
    """回购到期日：公告明示则用明示值，否则 操作日+期限天数 顺延至工作日。"""
    import datetime
    if given:
        return given
    if not term_days:
        return None
    m = datetime.date(*[int(x) for x in op_date.split("-")]) + datetime.timedelta(days=term_days)
    while m.weekday() >= 5:
        m += datetime.timedelta(days=1)
    return m.isoformat()


def _omo_one(sec, aid):
    try:
        p = _omo_parse(_pbc_plain(sec, aid))
    except Exception:
        return None
    if not p:
        return None
    for o in p["ops"]:
        o["date"] = p["date"]
        o["mature"] = _omo_mature(p["date"], o["termDays"], o["mature"])
    return [p["date"], p["ops"]]


def fetch_omo(notice_n=20, bid_n=40):
    """央行公开市场操作当日投放 / 到期 / 净投放（单位：亿元）。

    口径：只统计"公开市场操作"里的回购类——每日逆回购（交易公告）+ 买断式逆回购与
    7/14 天逆回购（招标公告）。净投放 = 当日投放 − 当日到期；到期按"到期日 == 当日"归集，
    隔夜/7天/14天按 操作日+天数 顺延工作日，买断式按公告明示到期日。
    不包含 MLF / 国债买卖 / 国库现金定存（那三项在月度"各项工具操作情况"里披露）。
    返回 {'date','inject','redeem','net','ops','src'}；取不到返回 None。
    """
    tasks = [(OMO_NOTICE_SEC, i) for i in _pbc_ids(OMO_NOTICE_SEC, notice_n)]
    tasks += [(OMO_BID_SEC, i) for i in _pbc_ids(OMO_BID_SEC, bid_n)]
    if not tasks:
        return None
    got = []
    with ThreadPoolExecutor(max_workers=8) as ex:
        for r in ex.map(lambda a: _omo_one(*a), tasks):
            if r:
                got.append(r)
    if not got:
        return None
    notice_dates = [d for d, ops in got if any(o["kind"].endswith("逆回购") and
                                               o["termDays"] == 1 for o in ops)]
    T = max(notice_dates) if notice_dates else max(d for d, _ in got)
    inj = red = 0.0
    today_ops = []
    for d, ops in got:
        for o in ops:
            if d == T:
                inj += o["amount"]
                today_ops.append(o)
            if o["mature"] and o["mature"] == T:
                red += o["amount"]
    inj, red = round(inj, 2), round(red, 2)
    return {"date": T, "inject": inj, "redeem": red, "net": round(inj - red, 2),
            "ops": sorted(today_ops, key=lambda x: -(x["amount"] or 0)), "src": "pbc"}


_CNH_IND = {"隔夜": "001", "1周": "101", "2周": "102", "1月": "201",
            "2月": "202", "3月": "203", "6月": "206", "1年": "301"}


def fetch_cnh_hibor(term="1周"):
    """离岸人民币香港银行同业拆息 CNH HIBOR（东财数据中心，香港银行同业拆借市场/CNH）。

    返回 {'date','term','value','prevValue','chgPct','src'}；取不到返回 None。
    """
    import urllib.parse
    ind = _CNH_IND.get(term, "101")
    flt = '(MARKET_CODE="005")(CURRENCY_CODE="CNH")(INDICATOR_ID="%s")' % ind
    u = ("https://datacenter-web.eastmoney.com/api/data/v1/get"
         "?reportName=RPT_IMP_INTRESTRATEN"
         "&columns=REPORT_DATE,REPORT_PERIOD,IR_RATE,CHANGE_RATE,MARKET_CODE,CURRENCY_CODE,INDICATOR_ID"
         "&filter=" + urllib.parse.quote(flt) +
         "&pageNumber=1&pageSize=2&sortTypes=-1&sortColumns=REPORT_DATE&source=WEB&client=WEB")
    j = http_json(u, ref="https://data.eastmoney.com/")
    rows = ((j.get("result") or {}).get("data")) or []
    if not rows:
        return None
    cur = rows[0]
    prev = rows[1] if len(rows) > 1 else {}
    return {"date": str(cur.get("REPORT_DATE"))[:10], "term": term,
            "value": cur.get("IR_RATE"), "prevValue": prev.get("IR_RATE"),
            "chgPct": cur.get("CHANGE_RATE"), "src": "eastmoney"}

# <<< OMO / CNH HIBOR 取数

# >>> GDP 季度取数
_EM_GDP_URL = "https://datacenter-web.eastmoney.com/api/data/v1/get"

# 东财 REPORT_DATE 落在季度首月 1 日（03-01/06-01/09-01/12-01），统一映射到季度末
_GDP_Q_END = {3: "03-31", 6: "06-30", 9: "09-30", 12: "12-31"}


def fetch_gdp_series(pages=3, page_size=40):
    """东财 RPT_ECONOMY_GDP → GDP 季度序列（单位：亿元），按季度末日期升序。

    每项：{'date','quarter','cum','q','ttm','yoy'}
    - cum：东财披露的"年初至今累计值"（第 N 季度累计）；
    - q  ：单季值（cum − 同年上一季 cum，Q1 即 cum）；
    - ttm：滚动四季合计 = 当季累计 + 上年全年 − 上年同期累计（Q4 即当年全年），
           即巴菲特指标所用的年度化分母；
    - yoy：累计同比（%）。
    取不到返回 []。
    """
    rows = []
    for p in range(1, pages + 1):
        u = (_EM_GDP_URL + "?reportName=RPT_ECONOMY_GDP&columns=ALL"
             "&pageNumber=%d&pageSize=%d&sortColumns=REPORT_DATE&sortTypes=-1"
             "&source=WEB&client=WEB" % (p, page_size))
        j = http_json(u, ref="https://data.eastmoney.com/")
        data = ((j.get("result") or {}).get("data")) or []
        if not data:
            break
        rows.extend(data)
    if not rows:
        return []

    out, seen = [], set()
    for r in rows:
        d = str(r.get("REPORT_DATE") or "")[:10]
        if len(d) != 10:
            continue
        try:
            m = int(d[5:7])
        except ValueError:
            continue
        if m not in _GDP_Q_END:
            continue
        end = "%s-%s" % (d[:4], _GDP_Q_END[m])
        if end in seen:
            continue
        seen.add(end)
        out.append({"date": end, "quarter": "%sQ%d" % (d[:4], m // 3),
                    "cum": r.get("DOMESTICL_PRODUCT_BASE"), "yoy": r.get("SUM_SAME")})
    out.sort(key=lambda x: x["date"])
    by = {x["date"]: x for x in out}

    for x in out:
        y = int(x["date"][:4])
        cum = x["cum"]
        qn = int(x["quarter"][-1])
        if qn == 1:
            x["q"] = cum
        else:
            prev = by.get("%d-%s" % (y, _GDP_Q_END[(qn - 1) * 3]))
            x["q"] = round(cum - prev["cum"], 1) if (prev and isinstance(cum, (int, float))
                                                      and isinstance(prev["cum"], (int, float))) else None
        if qn == 4:
            x["ttm"] = cum
        else:
            a = by.get("%d-%s" % (y - 1, _GDP_Q_END[12]))
            b = by.get("%d-%s" % (y - 1, x["date"][5:]))
            if a and b and isinstance(cum, (int, float)) \
                    and isinstance(a["cum"], (int, float)) and isinstance(b["cum"], (int, float)):
                x["ttm"] = round(cum + a["cum"] - b["cum"], 1)
            else:
                x["ttm"] = None
    return out


def gdp_quarter_end(d):
    """交易日所在季度的季度末日期。"""
    y, m = int(d[:4]), int(d[5:7])
    return "%s-%s" % (y, _GDP_Q_END[(m + 2) // 3 * 3])


def gdp_prev_quarter_end(d):
    """交易日所在季度"上一季度"的季度末日期（用于季度触发判断）。"""
    y, m = int(d[:4]), int(d[5:7])
    q = (m - 1) // 3 + 1
    if q == 1:
        return "%d-12-31" % (y - 1)
    return "%s-%s" % (y, _GDP_Q_END[(q - 1) * 3])


def gdp_need_quarter(rows, d):
    """季度判断：返回需要抓取的季度末日期；已取到则返回 None（跳过不抓）。

    "已取到" = gdp.json 中该季度已存在，且带来源标记 src 或 manual 标记
    （纯预测/手填未标来源的条目不算已取，会被重新取一次）。
    """
    pe = gdp_prev_quarter_end(d)
    got = next((x for x in (rows or []) if x.get("date") == pe), None)
    if got and (got.get("src") or got.get("manual")):
        return None
    return pe
# <<< GDP 季度取数



# >>> 宽基 ETF 净申赎（FTShare）  (generated by patch_tbm_etf_flow.py)
ETF_FLOW_URL = "https://etf.jtxaionline.com/api/board"


def fetch_etf_flow(days=5, timeout=25):
    """宽基 ETF 日频净申赎，按宽基类别分组，单位亿元（FTShare verified_events 口径）。

    只搬运原始值：取 broad.series 最近 days 个交易日的净申赎，不合成方向、不判多空。
    返回 {date, unit, dates, net:{类别:[...]}, total:[...], src}；取不到返回 None（弃权）。
    """
    j = http_json(ETF_FLOW_URL, ref="https://etf.jtxaionline.com/", tries=2, timeout=timeout)
    if not isinstance(j, dict):
        return None
    br = j.get("broad") or {}
    dates = br.get("dates") or []
    series = br.get("series") or {}
    if not dates or not isinstance(series, dict):
        return None
    n = max(1, int(days))

    def _tail(arr):
        if not isinstance(arr, list) or len(arr) < n:
            return None
        out = []
        for v in arr[-n:]:
            try:
                out.append(round(float(v), 4))
            except Exception:
                out.append(None)
        return out

    net = {}
    for cat, arr in series.items():
        t = _tail(arr)
        if t is not None:
            net[str(cat)] = t
    if not net:
        return None
    return {"date": str(dates[-1])[:10], "unit": "亿元",
            "dates": [str(x)[:10] for x in dates[-n:]],
            "net": net, "total": _tail(br.get("total")), "src": "ftshare"}
# <<< 宽基 ETF 净申赎


def stable_fund_chg(sf, prev_hit):
    """稳定资金 chg 计算（共用）。"""
    sf2 = dict(sf)
    if not isinstance(sf2.get("chg"), (int, float)) and prev_hit and prev_hit > 0 \
            and isinstance(sf.get("hit"), (int, float)):
        sf2["chg"] = round((sf["hit"] - prev_hit) / prev_hit, 4)
    return sf2


# ---- [patch_stable_series_source] 稳定资金：按报告期统计“汇金/证金在场家数”（东财 F10）----
# 口径：报告期的前十大股东名单里出现「中央汇金」或「中国证券金融」即计 1 家（不区分持股多少）。
# 与旧实现（新浪股东页整页搜字符串，跨报告期）不同，这里按 END_DATE 逐季归位，口径可复核。
_SF_NAMES = ("中央汇金", "中国证券金融")
_SF_QEND = ("03-31", "06-30", "09-30", "12-31")
_SF_SERIES_CACHE = {}


def sf_avail_quarter(d):
    """该日应已披露的最新季末（按季报法定截止日 +2 天做闸门）。
    03-31 自 5/2 起、06-30 自 9/2 起、09-30 自 11/2 起可用；年报披露（次年 4/30）前一律回到上年 09-30。
    用途：只在数据齐了才扫，避免滞后窗口里每天重扫；也避免拿到“披露不全”的季。"""
    try:
        y, md = int(str(d)[:4]), int(str(d)[5:7]) * 100 + int(str(d)[8:10])
    except Exception:
        return None
    if md >= 1102:
        return "%d-09-30" % y
    if md >= 902:
        return "%d-06-30" % y
    if md >= 502:
        return "%d-03-31" % y
    return "%d-09-30" % (y - 1)


def _sf_em_rows(secucode, report_name="RPT_F10_EH_HOLDERS", page_size=2000, max_pages=8):
    """取单只股票全部报告期的股东名单；返回 [(END_DATE, HOLDER_NAME), ...]。"""
    import urllib.parse as _up
    flt = _up.quote('(SECUCODE="%s")' % secucode, safe="")
    base = ("https://datacenter-web.eastmoney.com/api/data/v1/get?reportName=%s"
            "&columns=SECUCODE,SECURITY_CODE,HOLDER_NAME,END_DATE"
            "&filter=%s&pageSize=%d&pageNumber=%d")
    rows = []
    for p in range(1, max_pages + 1):
        try:
            d = http_json(base % (report_name, flt, page_size, p), EM_REF, tries=2, timeout=20)
        except Exception:
            break
        r = (d or {}).get("result")
        if not r or not r.get("data"):
            break
        rows.extend(r["data"])
        try:
            if p >= int(r.get("pages") or 1):
                break
        except Exception:
            break
    return rows


def _sf_hit_quarters(sym):
    """一只股票出现过汇金/证金的季末集合（按报告期归位）。"""
    code = str(sym or "")
    if code[:2] in ("sh", "sz", "bj"):
        code = code[2:]
    if len(code) != 6:
        return set()
    sec = code + (".SZ" if code[:1] in ("0", "3") else (".BJ" if code[:1] in ("4", "8") else ".SH"))
    out = set()
    for row in _sf_em_rows(sec):
        ed = str(row.get("END_DATE") or "")[:10]
        hn = str(row.get("HOLDER_NAME") or "")
        if len(ed) == 10 and ed[5:] in _SF_QEND and any(n in hn for n in _SF_NAMES):
            out.add(ed)
    return out


def sf_series_all(workers=8, fresh=False, limit=None):
    """扫描全A，按报告期统计“汇金/证金在场家数”。一只股票一次请求即得全部报告期，
    所以一次扫描就得到全部季序列。返回 {季末 'YYYY-MM-DD': 家数}（按季升序）。
    同一次运行内缓存，重复调用不重复扫描。"""
    if not fresh and _SF_SERIES_CACHE.get("series") is not None:
        return _SF_SERIES_CACHE["series"]
    syms = stock_list() or []
    if limit:
        syms = syms[:int(limit)]
    print("  稳定资金：扫描 %d 只股票（每只一次取全部报告期，并发 %d，约 1-8 分钟（视网络）；"
          "急跑可加 --skip-stable）" % (len(syms), workers), file=sys.stderr, flush=True)
    cnt, done, t0 = {}, 0, time.time()
    with ThreadPoolExecutor(max_workers=workers) as ex:
        for qs in ex.map(_sf_hit_quarters, syms):
            done += 1
            for q in qs:
                cnt[q] = cnt.get(q, 0) + 1
            if done % 500 == 0:
                print("  稳定资金 %d/%d，已命中 %d 季" % (done, len(syms), len(cnt)),
                      file=sys.stderr, flush=True)
    sers = {k: cnt[k] for k in sorted(cnt)}
    _SF_SERIES_CACHE["series"] = sers
    if sers:
        print("  稳定资金：扫描完成 %.1fs，覆盖 %d 季（%s ~ %s）"
              % (time.time() - t0, len(sers), sorted(sers)[0], sorted(sers)[-1]),
              file=sys.stderr, flush=True)
    else:
        print("  稳定资金：扫描完成 %.1fs，未取到任何季" % (time.time() - t0),
              file=sys.stderr, flush=True)
    return sers


def sf_series_cached():
    """仅返回本次已扫到的季序列；未扫过返回空字典（供写盘兜底合并，不触发扫描）。"""
    return _SF_SERIES_CACHE.get("series") or {}


def fetch_sf_quarter(quarter, workers=8):
    """取指定季末的在场家数。该季尚无披露时返回 None。"""
    sers = sf_series_all(workers=workers)
    h = sers.get(str(quarter))
    if not isinstance(h, (int, float)):
        return None
    return {"quarter": str(quarter), "hit": int(h), "shares": float(h),
            "ts": time.strftime("%Y-%m-%d %H:%M:%S")}
# ---- [patch_stable_series_source] end ----


