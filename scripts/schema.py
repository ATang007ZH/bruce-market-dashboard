# -*- coding: utf-8 -*-
"""落盘文件结构定义层：交易日记录主结构 + backfill 子集派生 + 口径差异登记。

职责边界（与 sources.py 严格分工）：
- 本模块只做"结构声明"：键名、顺序、默认值、缺项规则、两侧口径差异登记；
- 不含任何取数逻辑、不落盘、不引用"今天"等运行期状态；
- 取数函数自身的返回结构（kline 的 d/o/h/l/c/vol 等）归 sources.py，不在这里重复；
- 编排状态（fetch 的 PREV/stale/out、backfill 的 fill_* 写回）留在各自脚本，不搬进来。

单主结构（本文件的核心约定）：
- TRADE_RECORD_KEYS 是**唯一**的交易日记录主结构。fetch_all 写 latest.json 与
  history/<tradeDate>.json 用的是同一个 out 字典（两处 json.dump 逐字节相同），
  所以 latest 与 history 当日文件共用这一份主结构；
- backfill 不再另立平行完整清单，其键集合一律由主结构派生，并各带 assert 校验：
    BACKFILL_KEYS      = 主结构去掉 pcrPrev、再补上 src  （回填完整可达集合）
    BACKFILL_MAIN_ORDER= 主流程首写顺序（BACKFILL_KEYS 去掉仅由 fill_* 补写的 5 键）
  改主结构时，上面的派生与断言会立刻发现漂移，不必两处同步改。
"""
import copy

# ---------------------------------------------------------------------------
# 一、交易日记录主结构（latest 与 history 当日文件共用）
# ---------------------------------------------------------------------------

TRADE_RECORD_KEYS = [
    "ts",           # "YYYY-MM-DD HH:MM:SS"
    "tradeDate",    # "YYYY-MM-DD"
    "indices",      # list[IndicesItem]
    "breadth",      # Breadth
    "if",           # IfFetch
    "usdcnh",       # UsdCnhFetch
    "bond",         # Bond
    "hs300pe",      # float
    "gc007",        # Gc007Fetch
    "dr007",        # Dr007Fetch（bls1 B 组核心）
    "shibor1y",     # Shibor1yFetch（bls1 B 组辅助）
    "omo",          # 央行公开市场操作（B 组辅助）
    "cnhHibor",     # CNH HIBOR（C 组辅助）
    "yields",       # Yields
    "pcr",          # Pcr
    "pcrPrev",      # Pcr（条件写入，见 CONDITIONAL_KEYS_FETCH）
    "pePct",        # float | None
    "peSamples",    # int
    "erp",          # float（条件写入）
    "hsi",          # Hsi
    "etfShare",     # EtfShare
    "etfFlow",      # EtfFlow（宽基 ETF 净申赎，FTShare 口径）
    "mktCapGdp",    # MktCapGdpFetch
    "mktErp",       # 股债利差（全市场加权PE倒数−10Y）
    "mktErpHist",   # 股债利差历史序列（轨道用）
    "stableFund",   # StableFund
    "eqPe",         # EqPeSina
    "spark",        # SparkFetch
    "stale",        # list[str]
]

# 仅 fetch 侧存在、非每个交易日都写的条件键
CONDITIONAL_KEYS_FETCH = ("pcrPrev", "erp", "etfFlow")

# fetch 侧缺失时"沿用上一日并打 stale 标记"的键（缺项规则）
# 命中即沿用 PREV 的值，并把键名追加进 stale 列表
STALE_ON_MISS_FETCH = (
    "indices", "breadth", "if", "usdcnh", "bond", "yields",
    "hsi", "etfShare", "mktCapGdp", "stableFund", "eqPe",
    "dr007", "shibor1y",
)

# ---------------------------------------------------------------------------
# 二、backfill 子集：全部由主结构派生，不手写平行清单
# ---------------------------------------------------------------------------

# 仅由 fill_* 子命令补写、backfill 主流程首写时不出现的键
FILL_ONLY_KEYS = ("hsi", "etfShare", "mktCapGdp", "stableFund", "eqPe", "dr007", "shibor1y", "omo", "cnhHibor", "mktErp", "mktErpHist")

# 回填完整可达的键集合 = 主结构去掉 pcrPrev，再补上 src
BACKFILL_KEYS = [k for k in TRADE_RECORD_KEYS if k != "pcrPrev"] + ["src"]
assert len(BACKFILL_KEYS) == len(TRADE_RECORD_KEYS), "backfill 完整键集合与主结构漂移"

# backfill 主流程首写顺序：与历史产物的键顺序一致，集合由 BACKFILL_KEYS 派生保证
BACKFILL_MAIN_ORDER = [
    "ts", "src", "tradeDate", "indices", "breadth", "if", "usdcnh", "bond",
    "hs300pe", "pePct", "peSamples", "erp", "gc007", "yields", "pcr", "etfFlow", "spark", "stale",
]
assert set(BACKFILL_MAIN_ORDER) == set(BACKFILL_KEYS) - set(FILL_ONLY_KEYS), \
    "backfill 主流程键集合与主结构派生结果漂移"

# ---------------------------------------------------------------------------
# 三、默认值：主结构一份，backfill 只登记差集
# ---------------------------------------------------------------------------

DEFAULTS = {
    "ts": "",
    "tradeDate": "",
    "indices": [],
    "breadth": None,
    "if": None,
    "usdcnh": None,
    "bond": None,
    "hs300pe": None,
    "gc007": None,
    "dr007": None,
    "shibor1y": None,
    "omo": None,
    "cnhHibor": None,
    "yields": None,
    "pcr": None,
    "pcrPrev": None,
    "pePct": None,
    "peSamples": 0,
    "erp": None,
    "hsi": None,
    "etfShare": None,
    "etfFlow": None,
    "mktCapGdp": None,
    "mktErp": None,
    "mktErpHist": [],
    "stableFund": None,
    "eqPe": None,
    "spark": {"hs300": [], "bond": [], "cnh": [], "gc": [], "lb": [], "hsi": []},
    "stale": [],
}

# backfill 相对主结构的默认值差异，只此三处，其余沿用 DEFAULTS
BACKFILL_OVERRIDES = {
    "src": "backfill",
    "stale": ["backfill"],
    "spark": {"hs300": [], "bond": [], "cnh": [], "lb": [], "hsi": []},  # 无 gc，由 fill_gc 补
}

# ---------------------------------------------------------------------------
# 四、子结构（各键内部字段；两侧口径不同处并列声明，不抹平）
# ---------------------------------------------------------------------------

INDICES_ITEM_FETCH = ("code", "name", "price", "pct", "amt",
                      "ma20amt", "liangbi", "liangbi5", "ma20vol", "unit", "lbsrc")
INDICES_ITEM_BACKFILL = ("code", "name", "price", "pct", "amt",
                         "ma20amt", "liangbi", "liangbi5", "ma20vol", "unit")

BREADTH_KEYS = ("total", "up", "down", "flat", "upRatio",
                "upAmt", "downAmt", "upAmtRatio", "amtAll", "trin", "zt", "dt",
                "amtAllSrc")   # amtAllSrc：amtAll 的来源标记（同名键多口径，就地内嵌区分）
BREADTH_LIANGBI_KEYS = ("amtMa20", "liangbi", "lbn")   # breadth.update(...) 追加

IF_KEYS_FETCH = ("open", "high", "low", "last", "time", "basis", "basisPct",
                 "near", "next", "curve")
IF_KEYS_BACKFILL = ("last", "basis", "basisPct", "near", "next")

PCR_KEYS = ("date", "mode", "items")   # items 按品种 HO/IO/MO 分算，oi3/volChg/oiChg 见 page
YIELDS_KEYS = ("date", "cn10y", "us10y", "usDate", "spreadBp")
BOND_KEYS = ("level", "chg20")
DR007_KEYS = ("value", "date", "chg20", "hist")
SHIBOR1Y_KEYS = ("value", "date", "hist")
HSI_KEYS = ("value", "chg20")
ETFSHARE_KEYS = ("chg20", "count", "date")
ETFFLOW_KEYS = ("date", "unit", "dates", "net", "total", "src")   # 只存原始净申赎
MKTCAPGDP_KEYS_FETCH = ("totalMv", "gdp", "gdpDate", "ratio")
MKTCAPGDP_KEYS_BACKFILL = ("gdp", "gdpDate")           # 仅补得到这两项
STABLEFUND_KEYS = ("quarter", "hit", "shares", "ts")            # history / fetch_daily 记录：只留本季单点
STABLEFUND_SERIES_KEYS = ("quarter", "hit", "shares", "ts", "hist")   # 单独数据文件 data/stable_fund.json
EQPE_KEYS_SINA = ("median", "count", "date", "pct", "peSrc")      # fetch：新浪全 A per 中位数 + history 逐日分位（样本<60 为 null）
EQPE_KEYS_AKSHARE = ("median", "pct10y", "pct5y", "pct", "date", "peSrc")  # akshare：pct10y 现成，pct5y 自算

# 同名键多口径的来源标记：就地内嵌在子结构里，供页面/消费方按来源判断，禁止跨口径拼接比较
EQPE_SRC_SINA = "sina"          # fetch：新浪全 A per 日频中位数
EQPE_SRC_AKSHARE = "akshare"    # backfill：akshare 月度 middlePETTM
AMTALL_SRC_EM = "em"            # 东财 f6 实际成交额（页面实时重算）
AMTALL_SRC_SINA = "sina"        # 新浪 amount 累加（fetch）
AMTALL_SRC_EST = "est"          # 成交量×均价估算（backfill）

# usdcnh 两种写入口径
USDCNH_KEYS_FETCH = ("value", "chg20")                 # fetch_cnh 落盘；hist 剥除，chg20 仅 K 线≥21 根时带
USDCNH_KEYS_BACKFILL = ("value", "date", "chg20")      # fill_fx 回填

# gc007 两种写入口径
GC007_KEYS_FETCH = ("value", "time")                   # fetch_gc 落盘
GC007_KEYS_BACKFILL = ("value", "date")                # fill_gc 回填

# spark 键
SPARK_KEYS_FETCH = ("hs300", "bond", "cnh", "gc", "lb", "hsi")
SPARK_KEYS_BACKFILL = ("hs300", "bond", "cnh", "lb", "hsi")   # gc 由 fill_gc 补

# 仅用于中间计算、写盘前必须剥除的字段
INTERNAL_ONLY_FIELDS = {
    "indices": ("hist", "lbSer"),
    "mktErp": ("hist",),
    "bond": ("hist",),
    "dr007": ("hist",),
    "shibor1y": ("hist",),
    "usdcnh": ("hist",),
    "gc007": ("hist",),
    "hsi": ("hist",),
}

# ---------------------------------------------------------------------------
# 五、两侧口径差异登记（不抹平，仅声明）
# ---------------------------------------------------------------------------

# (键, fetch 口径, backfill 口径, 是否可回填)
DIFFERENCES = (
    ("indices.lbsrc", "记录 K 线来源（tx/sina/em）", "无该字段", "否"),
    ("indices.amt", "有实际成交额", "恒 None", "否"),
    ("indices.ma20amt", "有 20 日均额", "恒 None", "否"),
    ("breadth.amtAll", "新浪 amount 累加（amtAllSrc='sina'）", "成交量×均价估算（amtAllSrc='est'）", "口径不可补，靠 amtAllSrc 区分"),
    ("if", "10 项（含 open/high/low/time + near/next/curve 近月次月与曲线）",
             "5 项（last/basis/basisPct + near/next）", "否"),
    ("pcrPrev", "prev 日 PCR", "从不写", "否"),
    ("pePct", "hs300pe 分位", "从不写", "否"),
    ("peSamples", "分位样本数", "恒 0", "否"),
    ("eqPe", "新浪全 A per 中位数(median/count/date/pct, peSrc='sina')",
     "akshare 月度 middlePETTM(median/pct/date, peSrc='akshare')", "口径不同，靠 peSrc 区分后不可直接拼接比较"),
    ("mktCapGdp.totalMv", "全 A 总市值", "无该字段", "否"),
    ("mktCapGdp.ratio", "总市值/GDP", "无该字段", "否"),
    ("usdcnh", "值 / hist(chg20 无)", "值 / date / chg20", "字段可补，口径需核对"),
    ("spark.gc", "由 gc007.hist 生成", "无，需 fill_gc 补", "是"),
    ("dr007", "FDR007 银银间回购定盘利率7天", "无该字段", "否（CSV 仅约1年）"),
    ("shibor1y", "SHIBOR 1Y 同业存单代理", "无该字段", "否"),
    ("src", "无该字段", "恒 'backfill'", "—"),
    ("stableFund.hist", "季序列只存于单独数据文件 data/stable_fund.json", "由 --stable-only 重建该文件、不写 history", "是（仅数据文件）"),
)

# 可由 --X-only 子命令回填的键 -> 对应开关
REPAIRABLE_BY_FLAG = {
    "hsi": "--hsi-only",
    "usdcnh": "--fx-only",
    "gc007": "--gc-only",
    "etfShare": "--etf-only",
    "stableFund": "--stable-only",
    "indices.liangbi/liangbi5/ma20vol": "--lb-only",
    "spark.lb": "--lb-only",
    "breadth.amtMa20/liangbi/lbn": "--lb-only",
    "mktCapGdp.gdp/gdpDate": "--gdp-only",
    "eqPe/hs300pe/erp": "--pe-only",
}

# ---------------------------------------------------------------------------
# 六、组装辅助：按 side 返回带默认值的空白记录
# ---------------------------------------------------------------------------


def blank_record(side="fetch", trade_date=""):
    """返回一份只有默认值的顶层记录骨架，供两侧组装时打底。

    side="fetch"    -> 主结构 TRADE_RECORD_KEYS + DEFAULTS
    side="backfill" -> 主流程 BACKFILL_MAIN_ORDER + DEFAULTS（叠加 BACKFILL_OVERRIDES）
    """
    if side == "fetch":
        keys, overrides = TRADE_RECORD_KEYS, {}
    elif side == "backfill":
        keys, overrides = BACKFILL_MAIN_ORDER, BACKFILL_OVERRIDES
    else:
        raise ValueError("side must be 'fetch' or 'backfill'")
    rec = {}
    for k in keys:
        if k in overrides:
            # 深拷贝：spark 等嵌套结构的内层 list 必须独立，
            # 否则一次 blank_record 的写入会污染模块级默认值。
            rec[k] = copy.deepcopy(overrides[k])
        else:
            rec[k] = copy.deepcopy(DEFAULTS.get(k))
    if trade_date:
        rec["tradeDate"] = trade_date
    return rec


def strip_internal(rec):
    """就地剥除 INTERNAL_ONLY_FIELDS 里登记的中间字段（写盘前处理）。"""
    for key, fields in INTERNAL_ONLY_FIELDS.items():
        obj = rec.get(key)
        if isinstance(obj, dict):
            for f in fields:
                obj.pop(f, None)
        elif isinstance(obj, list):
            for it in obj:
                if isinstance(it, dict):
                    for f in fields:
                        it.pop(f, None)
    return rec


if __name__ == "__main__":
    print("主结构 顶层键 %d 个：%s" % (len(TRADE_RECORD_KEYS), ", ".join(TRADE_RECORD_KEYS)))
    print("backfill 完整键 %d 个：%s" % (len(BACKFILL_KEYS), ", ".join(BACKFILL_KEYS)))
    print("backfill 主流程键 %d 个：%s" % (len(BACKFILL_MAIN_ORDER), ", ".join(BACKFILL_MAIN_ORDER)))
    only_fetch = [k for k in TRADE_RECORD_KEYS if k not in BACKFILL_KEYS]
    only_back = [k for k in BACKFILL_KEYS if k not in TRADE_RECORD_KEYS]
    print("仅 fetch 有：%s" % ", ".join(only_fetch))
    print("仅 backfill 有：%s" % ", ".join(only_back))
    print("口径差异 %d 条" % len(DIFFERENCES))
