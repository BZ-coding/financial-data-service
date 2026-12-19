#!/usr/bin/env python3
"""8084 行情数据新鲜度探针

【为什么需要】评审 P1-7：
- 原来的 market8084-watchdog 只探 `/api/v1/stats` 能不能返回 → **服务正常但数据恒为空测不出来**
  （tickflow 那次"静默返回空数据"就是这种：stats 照样 200）
- `market8084_watchdog.log` 一直是 0 字节 → 这条链路从没被验证过

【探什么】三个互补指标：
1. **各采集源最近一次成功的时间** —— 某个活跃源长时间没成功 = 它静默坏了
2. **近 1 小时失败率** —— 大量 failed = 采集链路在退化
3. **核心表行数增量** —— 表不再增长 = 根本没在写入（比源级更硬的证据）

【告警】超过阈值 → 推飞书（与 cert-renew 同一机制：降权到 zsd 调 hermes send）
"""
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone

DB_PATH = "/home/zsd/financial-data-service/market_service/data/market.db"
LOG_PATH = "/home/zsd/financial-data-service/logs/market-data-freshness.log"
# ── 推送目标：**只从环境变量读，代码里不硬编码** ──
# 干跑观察期不提供 PROBE_FEISHU_TARGET → 目标为空 → **物理上无法推送**。
# 这比"记得关掉 DRY_RUN 开关"可靠：开关被误改也只是多打一条日志，
# 而目标为空时 notify() 直接返回，任何路径都发不出去。
HERMES_BIN = os.environ.get("PROBE_HERMES_BIN", "/home/zsd/.local/bin/hermes")
FEISHU_TARGET = os.environ.get("PROBE_FEISHU_TARGET", "")

# —— 阈值（偏宽松，优先不误报）——
ACTIVE_SOURCE_MAX_STALE_MIN = 180   # 活跃源最近成功超过 3 小时 → 异常
# ---- 源级 cadence 阈值（2026-11-12 phase6 修复）----
# 根因：hkex_enhanced / news_aggregator / csindex 的订阅都是 **daily / weekly**，
# 但旧逻辑对所有非行情源统一套 180 分钟「准实时」阈值 → 必然假 STALE。
#   实测 2026-11-12：hkex_enhanced 423min、csindex 865min、news_aggregator 1122min 被判 STALE。
# 现在阈值按**该源实际喂的订阅 cadence** 推导：threshold = max(180, 最快订阅周期 × 2)，
# 即「允许漏一个周期再报警」。这不是拍脑袋放宽，而是从 subscriptions.frequency_min 实测推导。
# ⚠️ 仍保留 180 分钟下限：准实时源（rss/zhihu/community_enhanced 等）行为完全不变。
SOURCE_CADENCE_TOLERANCE = 2
FAIL_RATE_WINDOW_MIN = 60            # 失败率统计窗口 1 小时
FAIL_RATE_THRESHOLD = 0.85          # 全局失败率 > 85% → 异常（保留参考）

# ---- 指标 2b：按 source 分组的失败率（2026-10-26 评审盲点 1）----
# 原指标 2 是**全源混合**，被成功的大头稀释：实测"总计 107 条, 失败 1 条, 失败率 0.9%"
# 而 eastmoney_em 那个小时是 3 次全失败 —— 混合后完全看不见。
# 改为每个源单独算：样本 >= MIN_SAMPLES 才判（样本太少不判，避免小源噪声），
# 且成功率 < 1-SUCCESS_RATE_THRESHOLD 才算异常。
PER_SOURCE_MIN_SAMPLES = 20        # 每源最小样本数，低于此不判
# 时段受限源只统计交易时段内的样本（全天采 vs 只在盘中采），样本天然更少
PER_SOURCE_MIN_SAMPLES_TIME_WINDOWED = 5
PER_SOURCE_SUCCESS_RATE_THRESHOLD = 0.80   # 成功率 < 80% → 异常
# ⚠️ 分组失败率必须用**长窗口**：低频源每小时只采 1~4 次
#    （实测 eastmoney_em 24h 共 96 条 ≈ 4 条/小时），
#    1 小时窗口下样本永远 < 20 → 判据形同虚设。
PER_SOURCE_WINDOW_MIN = 1440       # 24 小时
REPEAT_ERROR_WINDOW_MIN = 1440      # 24 小时（重复错误需要时间累积）

# ---- 指标 5：重复错误率（2026-10-26 评审盲点 3，静默失败最有效的特征签名）----
# 同一 (source, data_type) 的失败 error_message 高度重复
# → 说明接口**稳定返回无效内容**，不是网络抖动。
# 实测：estimate_nav 504 次错误一字不差(100% 重复)、eastmoney_em 31/31、xueqiu 16/16
#      —— 一次就能全部抓出来。
REPEAT_ERROR_MIN_COUNT = 8          # 同一错误至少出现这么多次才判
REPEAT_ERROR_MIN_RATIO = 0.7        # 重复占比 >= 70% 才判（错误高度雷同）

# ---- 已知暂停的源（2026-10-26 Chief 拍板停用 xueqiu_hot 订阅）----
# 根因：阿里云 WAF 的 JS 挑战（302 跳 g.alicdn.com/.../antidom.js），
#       首页能 200 但不下发 xq_a_token，curl/requests 全部绕不过。
# 处理：**不告警**（否则变成常态噪声），但**保留可追溯性**（日志里显式列出）。
# 将来若要恢复，优先级：① 浏览器 Cookie  ② playwright（已在 venv 与 ~/.cache 中）
# ── 已知受限源登记表 ─────────────────────────────────────────────
# ⚠️ 这不是"硬编码忽略"。每条豁免都必须登记 **原因 + 生效时间 + 复核方式**，
#    且豁免行为本身会写进日志 —— 这样"人工豁免"是**可审计**的，不等于悄悄放过。
#
# 三类，语义完全不同，绝不能混为一谈：
#
#   paused_by_decision（人为暂停）
#     源被人为停用（Chief 拍板）。不告警，但日志明确标 [已知暂停] 保留可追溯性。
#     无限期，需人工复核后才恢复。
#
#   time_windowed（时段受限）
#     源只在交易时段有意义（收盘后数据源主动断连是正常的）。
#     **交易时段内的失败仍然告警** —— 只有非交易时段才豁免。
#     随窗口滚动自动恢复正常，无需人工。
#
#   fixed_watching（已修复，观察中）
#     源已修复，但统计窗口里还含修复前的历史失败。
#     **只豁免生效时间点之前的失败**，之后的失败照常告警。
#     随窗口滚动自动恢复正常。
#
# 字段：kind / reason / since（豁免的起始时间戳）/ review（复核方式）
KNOWN_SOURCE_EXCEPTIONS = {
    "xueqiu": {
        "kind": "paused_by_decision",
        "reason": "阿里云 WAF JS 挑战（302 跳 antidom.js），"
                  "2026-10-26 经 Chief 拍板暂停订阅；Hermes 实际不消费该源",
        "since": None,          # 无限期，人工复核
        "review": "需要时用浏览器 Cookie 恢复（优先级①）或 playwright（②），"
                  "见 8084采集健康现状.md §7.0.3c",
    },
    "eastmoney_em": {
        "kind": "time_windowed",
        "reason": "东财在收盘后(15:00+)对本机出口 IP 主动断连；"
                  "资金流是日内数据，收盘后不采集是正确的",
        "since": None,          # 由交易时段判定，非固定时间点
        "review": "随统计窗口滚动自动恢复正常；"
                  "交易时段内的失败仍会告警（那才是真故障）",
    },
    ("chain", "estimate_nav"): {
        "kind": "fixed_watching",
        "reason": "东财 fundgz 估值接口已下线，2026-10-26 22:22 换新浪源；"
                  "24h 统计窗口内仍含换源前的历史失败（失败记录的 source 是聚合链 chain，"
                  "真实数据类型在 data_type）",
        "since": 1792990940.0,  # 2026-10-26 22:22 换源生效时刻
        "review": "随统计窗口滚动自动恢复正常；换源后的失败照常告警",
    },
    "estimate_nav": {
        "kind": "fixed_watching",
        "reason": "东财 fundgz 估值接口已下线，2026-10-26 22:22 换新浪源；"
                  "24h 统计窗口内仍含换源前的历史失败",
        "since": 1792990940.0,  # 2026-10-26 22:22 换源生效时刻
        "review": "随统计窗口滚动自动恢复正常；换源后的失败照常告警",
    },
}

# 兼容旧名（保留以便其它脚本/文档引用）
KNOWN_PAUSED_SOURCES = {
    k: v["reason"] for k, v in KNOWN_SOURCE_EXCEPTIONS.items()
    if v["kind"] == "paused_by_decision" and isinstance(k, str)
}
ROW_GROWTH_WINDOW_MIN = 60          # 行数增量统计窗口 1 小时
MIN_ROW_GROWTH = 1                   # 1 小时内至少应新增 1 行

# 核心源：这些是主力数据源，断了影响最大
CORE_SOURCES = ["akshare", "community_enhanced", "rss", "zhihu", "sina"]
# 核心表：这些表必须有数据写入
CORE_TABLES = ["price_data", "news_data"]
# 新闻类表：行数受 UNIQUE 去重约束影响，不用行数增量判存活（见指标 4）
NEWS_TABLES = {"news_data"}

# 行情类源/表：只在交易日有意义（周末与节假日不更新是正常的）
MARKET_SOURCES = {"akshare", "sina", "eastmoney_em", "tickflow", "massive", "tencent"}
MARKET_TABLES = {"price_data", "minute_data"}

# ---- 指标 6：业务身份唯一性（2026-11-13 补：重复入库的检测盲区）----
#
# 为什么之前没发现公告重复入库（002202 实测 135 行 / 89 标题）：
#   探针原本**只查"活没活"**（源有没有成功、表有没有长行），从不查
#   "同一件事是不是被当成多件事存了"。而重复入库恰恰让表**长得更快**——
#   行数增量指标只会认为"更健康"，永远不会报警。
#   公告表甚至完全不在 CORE_TABLES 里，探针连它的行数都不看。
#
# 现在补一条**与"活没活"正交**的指标：每张有业务身份键的表，
# 行数必须等于 distinct 身份数；不等 = 同一实体存了多份 = 重复入库。
#
# 身份键定义（来自各表的真实业务语义，不是猜的）：
#   announcement_data → (source, symbol, announcement_id)  2026-11-12 起 announcement_id 是稳定身份
#   news_data          → link（表上有 UNIQUE 约束，仍复查）
#   price_data         → (symbol, trade_time)
#
# ⚠️ 阈值：只报"确实多了行"（dup_rows > 0），不做比例判断——
#   宁可多报一次，也不给假警把人淹了。
#   price_data         → (source, symbol, trade_time)  表上有 UNIQUE 约束，复查
#
# ⚠️ 身份键必须与表上的业务唯一约束**完全一致**（含 source 列）——
#   少一列会把不同来源的同一实体误判成重复（假警），多一列会漏掉真重复。
# 2026-11-13 举一反三扩表（docs/decisions/0005 体检结论）：
#   mmx_search_data 无唯一约束，采集器全量重插 → 73,613 行重复（18 倍膨胀）
#   nav_data 约束含 source，但业务上同日同基金只应一个净值 → 用业务键 (symbol, nav_date)
#   stock_fundamentals 无约束（当前 0 重复，靠采集端幂等）
IDENTITY_UNIQUENESS_TABLES = {
    "announcement_data": ("source", "symbol", "announcement_id"),
    "news_data": ("link",),
    "price_data": ("source", "symbol", "trade_time"),
    "mmx_search_data": ("link",),
    "stock_fundamentals": ("symbol", "date"),
    # ⚠️ 业务键故意不含 source：约束键含 source 会放过"跨源同日双份"——
    #    业务上同一基金同一天只应有一个净值，双源入库就是重复。
    "nav_data": ("symbol", "nav_date"),
}
# announcement_data 里 announcement_id 为空的行：身份键缺失，无法判定唯一性，
#   单独计数告警（这类行一旦变多，就是身份抽取逻辑退化的信号）。
ANNOUNCEMENT_ID_NULL_LIMIT = 0

CALENDAR_CACHE = "/home/zsd/financial-data-service/market_service/data/trade_calendar.json"
CALENDAR_MAX_AGE_H = 24 * 7   # 日历缓存 7 天

# ⚠️ 2026-10-26 修复：news_data 曾经用「行数增量」判存活 —— 这是错的。
#    news_data.link 是 UNIQUE 约束，采集器抓到的新闻若与库里已有条目重复会被直接跳过，
#    **采集全部成功但行数不涨**（安静时段/重复推送时段是常态）。
#    2026-10-26 01:29 的误报就是这么来的：collection_log 73 条全 success、失败率 0%，
#    但 news_data 近 60 分钟新增 0 行 → 被误判成「数据停止写入」。
#    正确判据 = 新闻类采集器**成功次数**（rss / zhihu / news_aggregator / sina），
#    而不是表行数。行数只作为参考信息打印，不参与告警判定。
NEWS_SOURCES = {"rss", "zhihu", "news_aggregator", "sina"}
# ⚠️ 2026-12-05 修正：原来这里还列了 "zhihu_global" 和 "zhihu_hot_list"，
#    但 collection_log.source **只记采集器名**（zhihu），细分类型在 data_type 字段。
#    结果每轮都打印 `[NO-SUCCESS] zhihu_global: 成功 0 次, 最近 无` —— 永远为 0 的假噪音，
#    看着像 zhihu 采集全挂，实际 zhihu 那一行是 OK 的。排查时极易误导。
#    判定采集器存活一律用 source；要看细分类型请查 collection_log.data_type。
# 新闻类采集器：近 N 分钟内至少成功 N 次才算存活（安静时段容忍度高）
NEWS_COLLECTOR_WINDOW_MIN = 60
NEWS_COLLECTOR_MIN_SUCCESS = 1


_CALENDAR_CACHE = {"days": None, "loaded_at": 0.0}


def _load_trade_calendar():
    """加载 A 股交易日历（akshare tool_trade_date_hist_sina），带本地缓存。

    ⚠️ 2026-10-26 修复：原来 is_trading_day 只用 weekday() < 5 粗判，
    法定节假日（如国庆/春节）会全部误判成交易日 → 假期里行情源不更新 → 持续误报。
    现在用真实日历。取不到（断网/akshare 异常）时**降级回退到 weekday 判断**，
    保证探针本身不会因为日历不可用而挂掉。
    """
    import json
    now_ts = time.time()
    if _CALENDAR_CACHE["days"] and now_ts - _CALENDAR_CACHE["loaded_at"] < CALENDAR_MAX_AGE_H * 3600:
        return _CALENDAR_CACHE["days"]

    # 1) 磁盘缓存
    try:
        if os.path.exists(CALENDAR_CACHE) and \
                now_ts - os.path.getmtime(CALENDAR_CACHE) < CALENDAR_MAX_AGE_H * 3600:
            with open(CALENDAR_CACHE, encoding="utf-8") as f:
                days = set(json.load(f))
            if days:
                _CALENDAR_CACHE["days"] = days
                _CALENDAR_CACHE["loaded_at"] = now_ts
                return days
    except Exception:
        pass

    # 2) 联网刷新
    try:
        import akshare as ak
        df = ak.tool_trade_date_hist_sina()
        days = {str(d) for d in df["trade_date"].tolist()}
        if days:
            os.makedirs(os.path.dirname(CALENDAR_CACHE), exist_ok=True)
            with open(CALENDAR_CACHE, "w", encoding="utf-8") as f:
                json.dump(sorted(days), f)
            _CALENDAR_CACHE["days"] = days
            _CALENDAR_CACHE["loaded_at"] = now_ts
            return days
    except Exception as e:
        log(f"  [WARN] 交易日历获取失败（降级为 weekday 判断）: {e}")
    return None


def is_trading_day(now=None):
    """是否交易日（真实 A 股交易日历，含法定节假日）

    2026-10-26 修复：原实现只判 weekday() < 5，节假日期间必然误报。
    """
    now = now or datetime.now(timezone(timedelta(hours=8)))
    cal = _load_trade_calendar()
    if cal is not None:
        return now.strftime("%Y-%m-%d") in cal
    # 降级路径：拿不到日历时用周一至周五粗判（宁可误报也不漏报）
    return now.weekday() < 5


def selfcheck_trading_day(now=None):
    """自检：与 check_trading_day.py 交叉验证交易日判断

    为什么需要：探针自己加载日历缓存（data/trade_calendar.json），
    而 Hermes 的 6 个 cron 用的是 ~/.hermes/scripts/check_trading_day.py。
    两者数据源独立 —— **如果那个脚本挂了，探针察觉不到**。
    所以每轮顺便跑一次它做交叉验证：
      - 脚本执行失败（挂了/超时）→ WARN，自检失效要能发现
      - 两者结论不一致 → WARN，日历不同步会让 cron 和探针各说各话
    超时保护 20s：脚本缓存失效时会联网抓，实测曾 >120s，不能拖慢探针。
    """
    now = now or datetime.now(timezone(timedelta(hours=8)))
    script = "/home/zsd/.hermes/scripts/check_trading_day.py"
    if not os.path.exists(script):
        log(f"  [自检] WARN: 找不到 {script}，无法交叉验证交易日判断")
        return
    try:
        out = subprocess.run(
            [sys.executable, script, "--date", now.strftime("%Y-%m-%d")],
            capture_output=True, text=True, timeout=20,
        ).stdout.strip()
    except subprocess.TimeoutExpired:
        log("  [自检] WARN: check_trading_day.py 执行超时(>20s)，自检失效")
        return
    except Exception as e:
        log(f"  [自检] WARN: check_trading_day.py 执行异常: {e}")
        return

    if not out:
        log("  [自检] WARN: check_trading_day.py 无输出（可能已挂），自检失效")
        return

    script_says_trading = out.startswith("TRADING_DAY")
    i_say_trading = is_trading_day(now)
    if script_says_trading != i_say_trading:
        log(f"  [自检] WARN: 交易日判断不一致 —— 脚本={out} 探针="
            f"{'TRADING_DAY' if i_say_trading else 'HOLIDAY'}（日历不同步）")
    else:
        log(f"  [自检] OK: 交易日判断一致 ({out})")


def selfcheck_exceptions(now=None):
    """自检：豁免登记表本身不能"过度豁免"

    为什么需要（与 selfcheck_trading_day 同一思路）：
    豁免机制是有可能**写坏的** —— 比如把所有源都登记进去、或把 time_windowed
    的判断写反。后果是探针**永远报"全部指标正常"**，而探针其实已经瞎了，
    没人会发现（这正是"静默跳过伪装成正常"）。

    自检三点：
      1. 登记表规模异常（过多/为空）→ WARN
      2. time_windowed 类若在**交易时段内**仍被豁免 → WARN（判断可能反了）
      3. paused_by_decision 类若最近有成功采集 → WARN（登记可能过期，该恢复告警了）
    """
    now = now or datetime.now(timezone(timedelta(hours=8)))
    srcs = KNOWN_SOURCE_EXCEPTIONS
    if not srcs:
        log("  [自检] WARN: 豁免登记表为空 —— 若这不是预期的，说明登记表被清空了")
        return
    if len(srcs) > 20:
        log(f"  [自检] WARN: 豁免登记表有 {len(srcs)} 条，异常多 —— "
            f"过度豁免会让探针失去检测能力")

    in_hours = in_trading_hours(now)
    for key, ex in srcs.items():
        kind = ex["kind"]
        label = key if isinstance(key, str) else f"{key[0]}/{key[1]}"
        # 1) time_windowed 不该在交易时段豁免
        if kind == "time_windowed" and in_hours:
            log(f"  [自检] WARN: {label} 是 time_windowed，但当前处于交易时段 —— "
                f"此时它的失败应照常告警，请确认豁免判断没有写反")
        # 2) paused_by_decision 若最近有成功采集，登记可能过期
        if kind == "paused_by_decision" and isinstance(key, str):
            try:
                con = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True, timeout=10)
                last = con.execute(
                    "SELECT MAX(started_at) FROM collection_log "
                    "WHERE source=? AND status='success'", (key,)).fetchone()[0]
                con.close()
                if last:
                    log(f"  [自检] INFO: {label} 标记为人为暂停，但最近有成功采集"
                        f"（{last}）—— 若已恢复，可考虑撤销该登记")
            except Exception:
                pass
    log(f"  [自检] 豁免登记表 {len(srcs)} 条，类型分布: "
        f"{ {k: sum(1 for v in srcs.values() if v['kind']==k) for k in ('paused_by_decision','time_windowed','fixed_watching')} }")


def _event_in_trading_hours(event_ts, cal_days=None):
    """判断**某条失败事件发生时刻**是否在 A 股交易时段内。

    2026-11-13 新增。背景：eastmoney_em 被登记为 time_windowed（东财收盘后
    对本机出口 IP 主动断连，资金流是日内数据，收盘后不采集是正确的）。
    原豁免逻辑用 `in_trading_hours(now)` —— 判的是**探针跑的那一刻**，
    而指标统计的是**最近 24 小时**的窗口：窗口里绝大多数失败发生在收盘后
    （本该豁免），但只要探针恰好在盘中运行，`now` 在交易时段 → 整窗不豁免 →
    把正常的盘后失败算成故障（实测 2026-11-12 成功率被算成 12.3%，实际
    盘中也只有 38.9%，且盘后失败本属预期）。

    正确口径：**时段受限的源，只把"交易时段内发生的失败"算作故障**；
    盘后的失败是预期行为，不该进分母也不该进分子。
    """
    if event_ts is None:
        return False
    try:
        dt = datetime.fromisoformat(str(event_ts)[:19])
    except (TypeError, ValueError):
        return False
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone(timedelta(hours=8)))
    if cal_days is None:
        cal_days = _load_trade_calendar() or set()
    if cal_days and dt.strftime("%Y-%m-%d") not in cal_days:
        return False          # 非交易日 → 不算故障
    mins = dt.hour * 60 + dt.minute
    return (9 * 60 + 15) <= mins <= (15 * 60 + 5)


def exception_applies(src, kind, event_ts=None, now=None, data_type=None):
    """判断某条异常是否落在"已知受限源"的豁免范围内

    返回 (是否豁免, 说明文字)。**豁免必须可审计** —— 说明文字会写进日志。

    三类语义：
      paused_by_decision → 始终豁免（人为暂停，需人工复核）
      time_windowed    → 仅在**非交易时段**豁免（交易时段内失败是真故障）
      fixed_watching   → 仅豁免 since 之前的事件（换源后的失败照常告警）
    """
    now = now or datetime.now(timezone(timedelta(hours=8)))
    # 先按 (source, data_type) 精确匹配，再退回按 source 匹配
    # （聚合链的失败记录 source='chain'，真正的数据类型在 data_type 上）
    ex = KNOWN_SOURCE_EXCEPTIONS.get((src, data_type)) if data_type else None
    if ex is None:
        ex = KNOWN_SOURCE_EXCEPTIONS.get(src)
    if not ex:
        return False, ""
    k = ex["kind"]
    if k == "paused_by_decision":
        return True, f"[已知暂停] {ex['reason']}｜复核方式: {ex['review']}"
    if k == "time_windowed":
        # 时段受限的源：**只有交易时段内发生的失败**才算故障。
        # 判据是**事件发生时刻**，不是探针运行时刻 —— 否则 24h 窗口里的
        # 盘后失败（预期行为）会把整窗判成故障（2026-11-13 实测误报）。
        # event_ts 为 None（按源聚合、拿不到单条事件时刻）时保守处理：
        # 仍按 now 判，避免因缺时刻而漏报真故障。
        if event_ts is None:
            if in_trading_hours(now):
                return False, ""
            return True, (f"[已知时段受限] {ex['reason']}｜"
                          f"复核方式: {ex['review']}")
        if _event_in_trading_hours(event_ts):
            return False, ""      # 盘中失败 = 真故障，不豁免
        return True, (f"[已知时段受限·失败发生在非交易时段] {ex['reason']}｜"
                      f"复核方式: {ex['review']}")
    if k == "fixed_watching":
        since = ex.get("since")
        # event_ts 可能是字符串（collection_log.started_at 是文本时间戳）
        if isinstance(event_ts, str):
            try:
                event_ts = datetime.strptime(event_ts[:19], "%Y-%m-%d %H:%M:%S").replace(
                    tzinfo=timezone(timedelta(hours=8))).timestamp()
            except ValueError:
                event_ts = None
        if since is not None and event_ts is not None and event_ts < since:
            return True, (f"[已知已修复·观察中] {ex['reason']}｜"
                          f"复核方式: {ex['review']}")
        # 事件在修复之后 → 不豁免（照常告警）
        return False, ""
    return False, ""


def source_window_start(src, data_type, default_since_ts, now=None):
    """确定某个源的统计窗口起点

    - fixed_watching 类（已修复观察中）：用 since（换源生效时刻）作为起点
      → 只统计修复后的数据，历史失败不影响判据
    - 其它：用统一的默认窗口
    """
    ex = KNOWN_SOURCE_EXCEPTIONS.get((src, data_type)) or KNOWN_SOURCE_EXCEPTIONS.get(src)
    if ex and ex["kind"] == "fixed_watching" and ex.get("since"):
        return ex["since"]
    return default_since_ts


def in_trading_hours(now=None):
    """是否处于 A 股交易时段（09:15-15:05，真实交易日）

    行情类数据（price/minute 表、行情源）在收盘后本就不更新 ——
    凌晨或盘后检查"最近成功时间/行数增量"必然误报。
    因此行情类指标**只在交易时段内**才有意义。

    ⚠️ 2026-10-26 修复：原来用 weekday() >= 5 判周末，法定节假日会被当成交易日。
    现在走真实交易日历。
    """
    now = now or datetime.now(timezone(timedelta(hours=8)))
    if not is_trading_day(now):
        return False
    mins = now.hour * 60 + now.minute
    return (9 * 60 + 15) <= mins <= (15 * 60 + 5)


def _trading_days_elapsed(src_date_str, ref_date_str):
    """从 src_date 到 ref_date 经过了多少个交易日（不含 src 当天，含 ref 当天）。

    用途：行情源在周末/节假日不更新是正常的。用墙钟时间算"多久没成功"会
    在**下一个交易日开盘后立刻误报**（周末停更 → 周一 09:20 判定为 STALE）。
    改成按交易日计：只有"漏掉了整个交易日"才算真异常。
    """
    cal = _load_trade_calendar()
    if cal is None:
        return None
    try:
        s = datetime.strptime(src_date_str[:10], "%Y-%m-%d").date()
        r = datetime.strptime(ref_date_str[:10], "%Y-%m-%d").date()
    except (ValueError, TypeError):
        return None
    if s >= r:
        return 0
    n = 0
    d = s + timedelta(days=1)
    while d <= r:
        if d.strftime("%Y-%m-%d") in cal:
            n += 1
        d += timedelta(days=1)
    return n


# 行情源最多允许漏掉几个交易日（>0 表示上一个交易日没跑不算异常）
MARKET_SRC_MAX_MISSED_SESSIONS = 1


def log(msg):
    """写日志。

    ⚠️ 2026-12-05 修复：本函数自己写 LOG_PATH，而 systemd unit 同时配置了
       `StandardOutput=append:<同一文件>` + `StandardError=append:<同一文件>`，
       于是每一行落盘 **两次**（02:35 那个块在日志里出现两遍就是这原因）。
       排查时极易误判成"探针跑了两次 / 告警发了两次"。
       现在：只要检测到 stdout 已被重定向到本文件（systemd 场景），就只 print，
       由 systemd 负责落盘；手动运行（stdout 是终端）才自己写文件。
    """
    line = f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {msg}"
    try:
        _stdout_is_logfile = False
        try:
            _st = os.fstat(sys.stdout.fileno())
            _ft = os.stat(LOG_PATH)
            _stdout_is_logfile = (_st.st_dev, _st.st_ino) == (_ft.st_dev, _ft.st_ino)
        except Exception:
            _stdout_is_logfile = False
        if not _stdout_is_logfile:
            os.makedirs(os.path.dirname(LOG_PATH), exist_ok=True)
            with open(LOG_PATH, "a", encoding="utf-8") as f:
                f.write(line + "\n")
    except Exception:
        pass
    print(line, flush=True)


# 干跑观察期开关（评审纪律：上线前先只记录不推送）
#   PROBE_DRY_RUN=1 → 只记录判定与依据，不推飞书
#   观察满「1 个完整交易日 + 1 个非交易日 + 1 次凌晨非交易时段」且零误报后，
#   由 probe_dryrun_review.py 复核并切换为推送模式。
DRY_RUN = os.environ.get("PROBE_DRY_RUN", "1") not in ("0", "", "false", "False")


COOLDOWN_STATE_PATH = "/home/zsd/financial-data-service/logs/.notify_cooldown.json"
COOLDOWN_SECONDS = 6 * 3600  # 同指纹 6h 冷却（2026-11-26 自检修复：11-25 单日 12 条同内容告警）
# 同一条**问题**（同一源同一类故障）的重复提醒间隔。
# ⚠️ 2026-12-05 修复用户 10-26 就质疑过的"每到期一批就重新触发"：
#    旧实现按**整条消息**算指纹 → 1440 分钟滚动窗口每滑过一条新阈值，
#    消息就多一行 → 指纹变 → 冷却失效。实测 12-05 02:35/05:05/07:35/09:35
#    各推一次，内容只是问题条数 1→2→3→4，本质是同一起 zhihu 故障在刷屏。
#    改为按**问题身份**（源+故障类别，忽略分钟数/百分比/次数）去重，
#    同一问题 24h 内只提醒一次；新增的问题类型仍会立刻告警。
PROBLEM_COOLDOWN_SECONDS = 24 * 3600


def _problem_key(problem: str) -> str:
    """把一条问题描述归一成稳定的身份标识。

    目标：同一起故障无论窗口怎么滑动（分钟数/成功率/次数变化）都映射到同一个 key，
    但"换了源"或"换了故障类型"必须算新问题。

    ⚠️ 只做"数字抹平"是不够的：`源 zhihu 成功率 77.6%` 与 `源 zhihu 成功率 66.7%`
       抹平后确实同 key，但 `核心源 zhihu 最近成功在 201 分钟前` 抹平后是另一个 key，
       而它俩本质是同一起"zhihu 挂了"。所以这里按**源名 + 故障类别**显式归类。
    """
    import re as _re
    p = problem.strip()
    # 1) 重复错误 / 接口稳定返回无效内容（按 源/子类型 区分）
    m = _re.search(r"源\s+([\w/\-]+)\s+近\s*\d+\s*分钟出现\**高度重复", p)
    if m:
        return f"repeat:{m.group(1)}"
    # 2) 成功率低于阈值
    m = _re.search(r"源\s+([\w/\-]+)\s+近\s*\d+\s*分钟成功率", p)
    if m:
        return f"failrate:{m.group(1)}"
    # 3) 核心源陈旧 / 超过 N 分钟阈值
    m = _re.search(r"核心源\s+([\w/\-]+)\s+最近成功在\s*\d+\s*分钟前", p)
    if m:
        return f"stale:{m.group(1)}"
    # 4) 表行数不增长
    m = _re.search(r"表\s+([\w\-]+)\s+近\s*\d+\s*分钟新增", p)
    if m:
        return f"nogrow:{m.group(1)}"
    # 5) 业务身份重复入库
    m = _re.search(r"表\s+([\w\-]+)\s+存在重复业务身份", p)
    if m:
        return f"dup:{m.group(1)}"
    # 6) 兜底：抹平数字后取摘要（保持旧行为，至少数值波动不重复告警）
    return "misc:" + "".join("#" if ch.isdigit() else ch for ch in p)[:120]


def _problem_cooldown(problem: str, record: bool = False) -> bool:
    """单条问题的冷却闸。返回 True = 该问题在 PROBLEM_COOLDOWN_SECONDS 内已提醒过。"""
    try:
        key = "p:" + _problem_key(problem)
        now = time.time()
        try:
            with open(COOLDOWN_STATE_PATH) as f:
                state = json.load(f)
            if not isinstance(state, dict):
                state = {}
        except Exception:
            state = {}
        state = {k: v for k, v in state.items()
                 if isinstance(v, (int, float)) and now - v < 30 * 86400}
        last = state.get(key, 0)
        if not record and isinstance(last, (int, float)) and last and now - last < PROBLEM_COOLDOWN_SECONDS:
            log(f"[COOLDOWN] 同一问题 {int((now - last) / 3600)} 小时前已提醒过"
                f"（阈值 {PROBLEM_COOLDOWN_SECONDS // 3600}h），本次跳过：{_problem_key(problem)}")
            return True
        if record:
            state[key] = now
            tmp = COOLDOWN_STATE_PATH + ".tmp"
            os.makedirs(os.path.dirname(COOLDOWN_STATE_PATH), exist_ok=True)
            with open(tmp, "w") as f:
                json.dump(state, f)
            os.replace(tmp, COOLDOWN_STATE_PATH)
        return False
    except Exception as e:
        log(f"[COOLDOWN] 问题冷却判断异常（不阻塞告警）: {e}")
        return False


def _cooldown(msg, record=False):
    """同指纹冷却闸。返回 True = 应跳过（COOLDOWN_SECONDS 内发过完全相同的内容）。

    record=True 只在**确认发送成功后**调用，避免发送失败也占用冷却窗口。
    状态文件任何读写失败都不阻塞告警（fail-open）。
    """
    try:
        # 2026-11-28 自检修复：指纹先做数字归一，同条件仅数值波动（75.0%→66.7%）不再算新指纹
        _key = "".join("#" if ch.isdigit() else ch for ch in msg.strip())
        fp = hashlib.sha1(_key.encode("utf-8")).hexdigest()[:16]
        now = time.time()
        try:
            with open(COOLDOWN_STATE_PATH) as f:
                state = json.load(f)
            if not isinstance(state, dict):
                state = {}
        except Exception:
            state = {}
        state = {k: v for k, v in state.items()
                 if isinstance(v, (int, float)) and now - v < 7 * 86400}
        last = state.get(fp, 0)
        if not record and isinstance(last, (int, float)) and last and now - last < COOLDOWN_SECONDS:
            log(f"[COOLDOWN] 同指纹告警 {int((now - last) / 60)} 分钟前已发"
                f"（阈值 {COOLDOWN_SECONDS // 3600}h），本次跳过：{msg.strip().splitlines()[0][:60]}")
            return True
        if record:
            state[fp] = now
            tmp = COOLDOWN_STATE_PATH + ".tmp"
            os.makedirs(os.path.dirname(COOLDOWN_STATE_PATH), exist_ok=True)
            with open(tmp, "w") as f:
                json.dump(state, f)
            os.replace(tmp, COOLDOWN_STATE_PATH)
        return False
    except Exception as e:
        log(f"[COOLDOWN] 冷却判断异常（不阻塞告警）: {e}")
        return False


def notify(msg):
    """飞书告警（降权到 zsd：hermes 会检查自身目录属主）

    **干跑期物理上发不出去**（两道独立的锁）：
      1. DRY_RUN 为真 → 只记日志，直接返回
      2. FEISHU_TARGET 为空（干跑期不提供该环境变量）→ 直接返回
    即使有人误改了 DRY_RUN，第 2 道锁仍然拦住 —— 不依赖"记得关开关"。
    """
    if DRY_RUN:
        log(f"[DRY-RUN] 本应推送的告警（干跑观察期，未实际发送）:\n{msg}")
        return
    if not FEISHU_TARGET:
        log("[DRY-RUN] 未配置 PROBE_FEISHU_TARGET，推送目标为空，物理上无法发送（干跑观察期）")
        return
    if not os.access(HERMES_BIN, os.X_OK):
        log(f"告警发送失败：{HERMES_BIN} 不可执行")
        return
    if _cooldown(msg):
        return
    try:
        subprocess.run(
            ["/usr/bin/sudo", "-u", "zsd", "env", "HOME=/home/zsd",
             "PATH=/home/zsd/.local/bin:/usr/local/bin:/usr/bin:/bin",
             HERMES_BIN, "send", "-t", FEISHU_TARGET, msg],
            capture_output=True, text=True, timeout=40,
        )
        _cooldown(msg, record=True)
        log("已推送飞书告警")
    except Exception as e:
        log(f"告警发送异常: {e}")


def parse_ts(s):
    if not s:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.strptime(s[:26] if "." in s else s, fmt).replace(tzinfo=timezone(timedelta(hours=8)))
        except ValueError:
            continue
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00"))
    except Exception:
        return None


def _check_identity_uniqueness(cur):
    """指标 6：业务身份唯一性。返回问题描述列表（空 = 通过）。

    与"活没活"正交：重复入库会让表行数**变多**，行数增量指标因此认为更健康，
    永远发现不了。唯一性检查是唯一能看见这类静默重复的指标。
    """
    problems = []
    for table, keys in IDENTITY_UNIQUENESS_TABLES.items():
        key_expr = ", ".join(keys)
        # 身份键为 NULL 的行不能参与分组（SQLite 会把所有 NULL 归成同一组，
        # 把「缺身份的行数」误算成「重复行数」——数字会被严重放大）。
        # 缺身份的行由下面 announcement_id 空值检查单独报。
        not_null = " AND ".join(f"{k} IS NOT NULL" for k in keys)
        try:
            total = cur.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            groups = cur.execute(
                f"SELECT COUNT(*) FROM (SELECT {key_expr} FROM {table} WHERE {not_null} "
                f"GROUP BY {key_expr} HAVING COUNT(*) > 1)").fetchone()[0]
        except sqlite3.Error as e:
            log(f"  [WARN] 表 {table} 唯一性检查不可读: {e}")
            continue
        dup_rows = cur.execute(
            f"SELECT COALESCE(SUM(n - 1), 0) FROM (SELECT COUNT(*) AS n FROM {table} "
            f"WHERE {not_null} GROUP BY {key_expr} HAVING COUNT(*) > 1)").fetchone()[0]
        if dup_rows:
            problems.append(
                f"表 {table} 存在重复业务身份（{key_expr}）：{dup_rows} 行是重复副本"
                f"（总行数 {total}，重复身份组 {groups}）—— 同一实体被存了多份")
        else:
            log(f"  [OK ] {table}: 业务身份唯一（{key_expr}），总行数 {total}")
    # announcement_id 缺失：身份键空 → 去重靠不住，是退化信号
    try:
        null_ann = cur.execute(
            "SELECT COUNT(*) FROM announcement_data WHERE announcement_id IS NULL "
            "OR announcement_id = ''").fetchone()[0]
        if null_ann > ANNOUNCEMENT_ID_NULL_LIMIT:
            problems.append(
                f"announcement_data 有 {null_ann} 行缺 announcement_id（稳定身份缺失）"
                f"—— 这些行只能靠 link 去重，跨链接变体无法识别重复")
        else:
            log(f"  [OK ] announcement_data: 无缺失 announcement_id 的行")
    except sqlite3.Error as e:
        log(f"  [WARN] announcement_id 空值检查不可读: {e}")
    return problems


def _load_source_cadence(cur, cutoff):
    """source → {"cadence": 最快订阅周期(分钟), "backups": {备源名...}}

    数据来源：collection_log JOIN subscriptions（只算 enabled=1 的订阅，
    停用订阅不参与判据）。cadence 取该源下**最快**的订阅周期 —— 因为
    源级"最近成功"是所有子订阅的聚合，源整体至少要按最快的那条节奏刷新。
    """
    out = {}
    try:
        cur.execute("""
            SELECT DISTINCT cl.source, s.frequency_min, s.backup_sources
            FROM collection_log cl
            JOIN subscriptions s ON s.id = cl.subscription_id
            WHERE cl.started_at >= ? AND s.enabled = 1
        """, (cutoff,))
    except sqlite3.Error:
        return out
    for source, freq, backups in cur.fetchall():
        try:
            f = int(freq or 0)
        except (TypeError, ValueError):
            f = 0
        if f <= 0:
            continue
        rec = out.setdefault(source, {"cadence": f, "backups": set()})
        if f < rec["cadence"]:
            rec["cadence"] = f
        for b in str(backups or "").split(","):
            b = b.strip()
            if b:
                rec["backups"].add(b)
    return out


def _source_stale_threshold(src, cadence_map):
    """该源的陈旧阈值（分钟）：max(180, 最快订阅周期 × 2)。"""
    rec = cadence_map.get(src)
    if not rec:
        return ACTIVE_SOURCE_MAX_STALE_MIN
    return max(ACTIVE_SOURCE_MAX_STALE_MIN, int(rec["cadence"]) * SOURCE_CADENCE_TOLERANCE)


def _last_success_since(cur, source, since):
    """该源在 since 之后最近一次成功采集时间（本地时间串）。"""
    try:
        cur.execute(
            "SELECT MAX(started_at) FROM collection_log "
            "WHERE source = ? AND status = 'success' AND started_at >= ?",
            (source, since.strftime("%Y-%m-%d %H:%M:%S")))
        return cur.fetchone()[0]
    except sqlite3.Error:
        return None


def _backup_covered(cur, src, cadence_map, now, thr):
    """主源超期但**备源**在阈值内成功 → 返回备源名（视为已覆盖，不算 STALE）。

    备源关系来自 subscriptions.backup_sources（真实配置，不是猜的）。
    """
    rec = cadence_map.get(src) or {}
    for b in sorted(rec.get("backups") or ()):
        if b == src:
            continue
        if _last_success_since(cur, b, now - timedelta(minutes=thr)):
            return b
    return None


def _failure_breakdown(hours=24, topn=3):
    """近 N 小时失败分布（source/data_type/错误摘要），供告警自带定性依据。

    为什么需要：告警曾连续 4 次用「非交易日部分源会失败属正常」套话解释交易日异常。
    定性必须来自 collection_log 实测数据，不能来自会话临场话术。
    查询失败一律 fail-open（返回说明串），不阻塞告警。
    """
    try:
        con = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True, timeout=10)
        cur = con.cursor()
        since = (datetime.now() - timedelta(hours=hours)).strftime("%Y-%m-%d %H:%M:%S")
        cur.execute("""
            SELECT source, data_type, error_message, COUNT(*) AS n
            FROM collection_log
            WHERE started_at >= ? AND status='failed'
            GROUP BY source, data_type, error_message
            ORDER BY n DESC LIMIT ?
        """, (since, topn))
        rows = cur.fetchall()
        cur.execute("SELECT COUNT(*) FROM collection_log WHERE started_at >= ? AND status='failed'",
                    (since,))
        tot = cur.fetchone()[0] or 0
        con.close()
    except sqlite3.Error as e:
        return f"失败分布查询失败({e})"
    if not rows:
        return f"近{hours}h collection_log 无失败记录"
    parts = []
    for src, dt, err, n in rows:
        err = (err or "无错误信息").replace("\n", " ")[:40]
        parts.append(f"{src}/{dt} ×{n}「{err}」")
    return f"近{hours}h 失败 {tot} 次，分布: " + "；".join(parts)


def main():
    problems = []
    now = datetime.now(timezone(timedelta(hours=8)))
    log(f"--- 模式: {'干跑观察期(不推送)' if DRY_RUN else '推送模式'} ---")
    trading_day = is_trading_day(now)
    selfcheck_trading_day(now)
    selfcheck_exceptions(now)
    market_open = in_trading_hours(now)
    log(f"--- 交易日: {'是' if trading_day else '否'} | "
        f"交易时段内: {'是' if market_open else '否（非交易时段放宽行情类指标）'} ---")

    if not os.path.exists(DB_PATH):
        log(f"FAIL: 数据库不存在 {DB_PATH}")
        notify(f"【8084 行情数据新鲜度告警】数据库不存在：{DB_PATH}")
        return 1

    try:
        con = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True, timeout=10)
        cur = con.cursor()

        # ---- 指标 1：各活跃源最近成功时间 ----
        cutoff = (now - timedelta(hours=24)).strftime("%Y-%m-%d %H:%M:%S")
        cur.execute("""
            SELECT source, MAX(started_at) FROM collection_log
            WHERE started_at >= ? AND status='success'
            GROUP BY source
        """, (cutoff,))
        fresh = {r[0]: r[1] for r in cur.fetchall()}

        cur.execute("""
            SELECT DISTINCT source FROM collection_log WHERE started_at >= ?
        """, (cutoff,))
        active = [r[0] for r in cur.fetchall() if r[0] != "chain"]

        # 2026-11-12 phase6：按订阅 cadence 推导每个源的陈旧阈值（修 daily/weekly 假 STALE）
        cadence_map = _load_source_cadence(cur, cutoff)

        log(f"--- 活跃源 {len(active)} 个，近24h有成功记录的 {len(fresh)} 个 ---")
        for src in sorted(active):
            last = fresh.get(src)
            ts = parse_ts(last)
            is_market_src = src in MARKET_SOURCES
            thr = _source_stale_threshold(src, cadence_map)
            if ts is None:
                # 近 24h 内无成功记录
                skip_alert = (not market_open) and is_market_src
                if thr > 1440 and not is_market_src:
                    # ⚠️ 2026-11-12：daily/weekly 源 24h 内无成功是**正常**的
                    # （hkex_enhanced/news_aggregator/csindex）—— 回查 thr 窗口再判，
                    # 避免把日更源误报成故障源。
                    last2 = _last_success_since(cur, src, now - timedelta(minutes=thr))
                    ts2 = parse_ts(last2)
                    if ts2 is not None:
                        age2 = (now - ts2).total_seconds() / 60
                        log(f"  [OK ] {src}: 最近成功 {last2}（{age2:.0f} 分钟前，"
                            f"日/周频源阈值 {thr} 分钟）")
                        continue
                    log(f"  [WARN] 源 {src}: 近 {thr} 分钟（日/周频阈值）无成功记录")
                    if src in CORE_SOURCES:
                        problems.append(f"核心源 {src} 近 {thr} 分钟无任何成功采集")
                    continue
                log(f"  [{'WARN(非交易日-忽略)' if skip_alert else 'WARN'}] 源 {src}: 近24h无成功记录")
                if src in CORE_SOURCES and not skip_alert:
                    problems.append(f"核心源 {src} 近 24 小时无任何成功采集")
                continue
            age_min = (now - ts).total_seconds() / 60
            # ⚠️ 2026-10-26 修复：行情源的"多久没成功"按**交易日**算，不按墙钟。
            #    周末/节假日停更是正常的 —— 用墙钟会在下一个交易日开盘瞬间误报
            #    （例：sina 周五 14:50 最后成功 → 周一 09:20 被判 STALE 639 分钟）。
            #    规则：漏掉的交易日数 > MARKET_SRC_MAX_MISSED_SESSIONS 才算异常。
            missed = None
            if is_market_src:
                missed = _trading_days_elapsed(last, now.strftime("%Y-%m-%d"))
            if missed is not None:
                # 有交易日历：用交易日判据
                if missed > MARKET_SRC_MAX_MISSED_SESSIONS:
                    mark = "STALE"
                    if src in CORE_SOURCES:
                        problems.append(
                            f"核心源 {src} 已漏掉 {missed} 个交易日未成功采集"
                            f"（最后一次成功 {last}）")
                else:
                    mark = "OK " if age_min <= ACTIVE_SOURCE_MAX_STALE_MIN else "OK(跨交易日-容忍)"
                log(f"  [{mark}] {src}: 最近成功 {last}（{age_min:.0f} 分钟前，"
                    f"漏掉 {missed} 个交易日）")
                continue
            # 非行情源（新闻/社区等，7×24 运行）：按墙钟
            skip_alert = (not market_open) and is_market_src
            mark = "OK "
            if age_min > thr:
                # ⚠️ 2026-11-12：阈值改为按订阅 cadence 推导（daily/weekly 源不再假 STALE）
                covered = _backup_covered(cur, src, cadence_map, now, thr)
                if covered:
                    mark = "OK(备源已覆盖)"
                    log(f"  [OK(备源已覆盖)] {src}: 主源已 {age_min:.0f} 分钟未成功，"
                        f"但备源 {covered} 在 {thr} 分钟内成功")
                else:
                    mark = "STALE(非交易日-忽略)" if skip_alert else "STALE"
                    if src in CORE_SOURCES and not skip_alert:
                        problems.append(
                            f"核心源 {src} 最近成功在 {age_min:.0f} 分钟前"
                            f"（超过 {thr} 分钟阈值）")
            log(f"  [{mark}] {src}: 最近成功 {last}（{age_min:.0f} 分钟前，阈值 {thr} 分钟）")

        # ---- 指标 2：近 1 小时失败率（全局，仅参考） ----
        w = (now - timedelta(minutes=FAIL_RATE_WINDOW_MIN)).strftime("%Y-%m-%d %H:%M:%S")
        cur.execute("""
            SELECT status, COUNT(*) FROM collection_log
            WHERE started_at >= ? AND source != 'chain'
            GROUP BY status
        """, (w,))
        counts = {r[0]: r[1] for r in cur.fetchall()}
        total = sum(counts.values())
        fails = counts.get("failed", 0)
        rate = (fails / total) if total else 0
        log(f"--- 近{FAIL_RATE_WINDOW_MIN}分钟(全局参考): 总计 {total} 条, 失败 {fails} 条, 失败率 {rate:.1%} ---")
        if total >= 5 and rate > FAIL_RATE_THRESHOLD:
            problems.append(
                f"近 {FAIL_RATE_WINDOW_MIN} 分钟采集失败率 {rate:.1%}"
                f"（{fails}/{total}），超过 {FAIL_RATE_THRESHOLD:.0%} 阈值")

        # ---- 指标 2b：按 source 分组的失败率（评审盲点 1：全局混合会被稀释）----
        # 全局失败率被成功的大头稀释：eastmoney_em 某小时 3 次全失败，
        # 混进 107 条里就变成 0.9%，完全看不见。必须按源单独算。
        # 用 24h 窗口：低频源每小时仅 1~4 条，1h 窗口样本永远不够。
        ws = (now - timedelta(minutes=PER_SOURCE_WINDOW_MIN)).strftime("%Y-%m-%d %H:%M:%S")
        cur.execute("""
            SELECT source,
                   SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END) AS f,
                   COUNT(*) AS t
            FROM collection_log
            WHERE started_at >= ? AND source != 'chain'
            GROUP BY source
        """, (ws,))
        log(f"--- 近{PER_SOURCE_WINDOW_MIN}分钟 按源分组 ---")
        for src, f_cnt, t_cnt in cur.fetchall():
            f_cnt = f_cnt or 0
            t_cnt = t_cnt or 0
            # 时段受限的源（time_windowed）：**只统计交易时段内的样本**。
            # 盘后失败是预期行为（东财收盘后断连），混进分母会把正常状态
            # 算成故障（2026-11-12 实测：混入后成功率 12.3%，实际盘中
            # 只有 38.9%，其余全是盘后预期失败）。
            ex0 = KNOWN_SOURCE_EXCEPTIONS.get(src)
            if ex0 and ex0["kind"] == "time_windowed":
                cur.execute("""
                    SELECT SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END), COUNT(*)
                    FROM collection_log
                    WHERE started_at >= ? AND source = ?
                      AND date(started_at) IN (%s)
                      AND time(started_at) >= '09:15:00' AND time(started_at) <= '15:05:00'
                """ % ",".join("'%s'" % d for d in sorted(_load_trade_calendar() or [])),
                    (ws, src))
                tf, tt = cur.fetchone()
                tf, tt = tf or 0, tt or 0
                if tt > 0:
                    log(f"  · {src}: 时段受限源，只看交易时段内样本：{tt} 条（原窗口 {t_cnt} 条）")
                    f_cnt, t_cnt = tf, tt
            # 时段受限源只统计盘中样本 → 样本天然更少，门槛单独放宽
            min_samples = PER_SOURCE_MIN_SAMPLES
            if ex0 and ex0["kind"] == "time_windowed":
                min_samples = PER_SOURCE_MIN_SAMPLES_TIME_WINDOWED
            if t_cnt < min_samples:
                log(f"  [样本不足] {src}: {f_cnt}/{t_cnt}（样本<{min_samples}，不判）")
                continue
            succ_rate = 1 - (f_cnt / t_cnt)
            # 已知受限源：按类别判断是否豁免（时段受限在交易时段内不豁免）
            exempt, note = exception_applies(src, "per_source_failure_rate", now=now)
            if exempt:
                log(f"  {note} —— 本窗口 {f_cnt}/{t_cnt} 失败（豁免，不计告警）")
                continue
            if src in KNOWN_SOURCE_EXCEPTIONS:
                log(f"  [已知受限源·本次不豁免] {src}: {f_cnt}/{t_cnt} 失败 "
                    f"({KNOWN_SOURCE_EXCEPTIONS[src]['kind']})")
            if succ_rate < PER_SOURCE_SUCCESS_RATE_THRESHOLD:
                log(f"  [FAIL] {src}: 成功率 {succ_rate:.1%}（{f_cnt}/{t_cnt} 失败）")
                problems.append(
                    f"源 {src} 近 {PER_SOURCE_WINDOW_MIN} 分钟成功率 {succ_rate:.1%}"
                    f"（{f_cnt}/{t_cnt} 失败），低于 {PER_SOURCE_SUCCESS_RATE_THRESHOLD:.0%} 阈值")
            else:
                log(f"  [OK] {src}: 成功率 {succ_rate:.1%}（{f_cnt}/{t_cnt} 失败）")

        # ---- 指标 5：重复错误率（评审盲点 3：静默失败最有效的特征签名）----
        # 同一 (source, data_type) 的失败 error_message 高度重复
        # → 接口**稳定返回无效内容**，不是网络抖动。
        # 实测：estimate_nav 504 次一字不差、eastmoney_em 31/31、xueqiu 16/16
        wr = (now - timedelta(minutes=REPEAT_ERROR_WINDOW_MIN)).strftime("%Y-%m-%d %H:%M:%S")
        # ⚠️ 这里**包含 chain**：chain 是降级链，chain/estimate_nav 重复失败
        #    表示"该 data_type 的整条链路全挂"，是最重要的信号之一。
        cur.execute("""
            SELECT source, data_type, error_message, COUNT(*) AS n,
                   MIN(started_at) AS first_at, MAX(started_at) AS last_at
            FROM collection_log
            WHERE started_at >= ? AND status='failed'
              AND error_message IS NOT NULL AND error_message != ''
            GROUP BY source, data_type, error_message
            HAVING n >= ?
            ORDER BY n DESC
        """, (wr, REPEAT_ERROR_MIN_COUNT))
        repeat_rows = cur.fetchall()
        if repeat_rows:
            log(f"--- 重复错误（近{REPEAT_ERROR_WINDOW_MIN}分钟，同一错误出现>={REPEAT_ERROR_MIN_COUNT}次）---")
            for src, dt, err_msg, n, first_at, last_at in repeat_rows:
                cur.execute("""
                    SELECT COUNT(*) FROM collection_log
                    WHERE started_at >= ? AND status='failed' AND source=? AND data_type=?
                """, (wr, src, dt))
                tot_f = cur.fetchone()[0] or 0
                # 时段受限的源：重复错误也要**只看交易时段内**。
                # 盘后每次都失败 → 同一错误重复 N 次是**预期行为**，
                # 不是"接口稳定返回无效内容"（那才是真故障的特征）。
                ex_r = KNOWN_SOURCE_EXCEPTIONS.get((src, dt)) or KNOWN_SOURCE_EXCEPTIONS.get(src)
                if ex_r and ex_r["kind"] == "time_windowed":
                    cur.execute("""
                        SELECT COUNT(*) FROM collection_log
                        WHERE started_at >= ? AND status='failed' AND source=? AND data_type=?
                          AND date(started_at) IN (%s)
                          AND time(started_at) >= '09:15:00' AND time(started_at) <= '15:05:00'
                    """ % ",".join("'%s'" % d for d in sorted(_load_trade_calendar() or [])),
                        (wr, src, dt))
                    tot_f = cur.fetchone()[0] or 0
                    if tot_f == 0:
                        log(f"  [已知时段受限] {src}/{dt}: 重复失败全部发生在非交易时段 → 预期行为，不告警")
                        continue
                    cur.execute("""
                        SELECT COUNT(*) FROM collection_log
                        WHERE started_at >= ? AND status='failed' AND source=? AND data_type=?
                          AND error_message = ?
                          AND date(started_at) IN (%s)
                          AND time(started_at) >= '09:15:00' AND time(started_at) <= '15:05:00'
                    """ % ",".join("'%s'" % d for d in sorted(_load_trade_calendar() or [])),
                        (wr, src, dt, err_msg))
                    n = cur.fetchone()[0] or 0
                    log(f"  · {src}/{dt}: 时段受限源，只看交易时段内重复：{n}/{tot_f} 次")
                    # 受限后的计数可能远小于原始 HAVING 门槛（原始是全窗口计数）
                    # → 必须**重新过最小次数门槛**，否则 1 次失败会被判成"100% 重复"
                    if n < REPEAT_ERROR_MIN_COUNT:
                        log(f"  [样本不足] {src}/{dt}: 交易时段内重复 {n} 次"
                            f"（<{REPEAT_ERROR_MIN_COUNT}，不判）")
                        continue
                ratio = (n / tot_f) if tot_f else 0
                if ratio < REPEAT_ERROR_MIN_RATIO:
                    continue
                # fixed_watching（已修复）：只统计修复生效之后的失败，
                # 修复前的历史失败不参与判据（随窗口自然消失）
                ex = KNOWN_SOURCE_EXCEPTIONS.get((src, dt)) or KNOWN_SOURCE_EXCEPTIONS.get(src)
                if ex and ex["kind"] == "fixed_watching" and ex.get("since"):
                    since_ts = ex["since"]
                    cur.execute("""
                        SELECT COUNT(*) FROM collection_log
                        WHERE started_at >= ? AND status='failed'
                          AND source=? AND data_type=?
                          AND error_message IS NOT NULL AND error_message != ''
                    """, (since_ts, src, dt))
                    tot_after = cur.fetchone()[0] or 0
                    cur.execute("""
                        SELECT COUNT(*) FROM collection_log
                        WHERE started_at >= ? AND status='failed'
                          AND source=? AND data_type=?
                          AND error_message IS NOT NULL AND error_message != ''
                    """, (since_ts, src, dt))
                    n_after = cur.fetchone()[0] or 0
                    if n_after < REPEAT_ERROR_MIN_COUNT:
                        log(f"  [已修复·观察中] {src}/{dt}: 换源后同类错误 {n_after} 次"
                            f"（<{REPEAT_ERROR_MIN_COUNT}，历史 {n} 次已随窗口滚出）→ 不告警")
                        continue
                    n, tot_f = n_after, tot_after
                    ratio = (n / tot_f) if tot_f else 0
                    if ratio < REPEAT_ERROR_MIN_RATIO:
                        continue
                # 已知受限源：按类别判断（已修复只豁免换源前的事件）
                exempt, note = exception_applies(src, "repeat_error_rate",
                                                event_ts=wr, now=now, data_type=dt)
                if exempt:
                    log(f"  {note} —— {src}/{dt} 重复 {n}/{tot_f} 次（豁免，不计告警）")
                    continue
                if src in KNOWN_SOURCE_EXCEPTIONS:
                    log(f"  [已知受限源·本次不豁免] {src}/{dt}: 重复 {n}/{tot_f} 次 "
                        f"({KNOWN_SOURCE_EXCEPTIONS[src]['kind']})")
                short = (err_msg or "")[:80]
                log(f"  [REPEAT] {src}/{dt}: 同一错误 {n}/{tot_f} 次（{ratio:.0%} 重复）")
                problems.append(
                    f"源 {src}/{dt} 近 {REPEAT_ERROR_WINDOW_MIN} 分钟出现**高度重复的同一错误** "
                    f"{n}/{tot_f} 次（{ratio:.0%}）→ 接口稳定返回无效内容，非网络抖动。"
                    f"错误摘要: {short}")
        else:
            log(f"--- 重复错误: 无（近{REPEAT_ERROR_WINDOW_MIN}分钟无同一错误出现>={REPEAT_ERROR_MIN_COUNT}次）---")

        # ---- 指标 3：核心表行数增量 ----
        # ⚠️ news_data 不用行数判存活（UNIQUE 去重 → 采集成功但行数不涨是常态），
        #    改由指标 4（新闻采集器成功次数）负责。行数仅作参考打印。
        for tbl in CORE_TABLES:
            try:
                cur.execute(f"SELECT COUNT(*) FROM {tbl}")
                now_n = cur.fetchone()[0]
            except sqlite3.Error as e:
                log(f"  [WARN] 表 {tbl} 不可读: {e}")
                continue
            # ⚠️ 时间基准：表的 updated_at 用 SQLite DEFAULT CURRENT_TIMESTAMP → **UTC**；
            #    而 collection_log.started_at 是应用写入的**本地时间**。两者差 8 小时，
            #    混用会导致永远查不到增量。表一律用 SQLite 内部函数算窗口，保证同基准。
            cur.execute(f"""
                SELECT COUNT(*) FROM {tbl}
                WHERE updated_at >= datetime('now', ?)
            """, (f"-{FAIL_RATE_WINDOW_MIN} minutes",))
            grew = cur.fetchone()[0]
            if tbl in NEWS_TABLES:
                # 新闻表：只打印，不告警
                log(f"  [INFO] {tbl}: 总行数 {now_n}, 近{FAIL_RATE_WINDOW_MIN}分钟新增 {grew}"
                    f"（不作为判据，见指标 4）")
                continue
            # 非交易日的行情表不增长是正常的（周末无新行情）
            skip_alert = (not market_open) and (tbl in MARKET_TABLES)
            log(f"  [{'OK ' if grew >= MIN_ROW_GROWTH else ('NO-GROW(非交易日-忽略)' if skip_alert else 'NO-GROW')}] {tbl}: "
                f"总行数 {now_n}, 近{FAIL_RATE_WINDOW_MIN}分钟新增 {grew}")
            if grew < MIN_ROW_GROWTH and not skip_alert:
                problems.append(
                    f"表 {tbl} 近 {FAIL_RATE_WINDOW_MIN} 分钟新增 {grew} 行（低于 {MIN_ROW_GROWTH}），数据可能已停止写入")

        # ---- 指标 6：业务身份唯一性（重复入库检测）----
        log("--- 业务身份唯一性（重复入库检测）---")
        problems.extend(_check_identity_uniqueness(cur))

        # ---- 指标 4：新闻类采集器成功次数（news_data 的真实存活判据）----
        nw = (now - timedelta(minutes=NEWS_COLLECTOR_WINDOW_MIN)).strftime("%Y-%m-%d %H:%M:%S")
        marks = ",".join("?" * len(NEWS_SOURCES))
        cur.execute(f"""
            SELECT source, COUNT(*), MAX(started_at) FROM collection_log
            WHERE started_at >= ? AND status='success' AND source IN ({marks})
            GROUP BY source
        """, (nw, *sorted(NEWS_SOURCES)))
        news_stats = {r[0]: (r[1], r[2]) for r in cur.fetchall()}
        news_total = sum(v[0] for v in news_stats.values())
        log(f"--- 近{NEWS_COLLECTOR_WINDOW_MIN}分钟新闻类采集成功 {news_total} 次 ---")
        for src in sorted(NEWS_SOURCES):
            cnt, last = news_stats.get(src, (0, None))
            log(f"  [{'OK ' if cnt >= NEWS_COLLECTOR_MIN_SUCCESS else 'NO-SUCCESS'}] {src}: "
                f"成功 {cnt} 次, 最近 {last or '无'}")
        if news_total < NEWS_COLLECTOR_MIN_SUCCESS:
            problems.append(
                f"新闻类采集器近 {NEWS_COLLECTOR_WINDOW_MIN} 分钟成功 0 次"
                f"（rss/zhihu/news_aggregator/sina 全静默），新闻采集链路可能已断")
        elif news_total < 3:
            # 有成功但极少：只是提示，不进 problems
            log(f"  [INFO] 新闻采集成功次数偏低（{news_total}），可能是安静时段")

        con.close()
    except sqlite3.Error as e:
        log(f"FAIL: 数据库查询错误 {e}")
        notify(f"【8084 行情数据新鲜度告警】数据库查询失败：{e}")
        return 1

    if problems:
        log(f"=== 检测到 {len(problems)} 个问题 ===")
        for p in problems:
            log(f"  - {p}")
        # 按问题身份去重：只推「24h 内没提醒过」的问题，避免滚动窗口滑动导致
        # 同一起故障反复刷屏（用户 10-26 质疑、12-05 复现的 bug）。
        fresh = [p for p in problems if not _problem_cooldown(p)]
        if not fresh:
            log(f"[COOLDOWN] {len(problems)} 个问题均已在 24h 内提醒过，本次不推送")
            return 0
        skipped = len(problems) - len(fresh)
        head = "【8084 行情数据新鲜度告警】"
        if skipped:
            head += f"（另有 {skipped} 条同类问题 24h 内已提醒过，不重复推送）"
        # 定性写死在脚本里、依据取自 collection_log 实测：禁止会话临场套话。
        td = "交易日" if is_trading_day() else "非交易日"
        notify(head + "\n" +
               "\n".join(f"· {p}" for p in fresh) +
               f"\n采集周期约 5 分钟；今日={td}；{_failure_breakdown()}\n详见 {LOG_PATH}")
        # 推送成功后登记，失败(DRY_RUN/无目标)也登记——否则每 30 分钟重试同一条
        for p in fresh:
            _problem_cooldown(p, record=True)
        return 1

    log("=== 全部指标正常 ===")
    return 0


if __name__ == "__main__":
    sys.exit(main())
