#!/usr/bin/env python3
"""
增强型社区/新闻采集器
- 东方财富搜索API：个股新闻（支持港股/A股/美股）
- 雪球热帖：via akshare stock_hot_tweet_xq / stock_hot_follow_xq
- 东方财富股吧：via akshare stock_comment_em（A股评级）
"""

import sys
import os
import json
import asyncio
import re
import requests
# ── IPv6 出口修复（2026-11-03 运维手定位）─────────────────────────────────
# 根因：push2/push2delay/push2his 的 AAAA 指向 Azure Traffic Manager 边缘，
# 从本机走 IPv6 全部 SSL EOF（IPv4 同域名 200 稳定）；urllib3 按 getaddrinfo
# 顺序优先 IPv6 → 55 连败、12 小时断更。运维手实测 HAS_IPV6=False 后
# 三个域全部 200。这里在**模块加载时**统一关闭 urllib3 的 IPv6 依赖——
# 采集器所有 requests 调用都经过本模块，一处生效。
# （不用 /etc/gai.conf 系统级改优先——那影响全机服务，运维侧明确不建议。）
import urllib3.util.connection as _u3conn
_u3conn.HAS_IPV6 = False
from typing import Dict, List, Any, Optional
from datetime import datetime, timezone, timedelta
import logging

TZ = timezone(timedelta(hours=8))

def now_tz():
    return datetime.now(TZ)


from .base import BaseCollector, CollectResult

logger = logging.getLogger(__name__)


class CommunityEnhancedCollector(BaseCollector):
    """增强型社区/新闻采集器"""

    def __init__(self, rate_limit_per_minute: int = 30):
        BaseCollector.__init__(self, rate_limit_per_minute)
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Accept": "*/*",
            "Accept-Language": "zh-CN,zh;q=0.9",
        })
        # ⚠️ 2026-10-26 修复（两轮迭代后的最终形态）
        #
        # 【真根因】东财 push2delay 在**收盘后（15:00 之后）对本机 IP 主动断连**：
        #     RemoteDisconnected('Remote end closed connection without response')
        #   实测证据（2026-10-26）：
        #     盘中 11:31-15:00 → 12 次采集，**12 成功 0 失败**，平均耗时 4.2s
        #     收盘后 15:00-22:15 → 21 次采集，**1 成功 20 失败**，平均耗时 69.9s
        #     22:15 用**独立进程**复测 → 三个接口**全部失败**（20.6/19.9/24.2s）
        #   → 与进程存活时长、keep-alive 空闲、并发、headers、DNS **全都无关**，
        #     是**时段性风控**。此前所有"进程外 100% 成功"的对照实验都恰好在盘中做，故被误导。
        #
        # 【配套措施 1】订阅层加 trading_hours_only=1（2026-10-26）
        #   主力资金榜/板块资金流都是**日内数据**，收盘后数值不再变化 → 收盘后采集
        #   既无意义、又必然撞上风控断连。已在 subscriptions 表对 id 42/43/44 设置。
        #
        # 【配套措施 2】重试收敛到**单层**（本段）
        #   第一版给 urllib3 配了 Retry(total=3, connect=3, read=3)，同时应用层
        #   _get_with_backoff 又有 max_retries=3 → **两层相乘 = 最多 12 次请求**，
        #   收盘后失败时单次采集耗时飙到 69.9s（最大 98.6s），会拖垮 60s tick。
        #   现在 urllib3 层**不重试**（total=0），只由应用层 _get_with_backoff 控制
        #   （max_retries=3，退避 1/2/4s）→ 最坏 5+1+5+2+5+4 = 22s。
        #   "重试时重建连接"的效果依然成立：urllib3 会把断连的连接标记为坏并丢弃，
        #   下一次 session.get() 会新建连接。
        try:
            from requests.adapters import HTTPAdapter
            from urllib3.util.retry import Retry
            retry = Retry(
                total=0, connect=0, read=0,      # ← 单层重试：全部交给应用层
                backoff_factor=0.5,
                status_forcelist=(429, 500, 502, 503, 504),
                allowed_methods=None,
                raise_on_status=False,
            )
            adapter = HTTPAdapter(max_retries=retry, pool_connections=4, pool_maxsize=4)
            self.session.mount("https://", adapter)
            self.session.mount("http://", adapter)
        except Exception as e:  # 兜底：Retry 不可用时不影响原有行为
            self.logger = logging.getLogger(__name__)
            self.logger.warning(f"配置 Session Retry 失败（沿用默认）: {e}")
        self.logger = logging.getLogger(__name__)

    # ========== 东方财富搜索API ==========
    
    def _fetch_em_stock_news(self, symbol: str, page_size: int = 10) -> Optional[List[Dict[str, Any]]]:
        """
        通过东方财富搜索API获取个股新闻
        支持：A股代码(600519)、港股代码(03690)
        """
        try:
            # 港股代码去掉 hk 前缀
            code = symbol.upper().replace("HK", "")
            
            url = "https://search-api-web.eastmoney.com/search/jsonp"
            param_obj = {
                "uid": "",
                "keyword": code,
                "type": ["cmsArticleWebOld"],
                "client": "web",
                "clientType": "web",
                "clientVersion": "curr",
                "param": {
                    "cmsArticleWebOld": {
                        "searchScope": "default",
                        "sort": "default",
                        "pageIndex": 1,
                        "pageSize": page_size,
                        "preTag": "",
                        "postTag": ""
                    }
                }
            }
            params = {
                "cb": "jQuery",
                "param": json.dumps(param_obj, ensure_ascii=False)
            }
            
            resp = self.session.get(
                url, params=params,
                headers={"Referer": "https://so.eastmoney.com/"},
                timeout=10
            )
            if resp.status_code != 200:
                self.logger.warning(f"_fetch_em_stock_news({symbol}) HTTP {resp.status_code}")
                return None
            
            # 解析 JSONP
            m = re.search(r'jQuery\((.*)\)', resp.text, re.DOTALL)
            if not m:
                self.logger.warning(f"_fetch_em_stock_news({symbol}) JSONP解析失败")
                return None
            
            data = json.loads(m.group(1))
            articles = data.get("result", {}).get("cmsArticleWebOld", [])
            
            if not articles:
                self.logger.info(f"_fetch_em_stock_news({symbol}) 无新闻结果")
                return []
            
            news_list = []
            for item in articles:
                # 清理 HTML 标签
                title = re.sub(r'<[^>]+>', '', item.get("title", ""))
                content = re.sub(r'<[^>]+>', '', item.get("content", ""))
                news_list.append({
                    "title": title,
                    "summary": content[:200],
                    "url": item.get("url", ""),
                    "source": item.get("mediaName", ""),
                    "published": item.get("date", ""),
                    "em_code": item.get("code", ""),
                })
            
            self.logger.info(f"_fetch_em_stock_news({symbol}) 获取 {len(news_list)} 条新闻")
            return news_list
            
        except Exception as e:
            self.logger.warning(f"_fetch_em_stock_news({symbol}) 异常: {e}")
            return None

    # ========== 雪球热帖 ==========
    #
    # ⚠️ 2026-10-26 起**暂停使用**（订阅 id=38 "雪球热帖" 已置 enabled=0，**代码保留**）
    #
    # 原因：**阿里云 WAF 的 JS 挑战**，不是交易日问题、也不是接口下线。
    #   实测证据：
    #     - xueqiu.com/service/v5/stock/screener/screen → **302** 跳 g.alicdn.com/.../antidom.js
    #     - akshare 的 stock_hot_tweet_xq / stock_hot_follow_xq / stock_hot_deal_xq
    #       全部抛 JSONDecodeError（返回的根本不是 JSON）
    #     - 访问首页能拿到 200，但**不下发 xq_a_token**（cookie 为空）→ 带 cookie 仍 302
    #     - 其它端点：/hq → 302；statuses/hot/listV2.json → HTTP 200 但内容是
    #       WAF 挑战页（aliyun_waf_aa）→ curl 全部无法绕过
    #   → 需要真实浏览器执行 JS 挑战才能通过，requests 层无解。
    #
    # 停用理由：Hermes 的 cron 实际查询的是 `community_data` 里的 `zhihu_hot`
    #   （活跃，11826 条），**并不使用雪球**；雪球最后一条成功数据是 2026-09-17
    #   （已坏 39 天），每 120 分钟白跑一次纯失败。
    #
    # 将来若要恢复，优先级：
    #   1) 用户从浏览器提供雪球 Cookie（xq_a_token）
    #      —— Hermes skill skills/financial/financial-news-aggregator/SKILL.md 有取法
    #   2) 改用 playwright（playwright 1.64.1 + chromium 二进制已在 venv 与 ~/.cache 里）
    # 恢复时记得把 subscriptions.id=38 的 enabled 改回 1。

    def _fetch_xueqiu_hot_tweets(self) -> Optional[List[Dict[str, Any]]]:
        """通过 akshare 获取雪球热帖（不需要 token）"""
        try:
            import akshare as ak
            df = ak.stock_hot_tweet_xq()
            if df.empty:
                return []
            
            tweets = []
            for _, row in df.iterrows():
                tweets.append({
                    "symbol": str(row.get("股票代码", "")),
                    "name": str(row.get("股票简称", "")),
                    "follow_count": float(row.get("关注", 0)),
                    "price": float(row.get("最新价", 0)),
                    "source": "xueqiu_hot_tweet",
                })
            
            self.logger.info(f"_fetch_xueqiu_hot_tweets 获取 {len(tweets)} 条热帖")
            return tweets
            
        except Exception as e:
            self.logger.warning(f"_fetch_xueqiu_hot_tweets 异常: {e}")
            return None

    def _fetch_xueqiu_hot_follow(self) -> Optional[List[Dict[str, Any]]]:
        """通过 akshare 获取雪球热关注"""
        try:
            import akshare as ak
            df = ak.stock_hot_follow_xq()
            if df.empty:
                return []
            
            items = []
            for _, row in df.iterrows():
                items.append({
                    "symbol": str(row.get("股票代码", "")),
                    "name": str(row.get("股票简称", "")),
                    "follow_count": float(row.get("关注", 0)),
                    "price": float(row.get("最新价", 0)),
                    "source": "xueqiu_hot_follow",
                })
            
            self.logger.info(f"_fetch_xueqiu_hot_follow 获取 {len(items)} 条热关注")
            return items
            
        except Exception as e:
            self.logger.warning(f"_fetch_xueqiu_hot_follow 异常: {e}")
            return None

    def _fetch_xueqiu_hot_deal(self) -> Optional[List[Dict[str, Any]]]:
        """通过 akshare 获取雪球热交易"""
        try:
            import akshare as ak
            df = ak.stock_hot_deal_xq()
            if df.empty:
                return []

            items = []
            for _, row in df.iterrows():
                items.append({
                    "symbol": str(row.get("股票代码", "")),
                    "name": str(row.get("股票简称", "")),
                    "follow_count": float(row.get("关注", 0)),
                    "price": float(row.get("最新价", 0)),
                    "source": "xueqiu_hot_deal",
                })

            self.logger.info(f"_fetch_xueqiu_hot_deal 获取 {len(items)} 条热交易")
            return items

        except Exception as e:
            self.logger.warning(f"_fetch_xueqiu_hot_deal 异常: {e}")
            return None

    # ========== 主力资金榜 / 板块资金流 (mcp-eastmoney 同源 API) ==========

    def _get_with_backoff(self, url: str, headers=None, timeout=10, max_retries=3):
        """GET 请求 + 指数退避重试 (针对 EM push2 IP 封禁)

        pitfall 2026-07-29: 这是同步实现, 必须在 async handler 里通过
        `await asyncio.to_thread(self._get_with_backoff, ...)` 调用,
        否则 `time.sleep` + `requests.get` 会阻塞整个 aiohttp 事件循环,
        进而引发 8084 hang (recv_q 累积 478 = 死锁强证据)。
        同步入口本身保留便于 unit-test 单独跑。

        ⚠️ 2026-10-26（Chief 要求）：**按交易时段区分是否重试**。
        东财在 15:00 收盘后对**本机 IP 主动断连**（实测：盘中 12 成功/0 失败，
        收盘后 1 成功/20 失败；独立进程复测同样失败）。资金流是**日内数据**，
        收盘后源本来就不可用，重试只是白等 —— 反而把耗时从 4s 拖到 46s（最大 98s），
        拖垮 60s 的 scheduler tick。
        所以：**交易时段内重试**（修真实的连接劣化），**非交易时段不重试**（源不可用，快速失败）。
        交易时段判定用 Scheduler._is_trading_hours（交易日 ∧ 交易时段双维度）。
        """
        import time as _time
        # 交易时段判定（不实例化 Scheduler —— 那会连库；这里直接用 datetime）
        # 交易日 ∧ 交易时段（09:30-11:30, 13:00-15:00）
        now = datetime.now(TZ) if 'TZ' in globals() else datetime.now(timezone(timedelta(hours=8)))
        hour, minute = now.hour, now.minute
        trading = (
            now.weekday() < 5
            and ((hour == 9 and minute >= 30) or (10 <= hour < 11) or
                 (hour == 11 and minute < 30) or (13 <= hour < 15))
        )
        # 非交易时段（收盘后/午休/周末）→ 重试归零，快速失败（源不可用，别白等）
        # 否则东财收盘后断连会让单次耗时从 4s 拖到 46s（最大 98s），拖垮 60s tick
        if not trading:
            max_retries = 1
        last_err = None
        for attempt in range(max_retries):
            try:
                resp = self.session.get(url, headers=headers or {}, timeout=timeout)
                if resp.status_code == 200:
                    return resp
                last_err = f"HTTP {resp.status_code}"
            except Exception as e:
                last_err = str(e)
            # 2026-10-26: 退避上限 8s → 4s。配合 max_retries=3，
            # 最坏耗时 = 5(timeout)+1 + 5+2 + 5+4 = 22s，避免拖慢 60s tick。
            wait = min(2 ** attempt, 4)
            self.logger.warning(f"GET 失败 (attempt {attempt+1}/{max_retries}), {wait}s 后重试: {last_err}")
            _time.sleep(wait)
        raise Exception(f"重试 {max_retries} 次仍失败: {last_err}")

    def _fetch_main_fund_rank(self, top_n: int = 20, timeout: int = 5, max_retries: int = 3) -> Optional[List[Dict[str, Any]]]:
        """
        主力资金净流入 Top N (东方财富 push2delay 接口, mcp-eastmoney 同源)
        2026-11-03 扩容（项 ④）：上游单页上限 pz=100（实测 pz>100 仍返 100），
        top_n>100 自动 pn 翻页（每页间隔 2s 限速）；5563 条全量可分 56 页拉齐。
        fields: f12=code, f14=name, f2=price, f3=change_pct×100,
                f62=main_net_inflow(元), f184=main_net_pct×100,
                f66=super_large, f70=large, f76=medium, f78=small

        pitfall 2026-07-29: timeout=5 取代默认 10 —— EM push2delay IP 限流严格,
        繁忙时段长超时/多次重试会拖垮 aiohttp 事件循环。
        ⚠️ 2026-10-26: max_retries 由 1 提到 3 —— 长驻进程的连接池会劣化,
        复用被服务端静默关闭的 keep-alive 连接会抛 RemoteDisconnected,
        必须重试才能重建连接（根因与证据见 __init__ 的注释）。
        重试发生在 asyncio.to_thread 内, 不阻塞事件循环。
        """
        try:
            import time as _time
            fs = "m:0+t:6,m:0+t:13,m:0+t:80,m:1+t:2,m:1+t:23,m:1+t:8"
            # 单页上限 100（实测 pz=100/300/500 都只返 100）→ top_n>100 分页翻
            pages = max(1, -(-top_n // 100))
            pz = min(top_n, 100)
            diff = []
            upstream_total = None
            for pn in range(1, pages + 1):
                ts = int(_time.time() * 1000)
                url = (
                    f"https://push2delay.eastmoney.com/api/qt/clist/get"
                    f"?pn={pn}&pz={pz}&po=1&np=1&fltt=2&invt=2"
                    f"&fid=f62&fs={fs}"
                    f"&fields=f12,f14,f2,f3,f62,f184,f66,f70,f76,f78"
                    f"&req_trace={ts}&_={ts}"
                )
                resp = self._get_with_backoff(url, headers={"Referer": "https://quote.eastmoney.com/"}, timeout=timeout, max_retries=max_retries)
                data = resp.json()
                d = data.get("data")   # ⚠️ 上游限流时 data=None（HTTP 200 + null）
                if d is None or not d.get("diff"):
                    # P3：HTTP 200 但 data=null = 上游限流半批返回
                    # → 已拿到的部分当失败（return None），不能当"最后一页"入库
                    self.logger.warning(
                        f"_fetch_main_fund_rank 第 {pn} 页 data=None（上游限流），"
                        f"已拿 {len(diff)} 条 → 判为失败")
                    return None
                if upstream_total is None:
                    upstream_total = d.get("total")   # ⚠️ 在 d 层取，不是 data 层
                diff.extend(d.get("diff") or [])
                if len(d.get("diff") or []) < pz:
                    break                      # 最后一页
                if pn < pages:
                    _time.sleep(2)             # 限速节奏（上游限流敏感）
            self.logger.info(f"_fetch_main_fund_rank 获取 {len(diff)} 条"
                             f"（{pages} 页，上游 total={upstream_total}）")
            items = []
            for i, r in enumerate(diff, start=1):
                # f2=价格(元), f3=涨跌幅×100(%), f62=主力净流入(元), f184=主力净流入占比×100(%)
                # f66/f70/f76/f78=超大/大/中/小单净额(元)
                price_raw = r.get("f2")
                price = float(price_raw) if isinstance(price_raw, (int, float)) else None
                items.append({
                    "rank_no": i,
                    "symbol": r.get("f12"),
                    "name": r.get("f14"),
                    "price": price,
                    "change_pct": (r.get("f3") or 0) / 100 if isinstance(r.get("f3"), (int, float)) else None,
                    "main_net_inflow": r.get("f62"),
                    "main_net_pct": (r.get("f184") or 0) / 100 if isinstance(r.get("f184"), (int, float)) else None,
                    "super_large_net": r.get("f66"),
                    "large_net": r.get("f70"),
                    "medium_net": r.get("f76"),
                    "small_net": r.get("f78"),
                })
            self.logger.info(f"_fetch_main_fund_rank 获取 {len(items)} 条")
            return items
        except Exception as e:
            self.logger.warning(f"_fetch_main_fund_rank 异常: {e}")
            return None

    def _fetch_main_fund_rank_ths(self, top_n: int = 20) -> Optional[List[Dict[str, Any]]]:
        """主力资金榜兜底：同花顺口径（akshare stock_fund_flow_individual）。

        2026-12-19 新增，起因同 sector_fund_flow 的 11-13 那次：东财 push2delay
        对本机出口 IP 的封禁继续恶化 —— 实测 main_fund_rank 10 天 18 失败/14 成功，
        盘中 09:30/10:30/13:00/14:00 各轮都失败，失败耗时 22~30s（= 3 次重试全跑完
        仍被拒），加次数治不了；同一时刻 push2delay / push2 / push2his 三个域名
        直连全部不通，连 akshare 的东财口径（stock_individual_fund_flow_rank）也挂。
        而同花顺口径 **不受影响**（实测 5218 条 / 13.3s）。

        字段对齐东财口径（下游按 flow_type 取数，不看 source/provider）：
          东财   f62=主力净流入(元) / f184=占比×100 / f66,f70,f76,f78=超大/大/中/小单
          同花顺 净额=**字符串带单位**（"1.53亿"/"-4911.69万"）/ 无占比 / 无四档拆解
        量纲差异处理与 sector_fund_flow 一致：净额换算成元，main_net_pct 与
        四档字段留空（下游按缺失处理），provider='ths' 仅用于追溯。
        排序：东财按 f62 降序取 Top N；同花顺无此排序键 → 按净额降序自排。
        """
        def _num(v):
            try:
                return float(str(v).replace("%", "").replace(",", "").strip())
            except (TypeError, ValueError):
                return None

        def _amount(v):
            """'1.53亿' → 1.53e8；'-4911.69万' → -49116900.0；纯数字原样"""
            if v is None:
                return None
            if isinstance(v, (int, float)):
                return float(v)
            s = str(v).strip().replace(",", "")
            if not s:
                return None
            mult = 1.0
            if s.endswith("亿"):
                mult, s = 1e8, s[:-1]
            elif s.endswith("万"):
                mult, s = 1e4, s[:-1]
            try:
                return float(s) * mult
            except ValueError:
                return None

        try:
            import akshare as ak
            df = None
            last_err = None
            for attempt in range(3):
                try:
                    df = ak.stock_fund_flow_individual(symbol="即时")
                    if df is not None and len(df):
                        break
                    df = None
                except Exception as e:
                    last_err = e
                    df = None
                if attempt < 2:
                    import time as _t
                    _t.sleep(2 + attempt * 2)
            if df is None or len(df) == 0:
                if last_err:
                    self.logger.warning(
                        f"_fetch_main_fund_rank_ths 同花顺返回异常: {last_err}")
                return None

            rows = []
            for row in df.to_dict("records"):
                rows.append({
                    "symbol": str(row.get("股票代码") or "").strip() or None,
                    "name": row.get("股票简称"),
                    "price": _num(row.get("最新价")),
                    "change_pct": _num(row.get("涨跌幅")),
                    "main_net_inflow": _amount(row.get("净额")),
                })
            rows = [r for r in rows if r["symbol"]]
            # 同花顺不给排序，按净额降序自己排（东财原接口是 fid=f62 po=1 降序）
            # 无净额的排最后；显式转 float 避免类型检查把混合值当 str
            rows.sort(key=lambda r: (r["main_net_inflow"] is None,
                                     -float(r["main_net_inflow"] or 0)))
            items = []
            for i, r in enumerate(rows[:top_n], start=1):
                items.append({
                    "rank_no": i,
                    "symbol": r["symbol"],
                    "name": r["name"],
                    "price": r["price"],
                    "change_pct": r["change_pct"],
                    "main_net_inflow": r["main_net_inflow"],
                    "main_net_pct": None,        # 同花顺不提供占比
                    "super_large_net": None,     # 同花顺不提供四档拆解
                    "large_net": None,
                    "medium_net": None,
                    "small_net": None,
                    "provider": "ths",           # 仅追溯用
                })
            self.logger.info(
                f"_fetch_main_fund_rank_ths 获取 {len(items)} 条（同花顺兜底，"
                f"源共 {len(rows)} 只）")
            return items or None
        except Exception as e:
            self.logger.warning(f"_fetch_main_fund_rank_ths 异常: {e}")
            return None

    def _fetch_sector_fund_flow(self, kind: str = "industry", top_n: int = 15, timeout: int = 5, max_retries: int = 3) -> Optional[List[Dict[str, Any]]]:
        """
        板块资金流 (industry/concept)
        fields: f12=code, f14=name, f3=change_pct×100,
                f62=main_net_inflow(元), f184=main_net_pct×100,
                f128=leading_stock, f136=leading_change_pct×100
        2026-11-03 扩容（与 main_fund_rank 同模式）：top_n>100 自动 pn 翻页，
        上游 total：行业 496 / 概念 531，全量可拉。
        """
        try:
            import time as _time
            fs = "m:90+t:2" if kind == "industry" else "m:90+t:3"
            pages = max(1, -(-top_n // 100))
            pz = min(top_n, 100)
            diff = []
            for pn in range(1, pages + 1):
                ts = int(_time.time() * 1000)
                url = (
                    f"https://push2delay.eastmoney.com/api/qt/clist/get"
                    f"?pn={pn}&pz={pz}&po=1&np=1&fltt=2&invt=2"
                    f"&fid=f62&fs={fs}"
                    f"&fields=f12,f14,f2,f3,f62,f184,f128,f136"
                    f"&req_trace={ts}&_={ts}"
                )
                resp = self._get_with_backoff(url, headers={"Referer": "https://quote.eastmoney.com/"}, timeout=timeout, max_retries=max_retries)
                data = resp.json()
                d = data.get("data")
                if d is None or not d.get("diff"):
                    self.logger.warning(
                        f"_fetch_sector_fund_flow({kind}) 第 {pn} 页 data=None（上游限流）")
                    return None
                batch = d.get("diff") or []
                diff.extend(batch)
                if len(batch) < pz:
                    break
                if pn < pages:
                    _time.sleep(2)
            items = []
            for i, r in enumerate(diff, start=1):
                items.append({
                    "rank_no": i,
                    "sector_kind": kind,
                    "symbol": r.get("f12"),
                    "name": r.get("f14"),
                    "change_pct": (r.get("f3") or 0) / 100 if isinstance(r.get("f3"), (int, float)) else None,
                    "main_net_inflow": r.get("f62"),
                    "main_net_pct": (r.get("f184") or 0) / 100 if isinstance(r.get("f184"), (int, float)) else None,
                    "leading_stock": r.get("f128") or "-",
                    "leading_change_pct": (r.get("f136") or 0) / 100 if isinstance(r.get("f136"), (int, float)) else None,
                })
            self.logger.info(f"_fetch_sector_fund_flow({kind}) 获取 {len(items)} 条")
            return items
        except Exception as e:
            self.logger.warning(f"_fetch_sector_fund_flow({kind}) 异常: {e}")
            return None

    def _fetch_sector_fund_flow_ths(self, kind: str = "industry", top_n: int = 500) -> Optional[List[Dict[str, Any]]]:
        """板块资金流兜底：同花顺口径（akshare）。

        2026-11-13 新增。东财 push2delay 对本机出口 IP 的封禁在恶化
        （实测成功率 11-10 100% → 11-11 82% → 11-12 10% → 11-13 3%，
        独立进程复测 12 次只有 3 次成功），而 akshare 的同花顺口径
        （stock_fund_flow_industry / stock_fund_flow_concept）**不受影响**
        （实测行业 90 条 0.5s、概念 387 条 1.0s）。

        字段对齐东财口径（保持下游不变）：
          东财   f3=涨跌幅×100 / f62=主力净流入(元) / f184=占比×100
          同花顺 行业-涨跌幅=百分数 / 净额=**亿元** / 领涨股 / 领涨股-涨跌幅=百分数
        量纲差异：同花顺给的是**净额(亿元)**而非东财的**主力净流入(元)**，
        统一换算成元；同花顺不提供占比 → main_net_pct 留空（下游按缺失处理）。
        provider 字段仅用于追溯，下游按 flow_type 取数，不按 source。
        """
        try:
            import akshare as ak
            fn = (ak.stock_fund_flow_industry if kind == "industry"
                  else ak.stock_fund_flow_concept)
            # 同花顺也会限流（实测偶发 'NoneType' object has no attribute 'text'
            # —— 那是它返回了错误页而 akshare 直接 .text）→ 退避重试 2 次。
            df = None
            last_err = None
            for attempt in range(3):
                try:
                    df = fn(symbol="即时")
                    if df is not None and len(df):
                        break
                    df = None
                except Exception as e:
                    last_err = e
                    df = None
                if attempt < 2:
                    import time as _t
                    _t.sleep(2 + attempt * 2)
            if df is None or len(df) == 0:
                if last_err:
                    self.logger.warning(
                        f"_fetch_sector_fund_flow_ths({kind}) 同花顺返回异常: {last_err}")
                return None
            items = []
            for i, row in enumerate(df.head(top_n).to_dict("records"), start=1):
                def _num(v):
                    try:
                        return float(v)
                    except (TypeError, ValueError):
                        return None
                net_yi = _num(row.get("净额"))          # 亿元
                items.append({
                    "rank_no": i,
                    "sector_kind": kind,
                    "symbol": None,                        # 板块无代码
                    "name": row.get("行业"),
                    "change_pct": _num(row.get("行业-涨跌幅")),
                    "main_net_inflow": (net_yi * 1e8) if net_yi is not None else None,
                    "main_net_pct": None,                  # 同花顺不提供占比
                    "leading_stock": row.get("领涨股") or "-",
                    "leading_change_pct": _num(row.get("领涨股-涨跌幅")),
                    "provider": "ths",                     # 仅追溯用
                })
            self.logger.info(
                f"_fetch_sector_fund_flow_ths({kind}) 获取 {len(items)} 条（同花顺兜底）")
            return items or None
        except Exception as e:
            self.logger.warning(f"_fetch_sector_fund_flow_ths({kind}) 异常: {e}")
            return None

    # ========== collect 接口 ==========

    async def collect(self, symbol: str, data_type: str, **kwargs) -> CollectResult:
        """
        采集入口
        data_type:
          - "stock_news": 个股新闻（东方财富搜索API）
          - "xueqiu_hot": 雪球热帖+热关注+热交易
          - "main_fund_rank": 主力资金净流入 Top 20
          - "sector_fund_flow": 板块资金流 (industry/concept)
        """
        start = now_tz()
        from datetime import datetime as _dt
        rank_date = _dt.now(TZ).date().isoformat()
        
        if data_type == "stock_news":
            news_list = self._fetch_em_stock_news(symbol)
            if news_list is None:
                return CollectResult(
                    success=False, data=None, source="em_search", symbol=symbol,
                    data_type=data_type, error="东方财富搜索API请求失败",
                    duration_seconds=(now_tz() - start).total_seconds()
                )
            return CollectResult(
                success=True, data=news_list, source="em_search",
                symbol=symbol, data_type=data_type,
                duration_seconds=(now_tz() - start).total_seconds()
            )

        elif data_type == "xueqiu_hot":
            all_items = []

            tweets = self._fetch_xueqiu_hot_tweets()
            if tweets:
                all_items.extend(tweets)

            # 雪球热关注/热交易太慢（每类~20s），暂不采集
            # follows = self._fetch_xueqiu_hot_follow()
            # deals = self._fetch_xueqiu_hot_deal()

            if not all_items:
                return CollectResult(
                    success=False, data=None, source="xueqiu", symbol="__all__",
                    data_type=data_type, error="雪球数据全部获取失败",
                    duration_seconds=(now_tz() - start).total_seconds()
                )

            return CollectResult(
                success=True, data=all_items, source="xueqiu",
                symbol="__all__", data_type=data_type,
                duration_seconds=(now_tz() - start).total_seconds()
            )

        elif data_type == "main_fund_rank":
            top_n = kwargs.get("top_n", 20)
            # pitfall 2026-07-29: 必须在 async handler 里包 to_thread,
            # 否则 push2delay timeout + sync sleep 阻塞 aiohttp 事件循环,
            # 引发 8084 hang (recv_q 累积到 478 = 死锁强证据)。
            # 用 partial 固定 (timeout=5s, max_retries=1)，因为函数内部
            # _get_with_backoff 默认 (timeout=10, max_retries=3) 太长，繁忙时段
            # 会拖垮整个事件循环。partial 保留原 kwargs 兼容。
            import functools
            items = await asyncio.to_thread(
                functools.partial(self._fetch_main_fund_rank, top_n=top_n)
            )
            if items is None:
                # 东财 push2delay 对本机出口 IP 的封禁在恶化（2026-12-19 实测盘中
                # 各轮 3 次重试跑满 22~30s 仍被拒）→ 切同花顺口径兜底。
                # 处理方式与 sector_fund_flow 的 11-13 那次保持一致。
                items = await asyncio.to_thread(
                    functools.partial(self._fetch_main_fund_rank_ths, top_n=top_n)
                )
                if items:
                    self.logger.warning(
                        f"main_fund_rank 东财不可用，已切同花顺兜底，{len(items)} 条")
            if items is None:
                return CollectResult(
                    success=False, data=None, source="eastmoney_em",
                    symbol="__main_fund__", data_type=data_type,
                    error="主力资金榜请求失败（东财与同花顺兜底均失败）",
                    duration_seconds=(now_tz() - start).total_seconds()
                )
            # 给每条加 flow_type 和 rank_date
            for it in items:
                it["flow_type"] = "main_fund_rank"
                it["rank_date"] = rank_date
                it["source"] = "eastmoney_em"
                # raw 备份去掉自己引用, 避免 json.dumps 报 Circular reference
                raw_copy = {k: v for k, v in it.items() if k != "raw"}
                it["raw"] = raw_copy
            return CollectResult(
                success=True, data=items, source="eastmoney_em",
                symbol="__main_fund__", data_type=data_type,
                duration_seconds=(now_tz() - start).total_seconds()
            )

        elif data_type == "sector_fund_flow":
            kind = kwargs.get("kind", "industry")
            top_n = kwargs.get("top_n", 15)
            # pitfall 2026-07-29: 同 main_fund_rank，必须 asyncio.to_thread
            import functools
            items = await asyncio.to_thread(
                functools.partial(self._fetch_sector_fund_flow, kind=kind, top_n=top_n)
            )
            if items is None:
                # 东财失败 → 同花顺兜底（2026-11-13：东财对本机 IP 的封禁在恶化，
                # 实测成功率从 100% 掉到 3%；同花顺口径不受影响）。
                # 两个源都失败才算采集失败。
                items = await asyncio.to_thread(
                    functools.partial(self._fetch_sector_fund_flow_ths,
                                      kind=kind, top_n=top_n)
                )
                if items is None:
                    return CollectResult(
                        success=False, data=None, source="eastmoney_em",
                        symbol=f"__sector_{kind}__", data_type=data_type,
                        error=f"板块资金流({kind})请求失败（东财与同花顺兜底均失败）",
                        duration_seconds=(now_tz() - start).total_seconds()
                    )
                self.logger.info(
                    f"sector_fund_flow({kind}) 东财不可用，已切同花顺兜底，{len(items)} 条")
            for it in items:
                it["flow_type"] = "sector_fund_flow"
                it["rank_date"] = rank_date
                it["source"] = "eastmoney_em"
                raw_copy = {k: v for k, v in it.items() if k != "raw"}
                it["raw"] = raw_copy
            return CollectResult(
                success=True, data=items, source="eastmoney_em",
                symbol=f"__sector_{kind}__", data_type=data_type,
                duration_seconds=(now_tz() - start).total_seconds()
            )

        return CollectResult(
            success=False, data=None, source="community_enhanced", symbol=symbol,
            data_type=data_type, error=f"不支持的 data_type: {data_type}",
            duration_seconds=(now_tz() - start).total_seconds()
        )

    async def collect_batch(self, symbols: List[str], data_type: str, **kwargs) -> List[CollectResult]:
        """
        批量采集
        """
        results = []
        for symbol in symbols:
            result = await self.collect(symbol, data_type, **kwargs)
            results.append(result)
            await asyncio.sleep(0.5)  # 限频
        return results
