#!/usr/bin/env python3
"""
知乎数据采集器 — 包装知乎数据开放平台 4 个 MCP 接口
- zhihu_search: 知乎站内搜索（按 query）
- zhihu_global_search: 全网搜索（知乎+全网权威源）
- zhihu_hot_list: 实时热榜
- zhihu_zhida: 知乎直答 LLM 问答（每天限 10 次，慎用）
"""

import sys
import os
import asyncio
import json
import time
import logging
from typing import List, Dict, Any, Optional
from datetime import datetime, timezone, timedelta

from .base import BaseCollector, CollectResult

# ⚠️ zhihu_mcp.py 在 2026-12-04 18:39 随家目录整理从 /home/zsd 移到
#    /home/zsd/workspace/01_scripts/zhihu/，此处路径未同步 → 12-05 00:08 服务重启后
#    全部采集报「zhihu_mcp 不可用」。改为多路径探测，避免再次因搬家断链。
_ZHIHU_LIB_PATHS = [
    '/home/zsd/workspace/01_scripts/zhihu',
    '/home/zsd',
]
for _p in _ZHIHU_LIB_PATHS:
    if _p not in sys.path:
        sys.path.insert(0, _p)

logger = logging.getLogger(__name__)
TZ = timezone(timedelta(hours=8))

# ---- 瞬态错误重试（2026-12-19）----
# 知乎 MCP 每次调用都新建一条 SSE 连接（zhihu_mcp._SSEClient 是 with 块），
# 握手超时/端点连不上属于网络常态。实测 12-14~12-19 每天 2~9 次失败，全是这两类：
#   _ssl.c:1063: The handshake operation timed out
#   Failed to get SSE endpoint: /api/mcp/xxx/v1/sse
# 每次失败都记一条 failed → 1440min 成功率被压到 78~79%（阈值 80%）→ 反复告警。
# 这类错误**下一次几乎都能成功**，重试即可消化，不该算成一次采集失败。
_TRANSIENT_ERROR_MARKERS = (
    "_ssl.c:",
    "handshake operation timed out",
    "failed to get sse endpoint",
    "readtimeout", "read timed out",
    "connecttimeout", "connect timeout",
    "connection reset", "connection aborted",
    "remoteprotocolerror", "connecterror",
    "timed out", "timeout",
    "502 bad gateway", "503 service", "504 gateway",
)


# 批量 query 总时间预算（秒）：超过后不再发起新 query，避免拖慢顺序执行的 scheduler
BATCH_TIME_BUDGET_S = 90


def _is_transient(exc: BaseException) -> bool:
    """判断是否瞬态网络错误（可重试）。凭据/参数类错误不算，必须原样抛出。"""
    s = f"{type(exc).__name__}: {exc}".lower()
    return any(m in s for m in _TRANSIENT_ERROR_MARKERS)


def _retry_transient(fn, *args, attempts: int = 2, backoff=(1.5,), **kwargs):
    """调 fn，遇瞬态网络错误退避重试（默认共 2 次尝试 = 重试 1 次）。

    ⚠️ 2026-12-19 踩坑：不要把 attempts 设成 3 再叠加 base 类的
    collect_with_retry(max_retries=3) —— scheduler 调的是后者，两层相乘会变成
    最多 9 次 SSE 握手；而 scheduler 对订阅是**顺序 await**，一次 zhihu 采集
    能堵 2~4 分钟（实测 138s + 121s），拖慢后面所有订阅。
    现在 zhihu 覆写 collect_with_retry 只跑一轮，重试统一在这一层做。

    非瞬态错误（如 token 失效、参数错）立即抛出 —— 别让重试把真故障拖长。
    """
    for i in range(attempts):
        try:
            return fn(*args, **kwargs)
        except Exception as e:
            if i >= attempts - 1 or not _is_transient(e):
                raise
            wait = backoff[min(i, len(backoff) - 1)]
            logger.warning(
                f"瞬态失败（第 {i + 1}/{attempts} 次尝试），{wait}s 后重试："
                f"{type(e).__name__}: {e}"
            )
            time.sleep(wait)


class ZhihuCollector(BaseCollector):
    """知乎数据开放平台采集器"""

    def __init__(
        self,
        rate_limit_per_minute: int = 30,
        default_search_queries: List[str] = None,
        default_global_queries: List[str] = None,
    ):
        super().__init__(rate_limit_per_minute)
        self.default_search_queries = default_search_queries or [
            "易方达蓝筹精选",
            "中欧医疗健康",
            "金风科技 002202",
            "半导体 国产替代 2026",
            "美联储 降息",
        ]
        self.default_global_queries = default_global_queries or [
            "A股 今日行情",
            "新基金发行 2026",
            "新能源 政策",
        ]
        self.logger = logging.getLogger(__name__)
        # 延迟 import — 避免 collector 加载时 token 问题
        self._load_error = None
        try:
            from zhihu_mcp import zhihu_search, global_search, hot_list, ask_zhida
            self._zhihu_search = zhihu_search
            self._global_search = global_search
            self._hot_list = hot_list
            self._ask_zhida = ask_zhida
            self._available = True
            logger.info("ZhihuCollector 初始化成功，知乎 4 个工具已加载")
        except Exception as e:
            # 区分「模块找不到」和「模块内报错(如 token)」，别让告警只留一句无信息量的
            # "zhihu_mcp 不可用" —— 排查时根本看不出是路径断了还是凭据失效。
            if isinstance(e, ModuleNotFoundError):
                self._load_error = (
                    f"zhihu_mcp 模块未找到（已试路径: {', '.join(_ZHIHU_LIB_PATHS)}）"
                )
            else:
                self._load_error = f"zhihu_mcp 加载异常 {type(e).__name__}: {e}"
            logger.warning(f"ZhihuCollector 加载 zhihu_mcp 失败: {self._load_error}")
            self._available = False

    def _search_sync(self, query: str, count: int, search_kind: str = 'site') -> List[Dict[str, Any]]:
        """同步调知乎搜索/全网搜索。search_kind: 'site' / 'global'

        瞬态网络错误自动重试（SSE 握手超时/端点连不上），见 _retry_transient。
        """
        fn = self._zhihu_search if search_kind == 'site' else self._global_search
        items = _retry_transient(fn, query, count=count)
        # 转换: 知乎 MCP 返回 dict，标注 query 字段方便聚合
        return [{'query': query, **item} for item in items]

    def _hot_list_sync(self, limit: int) -> List[Dict[str, Any]]:
        """同步调知乎热榜（同样带瞬态重试）"""
        return _retry_transient(self._hot_list, limit=limit)

    def _zhida_sync(self, question: str, model: str) -> str:
        """同步调知乎直答"""
        return self._ask_zhida(question, model=model)

    async def collect_with_retry(self, symbol, data_type, max_retries=3,
                                 backoff_factor=2.0, initial_delay=1.0, **kwargs):
        """覆写 base：只跑一轮，重试交给 _retry_transient（query/调用级）。

        base 版本对 success=False 的结果**不 sleep 就立刻重试**，而且 scheduler
        传 max_retries=3 → 一次失败会在几秒内连打 3 次握手（网络抖动期必然全灭），
        再叠加我在 _search_sync 里的重试就是 3×3。这里收敛成：
        每个 query/每次调用自己重试 1 次，整批逐 query 隔离，不再外层重复。
        """
        await self._acquire_token()
        return await self.collect(symbol, data_type, **kwargs)

    async def _collect_queries(self, queries, count, kind, data_type, start, loop) -> CollectResult:
        """批量跑多个 query，逐 query 隔离失败。

        ⚠️ 2026-12-19：原来循环内没有 try —— 一个 query 瞬态失败就让**整批**报废。
        5 个 query、单次失败率 ~3% 时，整批失败率 ≈ 1-(1-0.03)^5 ≈ 14%，
        比单点网络抖动放大 5 倍，是 1440min 成功率反复掉到 78~79% 的主因。
        现在逐 query 捕获：只要有一个成功就算链路活着（数据链有效）；
        全部失败才报 failure，并把首个错误写进 error 便于定位。
        """
        all_items, failed = [], []
        # 整批时间预算：scheduler 顺序 await 所有订阅，zhihu 不能无限堵住后面的源。
        # 超过预算后不再发起新 query（已经在跑的那个等它结束），拿到多少算多少。
        deadline_s = BATCH_TIME_BUDGET_S
        for qi, q in enumerate(queries):
            elapsed = time.time() - start
            if qi > 0 and elapsed > deadline_s:
                self.logger.warning(
                    f"{data_type} 已耗时 {elapsed:.0f}s 超过 {deadline_s:.0f}s 预算，"
                    f"跳过剩余 {len(queries) - qi} 个 query（已拿 {len(all_items)} 条）")
                break
            try:
                items = await loop.run_in_executor(
                    None, self._search_sync, q, count, kind
                )
                all_items.extend(items)
            except Exception as qe:
                failed.append(f"{q}: {qe}")
                self.logger.warning(
                    f"{data_type} 单 query 失败（跳过，不影响其余）: {q} → {qe}"
                )
            await asyncio.sleep(0.3)
        if not all_items:
            raise RuntimeError(
                f"全部 {len(queries)} 个 query 均失败"
                + (f"；首个错误: {failed[0]}" if failed else "")
            )
        if failed:
            self.logger.info(
                f"{data_type} 部分成功: {len(queries) - len(failed)}/{len(queries)} "
                f"个 query 有数据，{len(failed)} 个失败（不算整批失败）"
            )
        return CollectResult(
            success=True, data=all_items, source="zhihu",
            symbol="|".join(queries)[:80], data_type=data_type,
            duration_seconds=time.time() - start,
        )

    async def collect(
        self,
        symbol: str = "__zhihu__",
        data_type: str = "zhihu_search",
        **kwargs,
    ) -> CollectResult:
        """单次采集入口。
        data_type:
          - zhihu_search: 按 query 查站内（kwargs.query 优先，否则 symbol 当 query）
          - zhihu_global_search: 按 query 查全网（同上）
          - zhihu_hot_list: 拉热榜（symbol 无意义，kwargs.limit 默认 30）
          - zhihu_zhida: 问直答（symbol 当 question，kwargs.model 默认 fast）
        """
        start = time.time()
        if not self._available:
            return CollectResult(
                success=False, data=None, source="zhihu", symbol=symbol,
                data_type=data_type,
                error=self._load_error or "zhihu_mcp 不可用",
                duration_seconds=time.time() - start,
            )

        loop = asyncio.get_event_loop()

        try:
            if data_type == "zhihu_search":
                # 优先用 config.queries 列表（scheduler 自动从 subscription.config 传过来）
                queries = kwargs.get("queries")
                count = int(kwargs.get("count", 5))
                if queries:
                    # 批量模式：逐 query 隔离失败（见 _collect_queries）
                    return await self._collect_queries(
                        queries, count, 'site', data_type, start, loop
                    )
                # 单 query 模式
                query = kwargs.get("query") or symbol
                items = await loop.run_in_executor(
                    None, self._search_sync, query, count, 'site'
                )
                return CollectResult(
                    success=True, data=items, source="zhihu",
                    symbol=query, data_type=data_type,
                    duration_seconds=time.time() - start,
                )

            elif data_type == "zhihu_global_search":
                queries = kwargs.get("queries")
                count = int(kwargs.get("count", 5))
                if queries:
                    return await self._collect_queries(
                        queries, count, 'global', data_type, start, loop
                    )
                query = kwargs.get("query") or symbol
                items = await loop.run_in_executor(
                    None, self._search_sync, query, count, 'global'
                )
                return CollectResult(
                    success=True, data=items, source="zhihu",
                    symbol=query, data_type=data_type,
                    duration_seconds=time.time() - start,
                )

            elif data_type == "zhihu_hot_list":
                limit = int(kwargs.get("limit", 30))
                items = await loop.run_in_executor(None, self._hot_list_sync, limit)
                return CollectResult(
                    success=True, data=items, source="zhihu",
                    symbol="__hot_list__", data_type=data_type,
                    duration_seconds=time.time() - start,
                )

            elif data_type == "zhihu_zhida":
                question = kwargs.get("question") or symbol
                model = kwargs.get("model", "zhida-fast-1p5")
                answer = await loop.run_in_executor(
                    None, self._zhida_sync, question, model
                )
                return CollectResult(
                    success=True,
                    data={'question': question, 'model': model, 'answer': answer},
                    source="zhihu", symbol=question, data_type=data_type,
                    duration_seconds=time.time() - start,
                )

            else:
                return CollectResult(
                    success=False, data=None, source="zhihu", symbol=symbol,
                    data_type=data_type, error=f"不支持的 data_type: {data_type}",
                    duration_seconds=time.time() - start,
                )

        except Exception as e:
            self.logger.warning(f"ZhihuCollector.collect({data_type}, {symbol}) 异常: {e}")
            return CollectResult(
                success=False, data=None, source="zhihu", symbol=symbol,
                data_type=data_type, error=str(e),
                duration_seconds=time.time() - start,
            )

    async def collect_batch(
        self,
        symbols: List[str],
        data_type: str = "zhihu_search",
        **kwargs,
    ) -> List[CollectResult]:
        """批量采集 — 一次跑多个 query
        对 zhihu_search / zhihu_global_search: 把 symbols 列表当 query 列表
        对其他: 单次跑
        """
        if data_type in ("zhihu_search", "zhihu_global_search") and symbols:
            # symbols 当 query 列表
            queries = kwargs.get("queries") or symbols
            count = int(kwargs.get("count", 5))
            results = []
            for q in queries:
                r = await self.collect(q, data_type, query=q, count=count)
                results.append(r)
                await asyncio.sleep(0.5)
            return results
        # 其他类型走单条
        sym = symbols[0] if symbols else "__zhihu__"
        return [await self.collect(sym, data_type, **kwargs)]
