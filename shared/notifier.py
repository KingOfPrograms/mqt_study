# -*- coding: utf-8 -*-
"""
微信推送分级模块 — 告警/普通双通道 + 频率限制（需求2）

告警类（带限频）：行情断连、委托失败、熔断触发、候选池为空、接近熔断
普通类（不限频）：买卖通知、收盘总结、策略启动
"""

import time
import datetime
import threading
import requests
from xtquant import xtdata


class TieredNotifyPusher:
    """分级推送器：告警通道（限频）+ 普通通道（不限频）"""

    API_URL = "https://wxpusher.zjiecode.com/api/send/message"
    _name_cache = {}

    def __init__(self, app_token: str, alert_uids: list, info_uids: list,
                 env: str = "test", cooldown_sec: int = 300):
        self.app_token = app_token
        self.alert_uids = alert_uids
        self.info_uids = info_uids
        self.env = env
        self.cooldown_sec = cooldown_sec
        self._last_alert = {}  # {category: timestamp}
        self._last_alert_content = {}  # {category: msg} — 防重复推送相同内容
        self.enabled = bool(app_token and (alert_uids or info_uids))

    # --- 内部方法 ---

    @classmethod
    def _name(cls, stock: str) -> str:
        """股票代码 → 中文名称"""
        if stock in cls._name_cache:
            return cls._name_cache[stock]
        try:
            detail = xtdata.get_instrument_detail(stock)
            name = detail.get("InstrumentName", "") if detail else ""
        except Exception:
            name = ""
        display = f"{name}({stock})" if name else stock
        cls._name_cache[stock] = display
        return display

    def _do_send(self, uids: list, title: str, content: str):
        """异步发送 WxPusher 消息"""
        if not uids:
            return
        threading.Thread(target=self._send_sync, args=(uids, title, content), daemon=True).start()

    def _send_sync(self, uids: list, title: str, content: str):
        env_tag = "[测试]" if self.env == "test" else "[生产]"
        now = datetime.datetime.now().strftime("%H:%M:%S")
        md = f"## {env_tag} {title}\n> {now}\n\n{content}"
        body = {
            "appToken": self.app_token,
            "content": md,
            "contentType": 3,
            "uids": uids,
        }
        try:
            resp = requests.post(self.API_URL, json=body, timeout=10)
            data = resp.json()
            if data.get("code") != 1000:
                # 推送失败静默，避免影响主流程
                pass
        except Exception:
            pass

    def _can_send_alert(self, category: str, msg: str) -> bool:
        """频率限制：同类别同内容 5 分钟内只发一次"""
        now = time.time()
        last_time = self._last_alert.get(category, 0)
        last_msg = self._last_alert_content.get(category, "")
        if now - last_time < self.cooldown_sec and msg == last_msg:
            return False
        return True

    def _mark_alert(self, category: str, msg: str):
        self._last_alert[category] = time.time()
        self._last_alert_content[category] = msg

    # --- 公开方法 ---

    def alert(self, title: str, content: str, category: str):
        """告警推送（带频率限制）"""
        if not self.enabled:
            return
        if not self._can_send_alert(category, content):
            return
        self._mark_alert(category, content)
        self._do_send(self.alert_uids, title, content)

    def info(self, title: str, content: str):
        """普通推送（不限频）"""
        if not self.enabled:
            return
        self._do_send(self.info_uids, title, content)

    # --- 便捷方法（保持与现有调用风格一致）---

    def on_startup(self, candidate_count: int, cash: float, asset: float,
                   prev_day_asset: float = 0):
        """策略启动推送"""
        asset_info = f"可用资金：**¥{cash:,.0f}**\n总资产：**¥{asset:,.0f}**"
        if prev_day_asset > 0:
            change = asset - prev_day_asset
            change_pct = change / prev_day_asset * 100
            asset_info += f"\n较上交易日：{'**+' if change >= 0 else '**'}{change:,.0f}** ({change_pct:+.2f}%)"
        self.info(
            "🚀 首板接力 · 启动",
            f"候选池：**{candidate_count}** 只\n\n{asset_info}",
        )

    def on_buy(self, stock: str, volume: int, price: float, amount: float,
               position_count: int, max_hold: int, available_cash: float):
        """买入推送"""
        self.info(
            f"💰 买入 · {self._name(stock)}",
            f"价格：**¥{price:.2f}**\n"
            f"数量：**{volume}** 股 | 金额：**¥{amount:,.0f}**\n"
            f"持仓：**{position_count}/{max_hold}** | "
            f"剩余可用：**¥{available_cash:,.0f}**",
        )

    def on_sell(self, stock: str, volume: int, price: float, amount: float,
                cost: float, reason: str):
        """卖出推送"""
        pnl = amount - cost * volume if cost > 0 else 0
        pnl_pct = (price - cost) / cost * 100 if cost > 0 else 0
        emoji = "🟢" if pnl >= 0 else "🔴"
        self.info(
            f"{emoji} 卖出 · {self._name(stock)}",
            f"价格：**¥{price:.2f}** | 数量：**{volume}** 股\n"
            f"盈亏：**{'+' if pnl >= 0 else ''}{pnl:,.0f}** 元 "
            f"({pnl_pct:+.2f}%)\n"
            f"原因：{reason}",
        )

    def on_error(self, stock: str, error_msg: str):
        """委托失败告警"""
        self.alert(
            f"⚠ 委托失败 · {self._name(stock)}",
            error_msg,
            category="order_fail",
        )

    def on_disconnected(self):
        """连接断开告警"""
        self.alert(
            "🔌 连接断开",
            "MiniQMT 交易连接已断开，请检查！",
            category="disconnect",
        )

    def on_circuit_breaker(self, loss: float, limit: float):
        """熔断触发告警"""
        self.alert(
            "🛑 日内熔断",
            f"累计亏损：**¥{loss:,.0f}** / 限额：**¥{limit:,.0f}**",
            category="circuit_breaker",
        )

    def on_near_circuit_breaker(self, loss: float, limit: float):
        """接近熔断预警"""
        self.alert(
            "⚠ 接近熔断线",
            f"累计亏损已达限额的 80%：**¥{loss:,.0f}** / **¥{limit:,.0f}**",
            category="near_circuit_breaker",
        )

    def on_no_candidate(self):
        """候选池为空告警"""
        self.alert(
            "⚠ 候选池为空",
            "9:25 竞价后候选池中无符合条件的股票",
            category="no_candidate",
        )

    def on_daily_summary(self, summary_data: dict):
        """收盘总结推送。summary_data 由调用方组装好文本后传入。"""
        lines = summary_data.get("lines", [])
        self.info("📈 首板接力 · 收盘总结", "\n".join(lines))
