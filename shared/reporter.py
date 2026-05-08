# -*- coding: utf-8 -*-
"""
自动复盘模块 — 收盘后自动生成统计报告（需求3）

输出：
  - JSON：trade_logs/YYYYMMDD_report.json（机器可读）
  - JSON：trade_logs/symbol_pnl.json（跨日累积，按股票归因）
  - Excel：增强 5-sheet 报告
"""

import os
import json
import datetime


class DailyReporter:
    """收盘复盘报告生成器，只读 tracker 和 state，不修改任何数据"""

    def __init__(self, tracker, state, logger=None):
        self.tracker = tracker
        self.state = state
        self.log = logger

    # --- 规则归因 ---

    @staticmethod
    def _normalize_reason(reason: str) -> str:
        """将卖出原因文本映射到标准规则名（前缀匹配）"""
        mapping = [
            ("亏损止损", "亏损止损"),
            ("日内回撤", "日内回撤"),
            ("开盘回撤", "开盘回撤"),
            ("竞价低开", "竞价低开"),
            ("开盘暴跌", "开盘暴跌"),
            ("均线压制", "均线压制"),
            ("持续VWAP压制", "持续VWAP压制"),
            ("分时破位", "分时破位"),
            ("瀑布杀", "瀑布杀"),
            ("尾盘不涨停", "尾盘不涨停"),
            ("冲涨停回落", "冲涨停失败"),
            ("冲涨停失败", "冲涨停失败"),
            ("阶梯止盈", "阶梯止盈"),
            ("时间止盈", "时间止盈"),
            ("时间止损", "时间止损"),
            ("一字板开板跳水", "一字板开板跳水"),
            ("缩量阴跌", "缩量阴跌"),
        ]
        for prefix, rule in mapping:
            if reason.startswith(prefix):
                return rule
        return reason.split(" ")[0] if reason else "未知"

    def per_rule_pnl(self) -> dict:
        """按卖出规则归因盈亏和胜率"""
        rules = {}
        for s in self.tracker.sells:
            rule = self._normalize_reason(s["reason"])
            if rule not in rules:
                rules[rule] = {"count": 0, "total_pnl": 0.0, "wins": 0}
            rules[rule]["count"] += 1
            rules[rule]["total_pnl"] += s["pnl"]
            if s["pnl"] > 0:
                rules[rule]["wins"] += 1
        for r in rules.values():
            r["avg_pnl"] = round(r["total_pnl"] / r["count"], 2) if r["count"] else 0.0
            r["win_rate"] = round(r["wins"] / r["count"] * 100, 1) if r["count"] else 0.0
        return rules

    # --- 候选池分析 ---

    def candidate_analysis(self) -> dict:
        """候选池表现统计"""
        total = self.tracker.candidates_count
        after_auction = self.tracker.candidates_after_auction
        bought = len(self.tracker.buys)
        return {
            "total": total,
            "after_auction": after_auction,
            "bought": bought,
            "buy_rate": round(bought / after_auction * 100, 1) if after_auction > 0 else 0.0,
        }

    # --- 滑点分析 ---

    def slippage_report(self) -> list:
        """滑点分析（仅买入，卖出有cost做基准）"""
        result = []
        for b in self.tracker.buys:
            result.append({
                "stock": b["stock"],
                "name": b.get("name", ""),
                "price": b["price"],
                "volume": b["volume"],
                "amount": b["amount"],
            })
        return result

    # --- 汇总 ---

    def daily_summary(self) -> dict:
        """汇总所有统计"""
        sells = self.tracker.sells
        return {
            "date": self.tracker.date,
            "candidates": self.candidate_analysis(),
            "trades": {
                "buys": len(self.tracker.buys),
                "sells": len(sells),
                "total_buy_amount": round(self.tracker.total_buy_amount, 2),
                "total_sell_amount": round(self.tracker.total_sell_amount, 2),
            },
            "pnl": {
                "total": round(self.tracker.total_pnl, 2),
                "win_count": self.tracker.win_count,
                "win_rate": round(self.tracker.win_rate, 1),
            },
            "asset": {
                "start": round(self.tracker.start_asset, 2),
                "end": round(self.tracker.end_asset, 2),
                "change": round(self.tracker.asset_change(), 2),
                "change_pct": round(self.tracker.asset_change_pct(), 2),
            },
            "per_rule": self.per_rule_pnl(),
            "positions": {
                s: {
                    "volume": p.get("volume", 0),
                    "cost": p.get("cost", 0),
                    "name": self._stock_name(s),
                }
                for s, p in self.state.positions.items()
            },
        }

    @staticmethod
    def _stock_name(stock: str) -> str:
        try:
            from xtquant import xtdata
            detail = xtdata.get_instrument_detail(stock)
            return detail.get("InstrumentName", "") if detail else ""
        except Exception:
            return ""

    # --- JSON 导出 ---

    def export_json(self, filepath: str):
        """输出当日 JSON 报告"""
        os.makedirs(os.path.dirname(filepath), exist_ok=True)
        report = self.daily_summary()
        # 将 per_rule 的 key 转为中文友好的字段名
        try:
            with open(filepath, "w", encoding="utf-8") as f:
                json.dump(report, f, ensure_ascii=False, indent=2)
            if self.log:
                self.log.info(f"JSON 报告已生成: {filepath}", phase="收盘")
        except Exception as e:
            if self.log:
                self.log.error(f"JSON 报告保存失败: {e}", phase="收盘")

    # --- 跨日累积 P&L ---

    def update_symbol_pnl(self, filepath: str = "trade_logs/symbol_pnl.json"):
        """更新每只股票的跨日累积盈亏"""
        os.makedirs(os.path.dirname(filepath), exist_ok=True)
        cumulative = {}
        try:
            with open(filepath, "r", encoding="utf-8") as f:
                cumulative = json.load(f)
        except Exception:
            pass

        for s in self.tracker.sells:
            stock = s["stock"]
            if stock not in cumulative:
                cumulative[stock] = {"total_trades": 0, "total_pnl": 0.0, "last_trade": ""}
            cumulative[stock]["total_trades"] += 1
            cumulative[stock]["total_pnl"] = round(cumulative[stock]["total_pnl"] + s["pnl"], 2)
            cumulative[stock]["last_trade"] = self.tracker.date

        try:
            with open(filepath, "w", encoding="utf-8") as f:
                json.dump(cumulative, f, ensure_ascii=False, indent=2)
        except Exception as e:
            if self.log:
                self.log.error(f"symbol_pnl 更新失败: {e}", phase="收盘")

    # --- Excel 导出（增强版 5-sheet）---

    def export_excel(self, filepath: str):
        """生成增强 5-sheet Excel 报告"""
        try:
            import openpyxl
            from openpyxl.styles import Font, Alignment, PatternFill, Border, Side
        except ImportError:
            if self.log:
                self.log.warning("openpyxl 未安装，跳过 Excel 生成", phase="收盘")
            return

        os.makedirs(os.path.dirname(filepath), exist_ok=True)
        wb = openpyxl.Workbook()

        header_font = Font(name="微软雅黑", bold=True, size=11, color="FFFFFF")
        header_fill = PatternFill(start_color="4472C4", end_color="4472C4", fill_type="solid")
        center_align = Alignment(horizontal="center", vertical="center")
        thin_border = Border(
            left=Side(style="thin"), right=Side(style="thin"),
            top=Side(style="thin"), bottom=Side(style="thin"),
        )
        red_font = Font(name="微软雅黑", color="FF0000")
        green_font = Font(name="微软雅黑", color="008000")

        self._sheet1_trades(wb, header_font, header_fill, center_align, thin_border, red_font, green_font)
        self._sheet2_stats(wb, thin_border)
        self._sheet3_positions(wb, header_font, header_fill, center_align, thin_border)
        self._sheet4_rule_pnl(wb, header_font, header_fill, center_align, thin_border, red_font, green_font)
        self._sheet5_candidates(wb, header_font, header_fill, center_align, thin_border)

        try:
            wb.save(filepath)
            if self.log:
                self.log.info(f"Excel 报告已生成: {filepath}", phase="收盘")
        except Exception as e:
            if self.log:
                self.log.error(f"Excel 保存失败: {e}", phase="收盘")

    def _sheet1_trades(self, wb, hf, hfill, ca, tb, rf, gf):
        ws = wb.active
        ws.title = "交易明细"
        headers = ["时间", "方向", "代码", "名称", "价格", "数量", "金额", "成本价", "盈亏", "盈亏%", "原因"]
        for col, h in enumerate(headers, 1):
            cell = ws.cell(row=1, column=col, value=h)
            cell.font = hf; cell.fill = hfill; cell.alignment = ca; cell.border = tb

        all_trades = []
        for b in self.tracker.buys:
            all_trades.append(("买入", b))
        for s in self.tracker.sells:
            all_trades.append(("卖出", s))
        all_trades.sort(key=lambda x: x[1]["time"])

        row = 2
        for direction, t in all_trades:
            data = [t["time"], direction, t["stock"], t.get("name", ""),
                    round(t["price"], 2), t["volume"], round(t["amount"], 2)]
            if direction == "卖出":
                data += [round(t.get("cost", 0), 2), round(t["pnl"], 2),
                         f"{t.get('pnl_pct', 0):.2f}%", t.get("reason", "")]
            else:
                data += ["—", "—", "—", "—"]
            for col, val in enumerate(data, 1):
                cell = ws.cell(row=row, column=col, value=val)
                cell.alignment = ca; cell.border = tb
                if col == 9 and isinstance(val, (int, float)) and val != 0:
                    cell.font = rf if val > 0 else gf
            row += 1

        widths = [10, 6, 14, 12, 10, 8, 12, 10, 10, 8, 28]
        for i, w in enumerate(widths, 1):
            ws.column_dimensions[openpyxl.utils.get_column_letter(i)].width = w

    def _sheet2_stats(self, wb, tb):
        ws = wb.create_sheet("每日统计")
        t = self.tracker
        sells = t.sells
        stats = [
            ("日期", t.date),
            ("候选池（盘前）", f"{t.candidates_count} 只"),
            ("候选池（竞价后）", f"{t.candidates_after_auction} 只"),
            ("买入笔数", f"{len(t.buys)} 笔"),
            ("卖出笔数", f"{len(sells)} 笔"),
            ("总买入金额", f"¥{t.total_buy_amount:,.2f}"),
            ("总卖出金额", f"¥{t.total_sell_amount:,.2f}"),
            ("实现盈亏", f"¥{t.total_pnl:+,.2f}"),
            ("胜率", f"{t.win_rate:.1f}% ({t.win_count}/{len(sells)})" if sells else "—"),
            ("开盘前资产", f"¥{t.start_asset:,.2f}"),
            ("收盘资产", f"¥{t.end_asset:,.2f}"),
            ("资产变化", f"¥{t.asset_change():+,.2f} ({t.asset_change_pct():+.2f}%)"),
            ("上交易日资产", f"¥{t.prev_day_asset:,.2f}" if t.prev_day_asset > 0 else "（无记录）"),
        ]
        for row_idx, (label, value) in enumerate(stats, 1):
            cell_a = ws.cell(row=row_idx, column=1, value=label)
            cell_a.font = Font(name="微软雅黑", bold=True); cell_a.border = tb
            cell_b = ws.cell(row=row_idx, column=2, value=value)
            cell_b.border = tb; cell_b.alignment = Alignment(horizontal="right")
        ws.column_dimensions["A"].width = 18
        ws.column_dimensions["B"].width = 25

    def _sheet3_positions(self, wb, hf, hfill, ca, tb):
        ws = wb.create_sheet("持仓快照")
        headers = ["代码", "名称", "持仓数量", "成本价", "现价", "市值", "浮动盈亏"]
        for col, h in enumerate(headers, 1):
            cell = ws.cell(row=1, column=col, value=h)
            cell.font = hf; cell.fill = hfill; cell.alignment = ca; cell.border = tb

        row = 2
        try:
            from xtquant import xtdata
        except ImportError:
            xtdata = None

        for stock, pos in self.state.positions.items():
            name = self._stock_name(stock)
            cost = pos.get("cost", 0)
            vol = pos.get("volume", 0)
            now_price = 0
            if xtdata:
                try:
                    tick = xtdata.get_full_tick([stock])
                    now_price = tick[stock].get("lastPrice", 0) if tick and stock in tick else 0
                except Exception:
                    pass
            market_val = now_price * vol if now_price > 0 else 0
            float_pnl = (now_price - cost) * vol if cost > 0 and now_price > 0 else 0
            float_pnl_pct = (now_price - cost) / cost * 100 if cost > 0 and now_price > 0 else 0

            data = [stock, name, vol, round(cost, 2),
                    round(now_price, 2) if now_price else "—",
                    round(market_val, 2) if market_val else "—",
                    f"¥{float_pnl:+,.2f} ({float_pnl_pct:+.2f}%)" if now_price > 0 else "—"]
            for col, val in enumerate(data, 1):
                cell = ws.cell(row=row, column=col, value=val)
                cell.alignment = ca; cell.border = tb
            row += 1

        widths = [14, 12, 10, 10, 10, 12, 22]
        for i, w in enumerate(widths, 1):
            ws.column_dimensions[openpyxl.utils.get_column_letter(i)].width = w

    def _sheet4_rule_pnl(self, wb, hf, hfill, ca, tb, rf, gf):
        """新增 Sheet 4: 规则归因"""
        ws = wb.create_sheet("规则归因")
        headers = ["卖出规则", "笔数", "总盈亏", "平均盈亏", "胜率"]
        for col, h in enumerate(headers, 1):
            cell = ws.cell(row=1, column=col, value=h)
            cell.font = hf; cell.fill = hfill; cell.alignment = ca; cell.border = tb

        rules = self.per_rule_pnl()
        row = 2
        for rule, data in sorted(rules.items(), key=lambda x: x[1]["total_pnl"]):
            vals = [
                rule, data["count"],
                f"¥{data['total_pnl']:+,.2f}",
                f"¥{data['avg_pnl']:+,.2f}",
                f"{data['win_rate']:.1f}%",
            ]
            for col, val in enumerate(vals, 1):
                cell = ws.cell(row=row, column=col, value=val)
                cell.alignment = ca; cell.border = tb
                if col == 3 and isinstance(data["total_pnl"], (int, float)) and data["total_pnl"] != 0:
                    cell.font = rf if data["total_pnl"] > 0 else gf
            row += 1

        widths = [22, 8, 12, 12, 10]
        for i, w in enumerate(widths, 1):
            ws.column_dimensions[openpyxl.utils.get_column_letter(i)].width = w

    def _sheet5_candidates(self, wb, hf, hfill, ca, tb):
        """新增 Sheet 5: 候选池分析"""
        ws = wb.create_sheet("候选池分析")
        headers = ["指标", "数值"]
        for col, h in enumerate(headers, 1):
            cell = ws.cell(row=1, column=col, value=h)
            cell.font = hf; cell.fill = hfill; cell.alignment = ca; cell.border = tb

        ca_info = self.candidate_analysis()
        rows = [
            ("日期", self.tracker.date),
            ("盘前候选", f"{ca_info['total']} 只"),
            ("竞价后候选", f"{ca_info['after_auction']} 只"),
            ("买入股票", f"{ca_info['bought']} 只"),
            ("买入率", f"{ca_info['buy_rate']:.1f}%"),
            ("买入总金额", f"¥{self.tracker.total_buy_amount:,.2f}"),
            ("卖出总金额", f"¥{self.tracker.total_sell_amount:,.2f}"),
        ]
        for row_idx, (label, value) in enumerate(rows, 2):
            cell_a = ws.cell(row=row_idx, column=1, value=label)
            cell_a.font = Font(name="微软雅黑", bold=True); cell_a.border = tb
            cell_b = ws.cell(row=row_idx, column=2, value=value)
            cell_b.border = tb; cell_b.alignment = Alignment(horizontal="right")

        # 下方列出具体买入的股票
        row = len(rows) + 3
        ws.cell(row=row, column=1, value="买入明细").font = Font(name="微软雅黑", bold=True)
        row += 1
        for b in self.tracker.buys:
            ws.cell(row=row, column=1, value=f"{b['time']} {b['stock']} {b.get('name', '')}").border = tb
            ws.cell(row=row, column=2, value=f"¥{b['amount']:,.0f} @ {b['price']:.2f} × {b['volume']}股").border = tb
            row += 1

        ws.column_dimensions["A"].width = 22
        ws.column_dimensions["B"].width = 30
