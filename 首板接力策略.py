# -*- coding: utf-8 -*-
"""
QMT 首板接力策略 —— 实盘可执行版

策略逻辑：
  1. 盘前：下载全市场日线数据，筛选出「昨日首次涨停且非一字板」的股票作为候选池
  2. 竞价（9:25）：剔除当日一字板开盘的标的
  3. 盘中：通过全推行情监控候选池，标的再次封板时立即买入
  4. 尾盘（14:50）：对持仓执行止盈/止损/破板卖出

依赖：MiniQMT 已启动并登录，xtquant 已安装
"""

import os
import sys
import time
import json
import datetime
import traceback
import threading
import requests
from xtquant import xtdata, xtconstant
from xtquant.xttrader import XtQuantTrader, XtQuantTraderCallback
from xtquant.xttype import StockAccount

# 共享库（结构化日志 / 分级推送 / 自动复盘）
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from shared.logger import StructuredLogger
from shared.notifier import TieredNotifyPusher
from shared.reporter import DailyReporter


# ============================================================
# 策略参数（按需修改）
# ============================================================
class Config:
    # --- 连接 ---
    ENV = "test"                     # 环境标识: test/prod，用于推送消息区分
    MINI_QMT_PATH = r"E:\QMT\ceshi\国金QMT交易端模拟\userdata_mini"
    SESSION_ID = 20250506
    ACCOUNT_ID = "86756097"
    ACCOUNT_TYPE = "STOCK"

    # --- 选股 ---
    MAX_HOLD = 3                     # 最大持仓只数
    LIMIT_UP_RATIO = 1.10            # 主板涨停比例（10%）
    PRE_BUY_RISE = 0.095            # 扫板触发涨幅（9.5%），提前买入避免封板后排不上队
    MIN_OPEN_RISE = 0.025           # 开盘涨幅下限（2.5%），开盘涨幅低于此值不买
    MAX_OPEN_RISE = 0.075           # 开盘涨幅上限（7.5%），开盘涨幅高于此值不买（太高追板风险大）

    # --- 资金 ---
    MAX_PER_STOCK = 10000            # 单只股票买入金额上限（元）
    POSITION_RATIO = 0.33            # 单只股票占总资产比例上限（33%，实际取min(总资产×比例, MAX_PER_STOCK)）
    MAX_DAILY_LOSS_RATIO = 0.05     # 日内最大亏损比例（5%），触发后停止交易

    # --- 时间 ---
    AUCTION_TIME = "092500"          # 竞价结束时间

    # --- 其他 ---
    LOG_FILE = f"strategy_log_{ENV}.txt"

    # --- 微信推送（WxPusher）---  留空则不启用

    WXPUSHER_APP_TOKEN = "AT_D6FFSU9xlHLMc3D0HT4TJft810KQUCH1"         # https://wxpusher.zjiecode.com 创建应用获取
    WXPUSHER_UIDS = ["UID_6hgECH29MkmAWSLmWXeModW3jNhp"]              # 关注公众号后，在「我的」页面查看 UID
    WXPUSHER_ALERT_UIDS = ["UID_6hgECH29MkmAWSLmWXeModW3jNhp"]         # 告警推送 UID（可填入值班人员）
    WXPUSHER_INFO_UIDS = ["UID_6hgECH29MkmAWSLmWXeModW3jNhp"]          # 普通推送 UID（可填入全员）


# 强制指定 xtdata 本地数据目录
# 注意：行情数据是交易所级别的公共数据，与券商无关，两个环境共用同一份数据即可
# 交易隔离由 XtQuantTrader 使用不同的 MINI_QMT_PATH 保证
_NEUTRAL_DATA_DIR = r"E:\QMT\code\market_data"
xtdata.data_dir = _NEUTRAL_DATA_DIR


def connect_xtdata():
    """连接 xtdata 行情服务器"""
    addrs = []
    try:
        from xtquant.xtconn import scan_available_server_addr
        addrs = scan_available_server_addr()
    except Exception:
        pass

    if not addrs:
        addrs = ["127.0.0.1:58610"]

    logger.info(f"可用行情服务器: {addrs}")
    xtdata.connect()
    logger.info(f"xtdata已连接, data_dir={xtdata.data_dir}")

# ============================================================
# 日志工具
# ============================================================
def log(msg: str):
    now = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    line = f"[{now}] {msg}"
    print(line, flush=True)
    try:
        with open(Config.LOG_FILE, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass


def _round2(x: float) -> float:
    """四舍五入保留2位小数（非银行家舍入），与交易所涨停价计算一致"""
    return int(x * 100 + 0.5 + 1e-9) / 100  # +1e-9 防止浮点精度导致下舍（如 11.054999... → 11.05 应为 11.06）


# ============================================================
# 全局状态
# ============================================================
class HoldState:
    """单只持仓股的盘中实时状态（用于卖出逻辑）"""
    __slots__ = ("tick_buffer", "highest_price", "highest_profit", "touched_limit",
                 "open_5min_low", "cost_price",
                 "limit_fail_time", "limit_fail_sold_half",
                 "auction_cut_done", "auction_cut_pending",
                 "avg_line_done", "waterfall_done",
                 "tail_close_done", "time_stop_done", "break_low_since",
                 "reached_5pct_before_0935",
                 "last_cum_vol", "last_cum_amt",
                 "_prices_0930_0935", "avg_line_after_done",
                 "time_decay_done", "open_crash_done",
                 "volume_dry_done", "trade_id")
    def __init__(self, cost_price: float):
        self.trade_id: str = ""            # 全链路追踪ID（买入后分配）
        self.tick_buffer: list = []        # [(timestamp, price, volume, amount), ...]
        self.highest_price: float = 0.0    # 当日最高价
        self.highest_profit: float = 0.0   # 当日最高涨幅（相对 cost）
        self.touched_limit: bool = False   # 是否触及过涨停
        self.open_5min_low: float = 0.0    # 9:35 最低价
        self.cost_price: float = cost_price
        self.limit_fail_time: str = ""     # 冲涨停回落首次触发时间
        self.limit_fail_sold_half: bool = False  # 是否已卖一半
        self.reached_5pct_before_0935: bool = False  # 9:35前到过+5%（用于时间止盈）
        # 一次性检查标记
        self.auction_cut_done: bool = False
        self.auction_cut_pending: bool = False  # 竞价低开已判定，等待9:30执行
        self.avg_line_done: bool = False
        self.waterfall_done: bool = False
        self.tail_close_done: bool = False
        self.time_stop_done: bool = False
        self.break_low_since: str = ""     # 跌破9:35低点的起始时间
        # 增量成交量追踪（get_full_tick 返回累计值，需做差值得单笔增量）
        self.last_cum_vol: float = 0.0
        self.last_cum_amt: float = 0.0
        self._prices_0930_0935: list = []   # 收集9:30-9:35所有价格，用于计算20%分位数
        self.avg_line_after_done: str = ""   # 9:45后持续VWAP压制最后触发时间(HHMM)
        self.time_decay_done: bool = False  # 11:00时间止损
        self.open_crash_done: bool = False  # 一字板开板跳水
        self.volume_dry_done: bool = False  # 13:00缩量阴跌


class State:
    def __init__(self):
        self.candidate: list = []                     # 竞价后候选池
        self.all_main_board: list = []                # 所有主板股票
        self.positions: dict = {}                     # 真实持仓 {stock_code: {"cost": float, "volume": int}}
        self.bought_today: set = set()                # 今日已买入/已持有（防重复买入）
        self.today_bought: set = set()               # 今日盘中实际买入的股票（T+1约束：今天买的不能卖）
        self.order_history: dict = {}                 # 委托记录 {order_id: stock_code}
        self.available_cash: float = 0.0              # 可用资金
        self.total_asset: float = 0.0                 # 总资产
        self.trading_enabled = True                   # 是否允许交易
        self.last_download_date = ""                  # 上次收盘后下载日期（防重复下载）
        self.auction_done = False                     # 今日竞价过滤是否已执行
        self.hold_states: dict = {}                   # {stock_code: HoldState} 持仓卖出状态
        self._window_closed_logged = False            # 10:30扫板窗口关闭提示是否已发出（每日重置）
        self._pre_market_refreshed = False            # 今日盘前数据刷新是否已完成


state = State()

# 线程锁：保护 execute_buy / _update_tick_buffer 的关键区（全推回调线程与主线程竞态）
_state_lock = threading.Lock()


# ============================================================
# 当日交易跟踪器
# ============================================================
class DailyTracker:
    """记录当日所有交易和资产快照，用于收盘总结和 Excel 导出"""
    def __init__(self):
        self.date: str = datetime.date.today().strftime("%Y%m%d")
        self.buys: list = []         # [{time, stock, name, price, volume, amount}, ...]
        self.sells: list = []        # [{time, stock, name, price, volume, amount, cost, pnl, pnl_pct, reason}, ...]
        self.start_asset: float = 0.0
        self.prev_day_asset: float = 0.0  # 上个交易日收盘资产（从文件读取）
        self.end_cash: float = 0.0
        self.end_asset: float = 0.0
        self.candidates_count: int = 0
        self.candidates_after_auction: int = 0

    def record_buy(self, stock: str, price: float, volume: int, amount: float):
        self.buys.append({
            "time": datetime.datetime.now().strftime("%H:%M:%S"),
            "stock": stock,
            "name": NotifyPusher._name(stock),
            "price": price,
            "volume": volume,
            "amount": amount,
        })

    def record_sell(self, stock: str, price: float, volume: int, amount: float,
                    cost: float, reason: str):
        pnl = amount - cost * volume if cost > 0 and volume > 0 else 0.0
        pnl_pct = (price - cost) / cost * 100 if cost > 0 else 0.0
        self.sells.append({
            "time": datetime.datetime.now().strftime("%H:%M:%S"),
            "stock": stock,
            "name": NotifyPusher._name(stock),
            "price": price,
            "volume": volume,
            "amount": amount,
            "cost": cost,
            "pnl": pnl,
            "pnl_pct": pnl_pct,
            "reason": reason,
        })

    @property
    def total_buy_amount(self) -> float:
        return sum(b["amount"] for b in self.buys)

    @property
    def total_sell_amount(self) -> float:
        return sum(s["amount"] for s in self.sells)

    @property
    def total_pnl(self) -> float:
        return sum(s["pnl"] for s in self.sells)

    @property
    def win_count(self) -> int:
        return sum(1 for s in self.sells if s["pnl"] > 0)

    @property
    def win_rate(self) -> float:
        return self.win_count / len(self.sells) * 100 if self.sells else 0.0

    def asset_change(self) -> float:
        if self.prev_day_asset > 0:
            return self.end_asset - self.prev_day_asset
        return 0.0

    def asset_change_pct(self) -> float:
        if self.prev_day_asset > 0:
            return (self.end_asset - self.prev_day_asset) / self.prev_day_asset * 100
        return 0.0

    def save_asset_snapshot(self, cash: float, asset: float):
        """保存当日收盘资产到本地文件，供下一交易日比较"""
        snap = {"date": self.date, "cash": cash, "total_asset": asset}
        try:
            os.makedirs("trade_logs", exist_ok=True)
            with open("trade_logs/last_asset.json", "w", encoding="utf-8") as f:
                json.dump(snap, f)
        except Exception:
            pass

    def load_prev_asset(self):
        """加载上个交易日的资产快照"""
        try:
            with open("trade_logs/last_asset.json", "r", encoding="utf-8") as f:
                snap = json.load(f)
            if snap.get("date") != self.date:
                self.prev_day_asset = snap.get("total_asset", 0.0)
                return self.prev_day_asset
        except Exception:
            pass
        return 0.0


tracker = DailyTracker()

# 初始化结构化日志器（每日轮转，保留30天）
logger = StructuredLogger(Config.LOG_FILE, level="INFO", max_days=30)
# 初始化分级推送器（告警通道 + 普通通道）
push = TieredNotifyPusher(
    app_token=Config.WXPUSHER_APP_TOKEN,
    alert_uids=Config.WXPUSHER_ALERT_UIDS,
    info_uids=Config.WXPUSHER_INFO_UIDS,
    env=Config.ENV,
)
# 初始化复盘报告生成器
reporter = DailyReporter(tracker, state, logger)

# ============================================================
# 盘中状态持久化（用于盘中崩溃重启后恢复）
# ============================================================
_INTRA_STATE_FILE = "trade_logs/intraday_state.json"


def _save_intraday_state():
    """将关键盘中状态写入本地文件，用于崩溃重启后恢复"""
    try:
        os.makedirs("trade_logs", exist_ok=True)
        data = {
            "date": datetime.date.today().strftime("%Y%m%d"),
            "bought_today": list(state.bought_today),
            "today_bought": list(state.today_bought),
            "sell_blocked": list(_sell_blocked),
            "sell_blocked_until": {k: v for k, v in _sell_blocked_until.items()},
        }
        with open(_INTRA_STATE_FILE, "w", encoding="utf-8") as f:
            json.dump(data, f)
    except Exception:
        pass


def _load_intraday_state() -> bool:
    """从本地文件恢复盘中状态。返回 True 表示成功恢复。"""
    try:
        with open(_INTRA_STATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        if data.get("date") != datetime.date.today().strftime("%Y%m%d"):
            return False  # 非今日数据，不恢复
        for s in data.get("bought_today", []):
            state.bought_today.add(s)
        for s in data.get("today_bought", []):
            state.today_bought.add(s)
        for s in data.get("sell_blocked", []):
            _sell_blocked.add(s)
        for s, ts in data.get("sell_blocked_until", {}).items():
            if time.time() < ts:
                _sell_blocked_until[s] = ts
        logger.info(f"📦 已恢复盘中状态: bought_today={len(state.bought_today)} today_bought={len(state.today_bought)} "
            f"sell_blocked={len(_sell_blocked)} sell_blocked_until={len(_sell_blocked_until)}")
        return True
    except Exception:
        return False


def generate_excel_report():
    """生成当日交易记录 Excel 文件"""
    try:
        import openpyxl
        from openpyxl.styles import Font, Alignment, PatternFill, Border, Side
    except ImportError:
        logger.warning("⚠ openpyxl 未安装，跳过 Excel 生成")
        return

    os.makedirs("trade_logs", exist_ok=True)
    filename = f"trade_logs/{tracker.date}_交易记录.xlsx"
    wb = openpyxl.Workbook()

    # --- 样式定义 ---
    header_font = Font(name="微软雅黑", bold=True, size=11)
    header_fill = PatternFill(start_color="4472C4", end_color="4472C4", fill_type="solid")
    header_font_white = Font(name="微软雅黑", bold=True, size=11, color="FFFFFF")
    center_align = Alignment(horizontal="center", vertical="center")
    thin_border = Border(
        left=Side(style="thin"), right=Side(style="thin"),
        top=Side(style="thin"), bottom=Side(style="thin"),
    )
    red_font = Font(name="微软雅黑", color="FF0000")
    green_font = Font(name="微软雅黑", color="008000")

    # ============ Sheet 1: 交易明细 ============
    ws1 = wb.active
    ws1.title = "交易明细"
    headers1 = ["时间", "方向", "代码", "名称", "价格", "数量", "金额", "成本价", "盈亏", "盈亏%", "原因"]
    for col, h in enumerate(headers1, 1):
        cell = ws1.cell(row=1, column=col, value=h)
        cell.font = header_font_white
        cell.fill = header_fill
        cell.alignment = center_align
        cell.border = thin_border

    row = 2
    # 按时间排序合并买卖记录
    all_trades = []
    for b in tracker.buys:
        all_trades.append(("买入", b))
    for s in tracker.sells:
        all_trades.append(("卖出", s))
    all_trades.sort(key=lambda x: x[1]["time"])

    for direction, t in all_trades:
        data = [
            t["time"], direction, t["stock"], t["name"],
            round(t["price"], 2), t["volume"], round(t["amount"], 2),
        ]
        if direction == "卖出":
            data += [round(t["cost"], 2), round(t["pnl"], 2), f"{t['pnl_pct']:.2f}%", t["reason"]]
        else:
            data += ["—", "—", "—", "—"]
        for col, val in enumerate(data, 1):
            cell = ws1.cell(row=row, column=col, value=val)
            cell.alignment = center_align
            cell.border = thin_border
            # 盈亏颜色
            if col == 9 and isinstance(val, (int, float)) and val != 0:
                cell.font = red_font if val > 0 else green_font
        row += 1

    # 列宽
    widths1 = [10, 6, 14, 12, 10, 8, 12, 10, 10, 8, 28]
    for i, w in enumerate(widths1, 1):
        ws1.column_dimensions[openpyxl.utils.get_column_letter(i)].width = w

    # ============ Sheet 2: 每日统计 ============
    ws2 = wb.create_sheet("每日统计")
    stats = [
        ("日期", tracker.date),
        ("候选池（盘前）", f"{tracker.candidates_count} 只"),
        ("候选池（竞价后）", f"{tracker.candidates_after_auction} 只"),
        ("买入笔数", f"{len(tracker.buys)} 笔"),
        ("卖出笔数", f"{len(tracker.sells)} 笔"),
        ("总买入金额", f"¥{tracker.total_buy_amount:,.2f}"),
        ("总卖出金额", f"¥{tracker.total_sell_amount:,.2f}"),
        ("实现盈亏", f"¥{tracker.total_pnl:+,.2f}"),
        ("胜率", f"{tracker.win_rate:.1f}% ({tracker.win_count}/{len(tracker.sells)})" if tracker.sells else "—"),
        ("开盘前资产", f"¥{tracker.start_asset:,.2f}"),
        ("收盘资产", f"¥{tracker.end_asset:,.2f}"),
        ("资产变化", f"¥{tracker.asset_change():+,.2f} ({tracker.asset_change_pct():+.2f}%)"),
        ("上交易日资产", f"¥{tracker.prev_day_asset:,.2f}" if tracker.prev_day_asset > 0 else "（无记录）"),
    ]
    for row_idx, (label, value) in enumerate(stats, 1):
        cell_a = ws2.cell(row=row_idx, column=1, value=label)
        cell_a.font = Font(name="微软雅黑", bold=True)
        cell_a.border = thin_border
        cell_b = ws2.cell(row=row_idx, column=2, value=value)
        cell_b.border = thin_border
        cell_b.alignment = Alignment(horizontal="right")
    ws2.column_dimensions["A"].width = 18
    ws2.column_dimensions["B"].width = 25

    # ============ Sheet 3: 持仓快照 ============
    ws3 = wb.create_sheet("持仓快照")
    headers3 = ["代码", "名称", "持仓数量", "成本价", "现价", "市值", "浮动盈亏"]
    for col, h in enumerate(headers3, 1):
        cell = ws3.cell(row=1, column=col, value=h)
        cell.font = header_font_white
        cell.fill = header_fill
        cell.alignment = center_align
        cell.border = thin_border

    row3 = 2
    for stock, pos in state.positions.items():
        name = NotifyPusher._name(stock)
        cost = pos.get("cost", 0)
        vol = pos.get("volume", 0)
        # 尝试获取最新价
        try:
            tick = xtdata.get_full_tick([stock])
            now_price = tick[stock].get("lastPrice", 0) if tick and stock in tick else 0
        except Exception:
            now_price = 0
        market_val = now_price * vol if now_price > 0 else 0
        float_pnl = (now_price - cost) * vol if cost > 0 and now_price > 0 else 0
        float_pnl_pct = (now_price - cost) / cost * 100 if cost > 0 and now_price > 0 else 0

        data3 = [stock, name, vol, round(cost, 2), round(now_price, 2) if now_price else "—",
                 round(market_val, 2) if market_val else "—",
                 f"¥{float_pnl:+,.2f} ({float_pnl_pct:+.2f}%)" if now_price > 0 else "—"]
        for col, val in enumerate(data3, 1):
            cell = ws3.cell(row=row3, column=col, value=val)
            cell.alignment = center_align
            cell.border = thin_border
        row3 += 1
    widths3 = [14, 12, 10, 10, 10, 12, 22]
    for i, w in enumerate(widths3, 1):
        ws3.column_dimensions[openpyxl.utils.get_column_letter(i)].width = w

    try:
        wb.save(filename)
        logger.info(f"📁 Excel 报告已生成: {filename}")
    except Exception as e:
        logger.warning(f"⚠ Excel 保存失败: {e}")


# ============================================================
# 微信推送（WxPusher）
# ============================================================
class NotifyPusher:
    """通过 WxPusher 推送消息到微信。token 为空时自动禁用。"""

    API_URL = "https://wxpusher.zjiecode.com/api/send/message"
    _name_cache = {}

    def __init__(self, app_token: str, uids: list):
        self.app_token = app_token
        self.uids = uids
        self.enabled = bool(app_token and uids)

    @classmethod
    def _name(cls, stock: str) -> str:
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

    def send(self, title: str, content: str):
        if not self.enabled:
            return
        env_tag = "[测试]" if Config.ENV == "test" else "[生产]"
        threading.Thread(target=self._do_send, args=(f"{env_tag} {title}", content), daemon=True).start()

    def _do_send(self, title: str, content: str):
        now = datetime.datetime.now().strftime("%H:%M:%S")
        md = f"## {title}\n> {now}\n\n{content}"
        body = {
            "appToken": self.app_token,
            "content": md,
            "contentType": 3,
            "uids": self.uids,
        }
        try:
            resp = requests.post(self.API_URL, json=body, timeout=10)
            data = resp.json()
            if data.get("code") != 1000:
                logger.info(f"微信推送失败: {data}")
        except Exception:
            pass

    def on_startup(self):
        tracker.load_prev_asset()
        asset_info = f"可用资金：**¥{state.available_cash:,.0f}**\n总资产：**¥{state.total_asset:,.0f}**"
        if tracker.prev_day_asset > 0:
            change = state.total_asset - tracker.prev_day_asset
            change_pct = change / tracker.prev_day_asset * 100
            asset_info += f"\n较上交易日：{'**+' if change >= 0 else '**'}{change:,.0f}** ({change_pct:+.2f}%)"
        self.send(
            "🚀 首板接力 · 启动",
            f"候选池：**{len(state.candidate)}** 只\n\n{asset_info}",
        )

    def on_buy(self, stock: str, volume: int, price: float, amount: float):
        self.send(
            f"💰 买入 · {self._name(stock)}",
            f"价格：**¥{price:.2f}**\n"
            f"数量：**{volume}** 股 | 金额：**¥{amount:,.0f}**\n"
            f"持仓：**{len(state.bought_today)}/{Config.MAX_HOLD}** | "
            f"剩余可用：**¥{state.available_cash:,.0f}**",
        )

    def on_sell(self, stock: str, volume: int, price: float, amount: float,
                cost: float, reason: str):
        pnl = amount - cost * volume if cost > 0 else 0
        pnl_pct = (price - cost) / cost * 100 if cost > 0 else 0
        emoji = "🟢" if pnl >= 0 else "🔴"
        self.send(
            f"{emoji} 卖出 · {self._name(stock)}",
            f"价格：**¥{price:.2f}** | 数量：**{volume}** 股\n"
            f"盈亏：**{'+' if pnl >= 0 else ''}{pnl:,.0f}** 元 "
            f"({pnl_pct:+.2f}%)\n"
            f"原因：{reason}",
        )

    def on_error(self, stock: str, error_msg: str):
        self.send(f"⚠ 委托失败 · {self._name(stock)}", error_msg)

    def on_disconnected(self):
        self.send("🔌 连接断开", "MiniQMT 交易连接已断开，请检查！")

    def on_daily_summary(self):
        """收盘后推送当日总结"""
        end_positions = len(state.positions)
        lines = [
            f"日期：**{tracker.date}**",
            "",
            f"📊 **交易统计**",
            f"买入：**{len(tracker.buys)}** 笔 | 卖出：**{len(tracker.sells)}** 笔",
            f"总买入：**¥{tracker.total_buy_amount:,.0f}** | 总卖出：**¥{tracker.total_sell_amount:,.0f}**",
        ]
        if tracker.sells:
            lines.append(
                f"实现盈亏：**{'+' if tracker.total_pnl >= 0 else ''}{tracker.total_pnl:,.0f}** 元 | "
                f"胜率：**{tracker.win_rate:.0f}%** ({tracker.win_count}/{len(tracker.sells)})"
            )
        lines += [
            "",
            f"💼 **资产**",
            f"开盘前：**¥{tracker.start_asset:,.0f}** | 收盘：**¥{tracker.end_asset:,.0f}**",
            f"变化：**{'+' if tracker.asset_change() >= 0 else ''}{tracker.asset_change():,.0f}** "
            f"({tracker.asset_change_pct():+.2f}%)",
        ]
        if tracker.prev_day_asset > 0:
            chg = tracker.end_asset - tracker.prev_day_asset
            chg_pct = chg / tracker.prev_day_asset * 100
            lines.append(f"较上交易日：**{'+' if chg >= 0 else ''}{chg:,.0f}** ({chg_pct:+.2f}%)")
        lines += [
            "",
            f"📦 **当前持仓**：**{end_positions}** 只",
        ]
        if state.positions:
            for s, p in state.positions.items():
                try:
                    tick = xtdata.get_full_tick([s])
                    np_ = tick[s].get("lastPrice", 0) if tick and s in tick else 0
                except Exception:
                    np_ = 0
                cost_ = p.get("cost", 0)
                fpnl = (np_ - cost_) * p["volume"] if np_ > 0 and cost_ > 0 else 0
                fpnl_pct = (np_ - cost_) / cost_ * 100 if cost_ > 0 and np_ > 0 else 0
                e = "🟢" if fpnl >= 0 else "🔴"
                lines.append(
                    f"{e} {self._name(s)} | {p['volume']}股 | "
                    f"成本¥{cost_:.2f} 现价¥{np_:.2f} | "
                    f"浮动{'+' if fpnl >= 0 else ''}{fpnl:+.0f}({fpnl_pct:+.1f}%)"
                )
        self.send("📈 首板接力 · 收盘总结", "\n".join(lines))


# 初始化推送器（已迁移至 TieredNotifyPusher，见 tracker 下方）
# push = NotifyPusher(Config.WXPUSHER_APP_TOKEN, Config.WXPUSHER_UIDS)


# ============================================================
# Part 1 — 数据下载
# ============================================================
def download_all_data():
    """下载板块分类 + 全市场主板股票的日线数据"""
    logger.info("检查板块分类数据...")
    try:
        existing_sectors = xtdata.get_sector_list()
        if existing_sectors and len(existing_sectors) > 0:
            logger.info(f"板块数据已存在（{len(existing_sectors)} 个板块），跳过下载")
        else:
            logger.info("板块数据不存在，开始下载...")
            xtdata.download_sector_data()
            logger.info("板块分类数据下载完成")
    except Exception as e:
        logger.info(f"板块数据处理失败: {e}")

    logger.info("获取沪深A股列表...")
    try:
        all_stocks = xtdata.get_stock_list_in_sector("沪深A股")
    except Exception as e:
        logger.info(f"获取股票列表失败: {e}")
        return []

    # 过滤主板（00/60 开头，排除 688 科创板）
    main_board = [
        s for s in all_stocks
        if (s.split(".")[0][:2] in ("00", "60")
            and not s.split(".")[0].startswith("688"))
    ]
    total = len(main_board)
    logger.info(f"主板股票共 {total} 只，开始下载日线数据...")

    start_time = time.time()
    success = 0
    fail = 0

    for i, stock in enumerate(main_board):
        try:
            xtdata.download_history_data(
                stock_code=stock,
                period="1d",
                start_time="",
                end_time="",
                incrementally=True,
            )
            success += 1
        except Exception:
            fail += 1
            continue

        # 每 200 只打一行日志（PyCharm / 终端都能看到）
        if (i + 1) % 200 == 0:
            elapsed = time.time() - start_time
            pct = (i + 1) / total * 100
            eta = elapsed / ((i + 1) / total) - elapsed if (i + 1) > 0 else 0
            eta_str = f"{eta:.0f}s" if eta < 120 else f"{eta/60:.1f}min"
            logger.info(f"  下载进度: {i+1}/{total} ({pct:.0f}%) | 耗时 {elapsed:.0f}s | 预计剩余 {eta_str}")

    elapsed = time.time() - start_time
    logger.info(
        f"日线数据下载完成 | 成功 {success} | 失败 {fail} | "
        f"总计 {total} | 耗时 {elapsed:.1f}s"
    )
    time.sleep(2)  # 等待写入磁盘
    return main_board


# ============================================================
# Part 2 — 盘前选股（昨日首板，非一字板）
# ============================================================
def screen_first_board(stock_list: list) -> list:
    """
    筛选昨日首次涨停且非一字板的股票。
    通过交易日列表精确定位「昨天」「前天」，避免周末/节假日导致日期偏移。
    返回：候选列表 [stock_code, ...]
    """
    candidates = []

    # 1. 用交易日列表精确定位：需要4个交易日来验证「首板」
    all_trading_dates = xtdata.get_trading_dates("SZ", count=-1)
    if len(all_trading_dates) < 4:
        logger.error("❌ 交易日数据不足（需至少4个），无法筛选")
        return candidates

    # get_trading_dates 返回毫秒时间戳，转换为 YYYYMMDD 字符串
    def _to_date_str(ms_timestamp: int) -> str:
        return datetime.datetime.fromtimestamp(ms_timestamp / 1000).strftime("%Y%m%d")

    today_calendar = datetime.date.today().strftime("%Y%m%d")
    latest_trading = _to_date_str(all_trading_dates[-1])

    # 如果最新交易日就是今天（即今天是交易日，且我们在盘前/盘中运行），
    # 则"昨天(已完成)"应取 [-2]，否则取 [-1]
    if latest_trading == today_calendar:
        yesterday = _to_date_str(all_trading_dates[-2])
        day_before = _to_date_str(all_trading_dates[-3])
        two_days_before = _to_date_str(all_trading_dates[-4])
    else:
        yesterday = _to_date_str(all_trading_dates[-1])
        day_before = _to_date_str(all_trading_dates[-2])
        two_days_before = _to_date_str(all_trading_dates[-3])

    logger.info(
        f"交易日定位: 今天={today_calendar} | 最新交易日={latest_trading} | "
        f"昨天={yesterday} | 前天={day_before} | 大前天={two_days_before}"
    )

    # 2. 批量取本地日线数据（用 count 不用 start/end，避免数据匹配不上）
    kline = xtdata.get_local_data(
        stock_list=stock_list,
        period="1d",
        field_list=["open", "close"],
        count=-1,
        dividend_type="none",
    )

    logger.info(f"kline 返回股票数: {len(kline)} / 请求数: {len(stock_list)}")

    # 统计各层过滤数量
    stats = {"total": 0, "st": 0, "no_data": 0, "no_date": 0, "zero_price": 0,
             "zero_close": 0, "cond1_fail": 0, "cond2_fail": 0, "cond3_fail": 0}

    for i, stock in enumerate(stock_list):
        if (i + 1) % 500 == 0:
            logger.info(f"  扫描进度: {i + 1}/{len(stock_list)}")

        try:
            stats["total"] += 1

            # 过滤 ST / *ST / 退市
            detail = xtdata.get_instrument_detail(stock)
            if not detail:
                stats["no_data"] += 1
                continue
            name = detail.get("InstrumentName", "")
            if "ST" in name or "退" in name:
                stats["st"] += 1
                continue

            if stock not in kline:
                stats["no_data"] += 1
                continue

            df = kline[stock]
            if len(df) < 4:
                stats["no_data"] += 1
                continue

            # 按日期索引精确定位
            if two_days_before not in df.index or day_before not in df.index or yesterday not in df.index:
                stats["no_date"] += 1
                continue

            two_pre_close = float(df.loc[two_days_before, "close"])
            pre_close = float(df.loc[day_before, "close"])
            yes_close = float(df.loc[yesterday, "close"])
            yes_open = float(df.loc[yesterday, "open"])

            if two_pre_close == 0 or pre_close == 0:
                stats["zero_price"] += 1
                continue

            # 目标交易日数据未就绪（QMT 尚未发布最新收盘数据，如周末/节假日）
            if yes_close == 0 or yes_open == 0:
                stats["zero_close"] += 1
                continue

            # 计算理论涨停价
            yes_limit_up = _round2(pre_close * Config.LIMIT_UP_RATIO)
            pre_limit_up = _round2(two_pre_close * Config.LIMIT_UP_RATIO)

            # 条件1：昨天涨停（收盘价 == 涨停价）
            if yes_close != yes_limit_up:
                stats["cond1_fail"] += 1
                continue

            # 条件2：昨天非一字板（开盘价 != 涨停价）
            if yes_open == yes_limit_up:
                stats["cond2_fail"] += 1
                continue

            # 条件3：前天非涨停（确认为"首板"，排除连板股）
            if pre_close == pre_limit_up:
                stats["cond3_fail"] += 1
                continue

            # 涨幅仅用于日志展示
            yes_rise = (yes_close - pre_close) / pre_close
            yes_open_rise = (yes_open - pre_close) / pre_close
            pre_rise = (pre_close - two_pre_close) / two_pre_close

            candidates.append(stock)
            logger.info(f"  ✅ 选中: {stock} ({name}) | 昨涨: {yes_rise*100:.1f}% | 昨开: {yes_open_rise*100:.1f}% | 前涨: {pre_rise*100:.1f}%")

        except Exception:
            continue

    logger.info(f"筛选结束，候选池共 {len(candidates)} 只")
    logger.info(f"过滤统计: 扫描={stats['total']} | ST={stats['st']} | 无数据={stats['no_data']} | 缺日期={stats['no_date']} | "
        f"零价={stats['zero_price']} | 收盘未就绪={stats['zero_close']} | 非涨停={stats['cond1_fail']} | 一字板={stats['cond2_fail']} | 连板={stats['cond3_fail']}")
    if stats["zero_close"] > 0:
        logger.warning(f"⚠ 目标交易日 {yesterday} 的收盘数据尚未就绪（{stats['zero_close']} 只股票收盘价为0），"
                       "可能是周末/节假日，等待数据发布后再运行")
    return candidates


# ============================================================
# Part 3 — 竞价过滤
# ============================================================
def auction_filter(candidates: list) -> list:
    """剔除竞价结束后一字板开盘的标的（9:25 后调用）"""
    result = []
    no_data_count = 0
    logger.info(f"开始竞价过滤（当前候选 {len(candidates)} 只）...")

    for stock in candidates:
        try:
            tick = xtdata.get_full_tick([stock])
            if not tick or stock not in tick:
                result.append(stock)  # 无数据时保留，后续轮询重试
                no_data_count += 1
                continue

            data = tick[stock]
            today_open = data.get("open", 0)
            last_close = data.get("lastClose", 0)
            if last_close == 0 or today_open == 0:
                result.append(stock)  # 数据不完整时保留
                no_data_count += 1
                continue

            limit_up = _round2(last_close * Config.LIMIT_UP_RATIO)

            # 条件：非一字板开盘（开盘价 != 涨停价）
            if today_open < limit_up:
                result.append(stock)
            else:
                gap_pct = (today_open - last_close) / last_close * 100
                logger.error(f"  ❌ 剔除（一字板）: {stock} 开盘价{today_open}=涨停{limit_up} (+{gap_pct:.1f}%)")

        except Exception:
            result.append(stock)  # 异常时保留
            no_data_count += 1

    removed = len(candidates) - len(result)
    if no_data_count > 0:
        logger.info(f"  竞价过滤: {no_data_count} 只无数据/异常 → 保留候选待后续重试")
    logger.info(f"竞价过滤完成，剔除 {removed} 只一字板，剩余 {len(result)} 只")
    return result


# ============================================================
# Part 4 — 盘中监控（全推行情回调）
# ============================================================
# 盘中监控心跳（模块级变量，回调中更新）
_heartbeat = {"last_minute": "", "callback_fired": False}

def _parse_tick(tick_raw):
    """兼容不同API版本的tick字段名，返回 (现价, 昨收, 开盘价)"""
    if tick_raw is None:
        return 0, 0, 0
    lp = next((tick_raw.get(k) for k in ("lastPrice", "close", "LastPrice") if tick_raw.get(k) is not None), 0)
    lc = next((tick_raw.get(k) for k in ("lastClose", "preClose", "LastClose") if tick_raw.get(k) is not None), 0)
    op = next((tick_raw.get(k) for k in ("open", "Open") if tick_raw.get(k) is not None), 0)
    return float(lp), float(lc), float(op)

def on_whole_quote_tick(data: dict):
    """
    全推行情回调
    data: { stock_code: dict(tick_fields), ... }
    注意：tick 缓冲更新不受熔断影响，确保卖出检查始终有实时数据。
    """
    now = datetime.datetime.now()
    now_str = now.strftime("%H%M%S")

    # 首次回调确认（排查回调是否被调用）
    if not _heartbeat["callback_fired"]:
        _heartbeat["callback_fired"] = True
        sample = next(iter(data), None)
        if sample and data[sample] is not None:
            sample_fields = list(data[sample].keys())[:10] if isinstance(data[sample], dict) else f"type={type(data[sample])}"
            logger.info(f"📡 全推回调首次触发! 数据量={len(data)} 样本={sample} 字段={sample_fields}")
        else:
            logger.info(f"📡 全推回调首次触发! 但数据为空")

    # --- 1) 更新持仓股的 tick 缓冲（始终运行，不受 trading_enabled 熔断影响） ---
    if "093000" <= now_str <= "150000":
        for stock in data:
            if stock not in state.hold_states:
                continue
            try:
                last_price, last_close, open_price = _parse_tick(data[stock])
                if last_price > 0:
                    hs = state.hold_states[stock]
                    _update_tick_buffer(stock, hs, now_str, last_price, data[stock])
                    # 更新最高价/最高涨幅/是否摸板
                    if last_price > hs.highest_price:
                        hs.highest_price = last_price
                    cost = hs.cost_price if hs.cost_price > 0 else last_close
                    profit = (last_price - cost) / cost if cost > 0 else 0
                    if profit > hs.highest_profit:
                        hs.highest_profit = profit
                    limit_up = _round2(last_close * Config.LIMIT_UP_RATIO)
                    if last_price >= limit_up:
                        hs.touched_limit = True
                    # 记录9:35前是否到过+5%（用于时间止盈检查）
                    if not hs.reached_5pct_before_0935 and "093000" <= now_str <= "093500":
                        if profit >= 0.05:
                            hs.reached_5pct_before_0935 = True
                            logger.info(f"  ⏰ [{stock}] 9:35前触发+5%标记 (现价{last_price} 涨幅+{profit*100:.1f}%)")
            except Exception:
                continue

    # --- 2) 扫板买入扫描（受熔断控制，仅在 trading_enabled=True + 未满仓 + 9:30~10:30 执行） ---
    if not state.trading_enabled:
        return
    if len(state.bought_today) >= Config.MAX_HOLD:
        return
    if not ("093000" <= now_str <= "103000"):
        return

    # 动态淘汰：全推回调也能触发候选池清理
    _filter_candidates_dynamic(data)

    max_rise = 0.0
    max_stock = ""
    tracked = 0

    for stock in data:
        if stock not in state.candidate:
            continue
        if stock in state.bought_today:
            continue

        try:
            # data[stock] 是 dict（非 list），直接传入 _parse_tick
            last_price, last_close, open_price = _parse_tick(data[stock])
            if last_close == 0:
                continue

            rise = (last_price - last_close) / last_close
            tracked += 1

            # 跟踪最高涨幅
            if rise > max_rise:
                max_rise = rise
                max_stock = stock

            # 接近涨停时追踪日志（≥ 5%），每分钟每只股票最多记一次
            if rise >= 0.05:
                now_min = now.strftime("%H%M")
                if _candidate_logged.get(stock) != now_min:
                    _candidate_logged[stock] = now_min
                    name = NotifyPusher._name(stock)
                    logger.info(f"  🔍 候选接近: {name} | 现价{last_price:.2f} +{rise*100:.1f}% | 涨停{_round2(last_close*Config.LIMIT_UP_RATIO)}")

            # 扫板触发：涨幅 >= 9.5%，但排除开盘即涨停（一字板）
            should_buy, skip_reason = _should_buy(stock, last_price, last_close, open_price)
            if skip_reason:
                logger.info(f"  🚫 [{stock}] {skip_reason}")
                continue
            if should_buy:
                limit_up = _round2(last_close * Config.LIMIT_UP_RATIO)
                open_rise = (open_price - last_close) / last_close if last_close > 0 else 0
                logger.info(f"  🎯 [{stock}] 扫板触发! 现价{last_price}≥{_round2(last_close*(1+Config.PRE_BUY_RISE))} 涨停{limit_up} 开盘涨幅+{open_rise*100:.1f}% → 执行买入")
                execute_buy(stock, last_price, last_close, limit_up)

        except Exception:
            continue

    # 心跳日志：每 5 分钟打印一次
    minute_bucket = now.strftime("%H:%M")[:4] + "0"  # 按5分钟取整
    if minute_bucket != _heartbeat["last_minute"] and tracked > 0:
        _heartbeat["last_minute"] = minute_bucket
        logger.info(f"💓 盘中监控正常 | 时间={now.strftime('%H:%M:%S')} | 候选追踪={tracked} | "
            f"最高: {NotifyPusher._name(max_stock) if max_stock else '无'} +{max_rise*100:.1f}%")


# 轮询兜底（模块级变量）
_poll_timer = {"last_poll": 0}


def _filter_candidates_dynamic(ticks: dict):
    """动态淘汰候选池中已经确定不会买入的股票（仅移除，不新增）。
    淘汰条件（需tick数据已到达）：
      1. 一字板开盘（open_price >= limit_up）
      2. 开盘涨幅不在 +2.5%~+7.5% 区间
    这些条件与 _should_buy 的硬拒绝完全一致，移除后不影响买入逻辑。
    """
    to_remove = []
    for stock in state.candidate:
        if stock not in ticks:
            continue  # 数据未到，保留（下次再判断）
        try:
            last_price, last_close, open_price = _parse_tick(ticks[stock])
            if last_close == 0 or open_price <= 0:
                continue  # 数据不完整，保留
            limit_up = _round2(last_close * Config.LIMIT_UP_RATIO)
            # 一字板 → 淘汰
            if open_price >= limit_up:
                to_remove.append((stock, "一字板开盘"))
                continue
            # 开盘涨幅不在区间 → 淘汰
            open_rise = (open_price - last_close) / last_close
            if open_rise < Config.MIN_OPEN_RISE or open_rise > Config.MAX_OPEN_RISE:
                to_remove.append((stock, f"开盘涨幅+{open_rise*100:.1f}%"))
        except Exception:
            continue

    for stock, reason in to_remove:
        state.candidate.remove(stock)
        name = NotifyPusher._name(stock)
        logger.info(f"  🗑 动态淘汰 [{name}] — {reason}")


def poll_candidates(ticks: dict = None):
    """定时轮询候选池，兜底方案（防止全推回调未触发）。
    ticks 参数可选：如果外部已获取全量 tick，可直接传入以避免重复 API 调用。
    """
    if not state.trading_enabled:
        return
    if len(state.bought_today) >= Config.MAX_HOLD:
        return
    if not state.candidate:
        return

    # 仅在 9:30~10:30 轮询扫板
    now_str = datetime.datetime.now().strftime("%H%M%S")
    if not ("093000" <= now_str <= "103000"):
        return

    now = time.time()
    if now - _poll_timer["last_poll"] < 3:
        return  # 每 3 秒轮询一次
    _poll_timer["last_poll"] = now

    if ticks is None:
        try:
            ticks = xtdata.get_full_tick(state.candidate)
        except Exception:
            return

    if not ticks:
        return

    # 动态淘汰：移除一字板开盘 / 开盘涨幅不在区间的候选股（tick已到）
    _filter_candidates_dynamic(ticks)
    if not state.candidate:
        return

    for stock in state.candidate:
        if stock in state.bought_today:
            continue
        if stock not in ticks:
            continue

        try:
            td = ticks[stock]
            last_price, last_close, open_price = _parse_tick(td)

            if last_close == 0 or last_price == 0:
                continue

            limit_up = _round2(last_close * Config.LIMIT_UP_RATIO)
            pre_buy_price = _round2(last_close * (1 + Config.PRE_BUY_RISE))

            if last_price >= pre_buy_price:
                should_buy, skip_reason = _should_buy(stock, last_price, last_close, open_price)
                if skip_reason:
                    logger.info(f"  🚫 [{stock}] 轮询: {skip_reason}")
                    continue
                if should_buy:
                    logger.info(f"  🎯 [{stock}] 轮询扫板触发! 现价{last_price}≥{pre_buy_price} 开盘涨幅+{(open_price-last_close)/last_close*100 if last_close>0 else 0:.1f}% → 执行买入")
                    execute_buy(stock, last_price, last_close, limit_up)
        except Exception:
            continue


def _should_buy(stock, last_price, last_close, open_price):
    """买入触发条件公共判断（全推通道和轮询通道共用）。
    返回: (should_buy: bool, reason: str)
      - should_buy=True:  满足所有条件，可以买入
      - should_buy=False, reason="":  未触发（价格未到扫板线），正常跳过
      - should_buy=False, reason!="": 明确拒绝（一字板/开盘涨幅不符），记录日志
    """
    limit_up = _round2(last_close * Config.LIMIT_UP_RATIO)
    pre_buy_price = _round2(last_close * (1 + Config.PRE_BUY_RISE))
    if last_price < pre_buy_price:
        return False, ""
    if open_price > 0 and open_price >= limit_up:
        return False, f"一字板开盘(open={open_price}=涨停{limit_up})，放弃买入"
    open_rise = (open_price - last_close) / last_close if last_close > 0 else 0
    if open_rise < Config.MIN_OPEN_RISE or open_rise > Config.MAX_OPEN_RISE:
        return False, f"开盘涨幅{open_rise*100:.1f}%不在[{Config.MIN_OPEN_RISE*100:.0f}%-{Config.MAX_OPEN_RISE*100:.0f}%]区间，放弃买入"
    return True, ""


def execute_buy(stock: str, price: float, last_close: float = 0, limit_up: float = 0):
    """执行买入操作（加锁保护，防止全推回调线程与主线程竞态）"""
    with _state_lock:
        if stock in state.bought_today:
            return
        if len(state.bought_today) >= Config.MAX_HOLD:
            logger.warning(f"  ⚠ [{stock}] 已达最大持仓{Config.MAX_HOLD}只，跳过买入")
            return

        # 计算买入数量
        if state.available_cash <= 0:
            try:
                asset = xt_trader.query_stock_asset(state.acc)
                if asset:
                    state.available_cash = asset.cash
                    logger.info(f"  💳 刷新可用资金: {state.available_cash:.0f}元")
            except Exception:
                pass

        if state.available_cash <= 0:
            logger.warning(f"  ⚠ [{stock}] 可用资金不足（{state.available_cash:.0f}元），跳过买入")
            return

        # 按总资产比例计算目标仓位，capped by 可用资金和单只硬上限
        target_by_asset = state.total_asset * Config.POSITION_RATIO if state.total_asset > 0 else 0
        max_amount = min(
            target_by_asset,
            state.available_cash,
            Config.MAX_PER_STOCK,
        )
        # 资金不足以买1手时放宽到均分可用资金（兼容小资金场景）
        if max_amount < price * 100 and state.available_cash >= price * 100:
            fallback = state.available_cash / max(1, Config.MAX_HOLD - len(state.bought_today))
            if fallback >= price * 100:
                max_amount = min(fallback, Config.MAX_PER_STOCK)
        buy_vol = int(max_amount / price / 100) * 100
        if buy_vol < 100:
            logger.warning(f"  ⚠ [{stock}] 资金不足以买入1手（可用{state.available_cash:.0f} 仓位{len(state.bought_today)}/{Config.MAX_HOLD} 单只预算{max_amount:.0f} 需>{price*100:.0f}元）")
            return

        # 委托备注
        today_str = datetime.date.today().strftime("%Y%m%d")
        remark = f"首板接力_{today_str}"

        try:
            seq = xt_trader.order_stock_async(
                state.acc,
                stock,
                xtconstant.STOCK_BUY,
                buy_vol,
                xtconstant.LATEST_PRICE,
                -1,            # 市价委托忽略价格
                "首板接力",
                remark,
            )
            if seq == -1:
                logger.error(f"  ❌ [{stock}] 买入委托失败: {buy_vol}股 @ {price} | seq=-1")
            else:
                state.bought_today.add(stock)
                state.today_bought.add(stock)  # T+1: 今日买入的股票今天不能卖
                # 初始化卖出状态：成本 = 昨日涨停价（即昨收，成交后由 on_stock_trade 更新为实际成交价）
                cost_for_hold = last_close if last_close > 0 else price
                state.hold_states[stock] = HoldState(cost_for_hold)
                state.hold_states[stock].trade_id = f"{today_str}_{stock}_{seq}"
                rise_pct = (price - last_close) / last_close * 100 if last_close > 0 else 0
                buy_amount = buy_vol * price
                logger.info(f"  💰 扫板买入 | {NotifyPusher._name(stock)} | {buy_vol}股 | "
                    f"现价{price}(+{rise_pct:.1f}%) | 涨停{limit_up} | 金额{buy_amount:.0f} | "
                    f"成本基准{cost_for_hold} | seq={seq} | 持仓{len(state.bought_today)}/{Config.MAX_HOLD}")
                state.available_cash = max(0, state.available_cash - buy_amount)  # 扣除买入金额
                tracker.record_buy(stock, price, buy_vol, buy_amount)
                push.on_buy(stock, buy_vol, price, buy_amount,
                            len(state.bought_today), Config.MAX_HOLD, state.available_cash)
                _save_intraday_state()  # 持久化：买入成功后保存状态
        except Exception as e:
            logger.error(f"  ❌ [{stock}] 买入异常: {e}")


# ============================================================
# Part 5 — 交易回调类
# ============================================================
class StrategyCallback(XtQuantTraderCallback):
    def on_disconnected(self):
        logger.warning("⚠ 交易连接断开！")
        state.trading_enabled = False
        push.on_disconnected()

    def on_account_status(self, status):
        logger.info(f"账户状态变更: account={status.account_id} status={status.status}")

    def on_stock_order(self, order):
        """委托回报"""
        logger.info(
            f"委托回报: {order.stock_code} | "
            f"状态={order.order_status} | "
            f"委托量={order.order_volume} | "
            f"成交量={order.traded_volume} | "
            f"价格={order.price} | "
            f"备注={order.order_remark}"
        )
        if order.order_id and order.order_id > 0:
            state.order_history[order.order_id] = order.stock_code
        # 检测卖出委托被拒（状态>=57），当天不再尝试卖出该股票
        if order.order_status >= 57 and order.order_remark and "风控_" in str(order.order_remark):
            _sell_blocked.add(order.stock_code)
            logger.info(f"  🚫 [{order.stock_code}] 卖出委托被拒(状态={order.order_status})，今日不再尝试")
            _save_intraday_state()  # 持久化：卖出封锁状态变更

    def on_stock_trade(self, trade):
        """成交回报"""
        logger.info(
            f"成交回报: {trade.stock_code} | "
            f"量={trade.traded_volume} | "
            f"价={trade.traded_price} | "
            f"方向={trade.offset_flag}"
        )
        direction = "买入" if trade.offset_flag == xtconstant.OFFSET_FLAG_OPEN else "卖出"
        logger.info(f"  ✅ 成交: {push._name(trade.stock_code)} {direction} {trade.traded_volume}股 @ {trade.traded_price:.2f}")
        # 更新持仓成本
        if trade.offset_flag == xtconstant.OFFSET_FLAG_OPEN:  # 买入
            if trade.stock_code in state.positions:
                pos = state.positions[trade.stock_code]
                old_cost = pos["cost"] * pos["volume"]
                new_cost = trade.traded_price * trade.traded_volume
                total_vol = pos["volume"] + trade.traded_volume
                pos["cost"] = (old_cost + new_cost) / total_vol if total_vol > 0 else 0
                pos["volume"] = total_vol
            else:
                state.positions[trade.stock_code] = {
                    "cost": trade.traded_price,
                    "volume": trade.traded_volume,
                }
            # 用实际成交价回填 tracker 中最近一条该股票的买入记录
            for b in reversed(tracker.buys):
                if b["stock"] == trade.stock_code:
                    b["price"] = trade.traded_price
                    b["amount"] = trade.traded_price * trade.traded_volume
                    break
            # 同步 HoldState 中的成本为实际成交价（卖出检查以此计算盈亏）
            if trade.stock_code in state.hold_states:
                state.hold_states[trade.stock_code].cost_price = state.positions[trade.stock_code]["cost"]

        elif trade.offset_flag == xtconstant.OFFSET_FLAG_CLOSE:  # 卖出
            if trade.stock_code in state.positions:
                pos = state.positions[trade.stock_code]
                pos["volume"] = max(0, pos["volume"] - trade.traded_volume)
                if pos["volume"] == 0:
                    del state.positions[trade.stock_code]
                    state.hold_states.pop(trade.stock_code, None)  # 清仓后清理HoldState
                    state.bought_today.discard(trade.stock_code)
                    state.today_bought.discard(trade.stock_code)
                    _save_intraday_state()  # 持久化：清仓后保存状态
            # 用实际成交价回填 tracker 中最近一条该股票的卖出记录
            for s in reversed(tracker.sells):
                if s["stock"] == trade.stock_code:
                    s["price"] = trade.traded_price
                    s["amount"] = trade.traded_price * trade.traded_volume
                    s["pnl"] = s["amount"] - s["cost"] * s["volume"]
                    s["pnl_pct"] = (s["price"] - s["cost"]) / s["cost"] * 100 if s["cost"] > 0 else 0
                    # 用实际成交价推送卖出通知（替代 _execute_sell 中的估算推送）
                    push.on_sell(trade.stock_code, trade.traded_volume,
                                s["price"], s["amount"], s["cost"], s["reason"])
                    break

    def on_order_error(self, order_error):
        logger.info(f"委托失败: id={order_error.order_id} | {order_error.error_msg}")
        stock = state.order_history.get(order_error.order_id, f"订单{order_error.order_id}")
        push.on_error(stock, f"订单ID：{order_error.order_id}\n{order_error.error_msg}")
        # 如果是买入委托被拒，移除 bought_today 标记，允许重试，同时恢复已扣减的资金
        if isinstance(stock, str) and stock in state.bought_today:
            # 从 tracker 中找到该股票的买入记录，恢复扣减的资金
            for b in reversed(tracker.buys):
                if b["stock"] == stock:
                    restored = b["amount"]
                    state.available_cash += restored
                    tracker.buys.remove(b)
                    logger.info(f"  ↻ [{stock}] 买入被拒，恢复资金 {restored:.0f}元（可用→{state.available_cash:.0f}元），允许重新扫板")
                    break
            else:
                logger.info(f"  ↻ [{stock}] 买入被拒，已移出持仓标记，允许重新扫板")
            state.bought_today.discard(stock)
            state.today_bought.discard(stock)
            state.hold_states.pop(stock, None)

        # 如果是卖出委托被拒，分类处理：券不足→永久封锁，临时错误→5分钟后重试
        if isinstance(stock, str) and stock in state.positions:
            err = str(order_error.error_msg)
            if "不足" in err or "insufficient" in err.lower():
                _sell_blocked.add(stock)
                logger.info(f"  🚫 [{stock}] 卖出被拒-券不足（{err[:60]}），今日不再尝试卖出")
                _save_intraday_state()  # 持久化：卖出封锁状态变更
            else:
                _sell_blocked_until[stock] = time.time() + 300
                logger.info(f"  ⏳ [{stock}] 卖出被拒-临时错误（{err[:60]}），5分钟后重试")
                _save_intraday_state()  # 持久化：卖出封锁状态变更

    def on_cancel_error(self, cancel_error):
        logger.info(f"撤单失败: id={cancel_error.order_id} | {cancel_error.error_msg}")

    def on_order_stock_async_response(self, response):
        logger.info(f"异步下单反馈: seq={response.seq} order_id={response.order_id}")


# ============================================================
# Part 6 — 完整卖出逻辑系统（9条规则，互不阻塞）
# ============================================================
_sell_flags: dict = {}       # {f"{stock}_{reason_key}": True}  防重复卖出
_check_logged: dict = {}     # {f"{stock}_{check_name}": "HHMM"}  防日志刷屏（每分钟每种检查只记一次）
_candidate_logged: dict = {}  # {stock: "HHMM"} 防"接近涨停"日志刷屏（每分钟每只股只记一次）
_sell_blocked: set = set()   # 今日卖出被拒的股票（T+1/卖空不足），当天不再尝试卖出
_sell_blocked_until: dict = {}  # {stock: timestamp} 临时封锁（网络/超时等），到期后自动解除

def _log_check(stock: str, check_name: str, result: str, detail: str = ""):
    """限流日志：同一只股票同一种检查每分钟最多记一条"""
    now_min = datetime.datetime.now().strftime("%H%M")
    key = f"{stock}_{check_name}"
    if _check_logged.get(key) == now_min:
        return  # 本分钟已记录过
    _check_logged[key] = now_min
    name = NotifyPusher._name(stock)
    if detail:
        logger.info(f"  [{check_name}] {name} {result} | {detail}")
    else:
        logger.info(f"  [{check_name}] {name} {result}")


def _execute_sell(stock: str, volume: int, reason: str):
    """执行卖出委托（异步，不阻塞）"""
    if volume < 100:
        return
    try:
        seq = xt_trader.order_stock_async(
            state.acc, stock,
            xtconstant.STOCK_SELL,
            volume,
            xtconstant.LATEST_PRICE,
            -1,
            "首板接力",
            f"风控_{reason}",
        )
        logger.info(f"  💸 卖出: {stock} | {volume}股 | 理由: {reason} | seq={seq}")
        # 记录到当日追踪器（实际成交价在 on_stock_trade 中更新，推送也在 on_stock_trade 中使用真实成交价发送）
        pos = state.positions.get(stock, {})
        cost = pos.get("cost", 0)
        # 如果 position 的 cost 为 0（持仓尚未确认），使用 HoldState 中的成本
        if cost <= 0:
            hs = state.hold_states.get(stock)
            cost = hs.cost_price if hs and hs.cost_price > 0 else 0
        # 用最近 tick 价格作为预估成交价
        try:
            tick = xtdata.get_full_tick([stock])
            est_price = tick[stock].get("lastPrice", 0) if tick and stock in tick else 0
        except Exception:
            est_price = 0
        est_amount = est_price * volume if est_price > 0 else cost * volume
        tracker.record_sell(stock, est_price if est_price > 0 else cost, volume, est_amount, cost, reason)
    except Exception as e:
        logger.error(f"  ❌ 卖出失败: {stock} | {e}")


def _time_diff_seconds(t1: str, t2: str) -> int:
    """计算两个 HHMMSS 字符串之间的秒数差"""
    if not t1 or not t2:
        return 0
    s1 = int(t1[:2]) * 3600 + int(t1[2:4]) * 60 + int(t1[4:6])
    s2 = int(t2[:2]) * 3600 + int(t2[2:4]) * 60 + int(t2[4:6])
    return s2 - s1


def _time_subtract_minutes(time_str: str, minutes: int) -> str:
    """HHMMSS 减去 N 分钟，返回 HHMMSS 字符串"""
    secs = int(time_str[:2]) * 3600 + int(time_str[2:4]) * 60 + int(time_str[4:6]) - minutes * 60
    if secs < 0:
        secs = 0
    h, m = divmod(secs // 60, 60)
    return f"{h:02d}{m:02d}00"


# ---------- 检查1: 亏损止损（相比昨日涨停价跌幅达 -4%）----------
def _check_loss_cut(stock, now_price, cost_price):
    if now_price > 0 and cost_price > 0:
        loss = (now_price - cost_price) / cost_price
        stop_price = _round2(cost_price * 0.96)
        if now_price <= stop_price:
            _log_check(stock, "亏损止损", "触发", f"现价{now_price}≤{stop_price} 亏损{loss*100:.1f}%")
            return True, f"亏损止损 {loss*100:.1f}%", 1.0
        # 接近止损线时预警（亏损 ≥ 3%）
        if loss <= -0.03:
            _log_check(stock, "亏损预警", f"接近止损 {loss*100:.1f}%", f"现价{now_price} 止损价{stop_price}")
    return False, "", 1.0


# ---------- 检查1B: 日内最高回撤止损 ----------
def _check_intraday_drawdown(stock, now_price, hs, now_str):
    """从今日最高价回撤 ≥ 5% → 全仓卖出（弥补阶梯止盈对过夜持仓的盲区）"""
    if now_str < "093500":
        return False, "", 1.0
    if hs.highest_price <= 0 or now_price <= 0:
        return False, "", 1.0
    drawdown = (now_price - hs.highest_price) / hs.highest_price
    if drawdown <= -0.05:
        logger.error(f"  ❌ [{stock}] 日内回撤触发: 最高{hs.highest_price} 现价{now_price} 回撤{drawdown*100:.1f}%")
        return True, f"日内回撤 {drawdown*100:.1f}%", 1.0
    # 接近触发时预警（回撤 ≥ 3%）
    if drawdown <= -0.03:
        _log_check(stock, "日内回撤预警", f"最高{hs.highest_price} 现价{now_price}", f"回撤{drawdown*100:.1f}%")
    return False, "", 1.0


# ---------- 检查1C: 日内开盘价回撤止损 ----------
def _check_open_drawdown(stock, now_price, open_price, hs, now_str):
    """现价 ≤ 开盘价 × 0.96 → 全仓卖出（覆盖高开后一路阴跌的盲区）"""
    if now_str < "093500":
        return False, "", 1.0
    if open_price <= 0 or now_price <= 0:
        return False, "", 1.0
    drop = (now_price - open_price) / open_price
    if drop <= -0.04:
        logger.error(f"  ❌ [{stock}] 开盘回撤触发: 开盘{open_price} 现价{now_price} 跌幅{drop*100:.1f}%")
        return True, f"开盘回撤 {drop*100:.1f}%", 1.0
    if drop <= -0.025:
        _log_check(stock, "开盘回撤预警", f"开盘{open_price} 现价{now_price}", f"跌幅{drop*100:.1f}%")
    return False, "", 1.0


# ---------- 检查2: 竞价止损（低开 ≤ -2% / 开盘后暴跌）----------
def _check_auction_cut(stock, open_price, last_close, now_price, hs, now_str):
    """9:25 判定低开 → 标记 pending → 9:30 后执行卖出。
    额外：即使竞价未低开，9:30开盘后瞬间暴跌（现价 ≤ 昨收×0.98）也触发。
    """
    if hs.auction_cut_done:
        return False, "", 1.0
    # 9:25 时先判定，但不立即卖出（集合竞价期间无法委托）
    if now_str < "093000":
        if not hs.auction_cut_pending and open_price > 0 and last_close > 0:
            gap = (open_price - last_close) / last_close
            if gap <= -0.02:
                hs.auction_cut_pending = True
                logger.info(f"  🔍 [{stock}] 竞价低开判定: 开盘{open_price} 昨收{last_close} 低开{gap*100:.1f}% ≤ -2% → 等待9:30执行")
            else:
                hs.auction_cut_done = True  # 未触发，标记完成
        return False, "", 1.0
    # 9:30 之后：执行 pending 的卖出，或检测开盘后瞬间暴跌
    hs.auction_cut_done = True
    if hs.auction_cut_pending and open_price > 0 and last_close > 0:
        gap = (open_price - last_close) / last_close
        logger.error(f"  ❌ [{stock}] 竞价止损执行: 低开{gap*100:.1f}%")
        return True, f"竞价低开 {gap*100:.1f}%", 1.0
    # 开盘后瞬间暴跌保护：即使竞价平开/小高开，开盘后现价跌破-2%立即卖出
    if hs.auction_cut_pending is False and now_price > 0 and last_close > 0:
        gap = (now_price - last_close) / last_close
        if gap <= -0.02:
            logger.error(f"  ❌ [{stock}] 开盘暴跌止损: 现价{now_price} 昨收{last_close} 跌幅{gap*100:.1f}%")
            return True, f"开盘暴跌 {gap*100:.1f}%", 1.0
    return False, "", 1.0


# ---------- 检查3: 均线压制止损 ----------
def _check_avg_line(stock, hs, now_str):
    """9:45触发：≥80% tick在分时均线下方且均线持续向下 → 卖出"""
    if hs.avg_line_done:
        return False, "", 1.0
    if now_str < "094500":
        return False, "", 1.0
    hs.avg_line_done = True

    ticks = [t for t in hs.tick_buffer if "093000" <= t[0] <= "094500"]
    logger.info(f"  [{stock}] 均线检查: tick缓冲共{len(hs.tick_buffer)}条 9:30-9:45有效{len(ticks)}条")
    if len(ticks) < 10:
        logger.info(f"  [{stock}] 均线检查: tick不足10条，跳过")
        return False, "", 1.0

    # 先单独计算前半段 VWAP（避免循环中提前break导致未赋值）
    mid = len(ticks) // 2
    first_half_amt = sum(t[3] for t in ticks[:mid])
    first_half_vol = sum(t[2] for t in ticks[:mid])
    first_half_vwap = first_half_amt / first_half_vol if first_half_vol > 0 else 0.0

    cum_amt = 0.0
    cum_vol = 0.0
    below_count = 0
    first_breach = ""

    for i, (ts, price, vol, amt) in enumerate(ticks):
        cum_amt += amt
        cum_vol += vol
        if cum_vol > 0:
            vwap = cum_amt / cum_vol
            if price < vwap:
                below_count += 1
            elif not first_breach:
                first_breach = f"tick#{i} ts={ts} price={price} vwap={vwap:.2f}"

    final_vwap = cum_amt / cum_vol if cum_vol > 0 else 0
    below_ratio = below_count / len(ticks) if ticks else 0

    if below_ratio < 0.80:
        logger.info(f"  [{stock}] 均线检查: 未触发 (VWAP下方占比{below_ratio*100:.0f}% < 80% 首穿={first_breach}) 最终VWAP={final_vwap:.2f}")
        return False, "", 1.0

    if first_half_vwap > 0 and final_vwap < first_half_vwap:
        logger.info(f"  [{stock}] 均线检查: ✅触发! VWAP下方{below_ratio*100:.0f}% 前半VWAP={first_half_vwap:.2f} 后半VWAP={final_vwap:.2f} 均线持续下行")
        return True, "均线压制 9:45未站上分时均线", 1.0

    logger.info(f"  [{stock}] 均线检查: 未触发 (均线未下行: 前半={first_half_vwap:.2f} 后半={final_vwap:.2f} VWAP下方{below_ratio*100:.0f}%)")
    return False, "", 1.0


# ---------- 检查3B: 9:45后持续VWAP压制（每15分钟检查一次）----------
def _check_avg_line_after(stock, hs, now_str):
    """10:00-14:45 每15分钟检查一次：过去15分钟 ≥80% tick在VWAP下方且VWAP下行 → 卖出"""
    if now_str < "100000" or now_str >= "144500":
        return False, "", 1.0
    minute = int(now_str[2:4])
    if minute % 15 != 0:
        return False, "", 1.0
    # 避免同一15分钟窗口内重复触发
    if hs.avg_line_after_done == now_str[:4]:
        return False, "", 1.0
    hs.avg_line_after_done = now_str[:4]

    # 取过去15分钟 tick
    window_start = _time_subtract_minutes(now_str, 15)
    ticks = [t for t in hs.tick_buffer if t[0] >= window_start and t[0] <= now_str]
    if len(ticks) < 8:
        logger.info(f"  [{stock}] 持续VWAP({now_str[:2]}:{now_str[2:4]}): tick不足8条，跳过")
        return False, "", 1.0

    mid = len(ticks) // 2
    first_half_amt = sum(t[3] for t in ticks[:mid])
    first_half_vol = sum(t[2] for t in ticks[:mid])
    first_half_vwap = first_half_amt / first_half_vol if first_half_vol > 0 else 0.0

    cum_amt = 0.0
    cum_vol = 0.0
    below_count = 0
    for ts, price, vol, amt in ticks:
        cum_amt += amt
        cum_vol += vol
        if cum_vol > 0 and price < cum_amt / cum_vol:
            below_count += 1

    final_vwap = cum_amt / cum_vol if cum_vol > 0 else 0.0
    below_ratio = below_count / len(ticks) if ticks else 0

    if below_ratio >= 0.80 and first_half_vwap > 0 and final_vwap < first_half_vwap:
        logger.error(f"  ❌ [{stock}] 持续VWAP压制触发({now_str[:2]}:{now_str[2:4]}): VWAP下方{below_ratio*100:.0f}% 前半={first_half_vwap:.2f} 后半={final_vwap:.2f}")
        return True, f"持续VWAP压制 {now_str[:2]}:{now_str[2:4]}", 1.0
    return False, "", 1.0


# ---------- 检查4: 分时破位止损 ----------
def _check_break_low(stock, now_price, hs, now_str):
    """股价跌破9:35最低点且超30s未收回 → 卖出"""
    if now_str < "093500":
        return False, "", 1.0
    if hs.open_5min_low <= 0:
        return False, "", 1.0

    if now_price < hs.open_5min_low:
        if not hs.break_low_since:
            hs.break_low_since = now_str
            _log_check(stock, "分时破位", f"开始计时", f"现价{now_price}<9:35低点{hs.open_5min_low}")
        else:
            elapsed = _time_diff_seconds(hs.break_low_since, now_str)
            if elapsed >= 30:
                logger.error(f"  ❌ [{stock}] 分时破位触发: 现价{now_price}<{hs.open_5min_low} 持续{elapsed}s")
                return True, f"分时破位 跌破{hs.open_5min_low}超30s", 1.0
            _log_check(stock, "分时破位", f"持续中 {elapsed}s", f"现价{now_price}<{hs.open_5min_low}")
    else:
        if hs.break_low_since:
            _log_check(stock, "分时破位", "收回", f"现价{now_price}≥{hs.open_5min_low} 计时重置")
        hs.break_low_since = ""
    return False, "", 1.0


# ---------- 检查5: 高开瀑布杀 ----------
def _check_waterfall(stock, open_price, last_close, now_price, hs, now_str):
    """高开≥4%但9:35最低价<开盘价-2% → 卖出
    例外：若9:35时刻现价已回到开盘价上方，说明股价已修复，不触发。
    """
    if hs.waterfall_done:
        return False, "", 1.0
    if now_str < "093500":
        return False, "", 1.0
    hs.waterfall_done = True

    if not (open_price > 0 and last_close > 0 and hs.open_5min_low > 0):
        logger.info(f"  [{stock}] 瀑布杀: 数据不全 open={open_price} last_close={last_close} 5min_low={hs.open_5min_low} → 跳过")
        return False, "", 1.0

    open_rise = (open_price - last_close) / last_close
    drop_from_open = (hs.open_5min_low - open_price) / open_price
    logger.info(f"  [{stock}] 瀑布杀检查: 高开{open_rise*100:.1f}% 5min低点{hs.open_5min_low} 距开盘{drop_from_open*100:.1f}% 现价{now_price}")

    if open_rise >= 0.04:
        if drop_from_open <= -0.02:
            # 恢复豁免：若9:35时刻现价已回到开盘价上方，说明股价已修复，不触发
            if now_price >= open_price:
                recover_pct = (now_price - open_price) / open_price * 100
                logger.info(f"  [{stock}] 瀑布杀: 豁免 - 现价{now_price}已回到开盘价{open_price}上方(+{recover_pct:.1f}%)，不触发")
                return False, "", 1.0
            logger.error(f"  ❌ [{stock}] 瀑布杀触发! 高开+{open_rise*100:.1f}% 5min跌幅{drop_from_open*100:.1f}%")
            return True, f"瀑布杀 高开+{open_rise*100:.1f}% 5min跌至{hs.open_5min_low}", 1.0
        else:
            logger.info(f"  [{stock}] 瀑布杀: 跌幅不足 drop={drop_from_open*100:.1f}% > -2%")
    else:
        logger.info(f"  [{stock}] 瀑布杀: 高开不足 open_rise={open_rise*100:.1f}% < 4%")
    return False, "", 1.0


# ---------- 检查6: 尾盘不涨停 ----------
def _check_tail_close(stock, now_price, limit_up_price, hs, now_str):
    """14:55股价未涨停 → 清仓"""
    if hs.tail_close_done:
        return False, "", 1.0
    if now_str < "145500":
        return False, "", 1.0
    hs.tail_close_done = True

    if now_price < limit_up_price:
        gap = (now_price - limit_up_price) / limit_up_price * 100
        logger.error(f"  ❌ [{stock}] 尾盘清仓: 现价{now_price} < 涨停{limit_up_price} (差{gap:.2f}%) 14:55清仓")
        return True, "尾盘不涨停 14:55清仓", 1.0
    logger.info(f"  [{stock}] 尾盘检查: 封板中 现价{now_price}=涨停{limit_up_price} 不卖")
    return False, "", 1.0


# ---------- 检查7: 冲击涨停失败 ----------
def _check_limit_fail(stock, now_price, limit_up_price, hs, now_str):
    """
    摸过涨停后回落至+8%以下 → 卖一半，记录时间
    10分钟后仍未回封 → 全卖
    """
    if hs.limit_fail_sold_half:
        if hs.limit_fail_time:
            elapsed = _time_diff_seconds(hs.limit_fail_time, now_str)
            if elapsed >= 600:
                if now_price < limit_up_price:
                    logger.error(f"  ❌ [{stock}] 冲涨停失败第二阶段: 回落{elapsed}s未回封 现价{now_price}<涨停{limit_up_price} 清仓")
                    return True, "冲涨停失败 10分钟未回封 清仓", 1.0
                else:
                    logger.info(f"  [{stock}] 冲涨停失败: 已回封! 现价{now_price}=涨停{limit_up_price} 取消清仓")
                    hs.limit_fail_sold_half = False  # 回封了，重置标记
                    hs.limit_fail_time = ""
            else:
                _log_check(stock, "冲涨停失败", f"等待回封 {elapsed}s/600s", f"现价{now_price}")
        return False, "", 1.0

    if hs.touched_limit and now_price <= _round2(limit_up_price * 0.98):
        hs.limit_fail_time = now_str
        hs.limit_fail_sold_half = True
        drop_pct = (now_price - limit_up_price) / limit_up_price * 100
        logger.error(f"  ❌ [{stock}] 冲涨停回落第一阶段: 摸过涨停板 现回落至{now_price}({drop_pct:.1f}%) 卖出半仓")
        return True, "冲涨停回落至+8%以下 卖出半仓", 0.5
    return False, "", 1.0


# ---------- 检查8: 阶梯止盈 ----------
def _check_ladder_stop(stock, now_price, cost_price, hs):
    """+5→回撤至+2卖, +7→回撤至+4卖, +9→回撤至+6卖"""
    if cost_price <= 0:
        return False, "", 1.0
    profit = (now_price - cost_price) / cost_price

    if hs.highest_profit >= 0.09 and profit <= 0.06:
        logger.error(f"  ❌ [{stock}] 阶梯止盈触发: 最高+{hs.highest_profit*100:.1f}% 回撤至+{profit*100:.1f}% → +9→+6")
        return True, f"阶梯止盈 +9→+6 (最高+{hs.highest_profit*100:.1f}% 当前+{profit*100:.1f}%)", 1.0
    if hs.highest_profit >= 0.07 and profit <= 0.04:
        logger.error(f"  ❌ [{stock}] 阶梯止盈触发: 最高+{hs.highest_profit*100:.1f}% 回撤至+{profit*100:.1f}% → +7→+4")
        return True, f"阶梯止盈 +7→+4 (最高+{hs.highest_profit*100:.1f}% 当前+{profit*100:.1f}%)", 1.0
    if hs.highest_profit >= 0.05 and profit <= 0.02:
        logger.error(f"  ❌ [{stock}] 阶梯止盈触发: 最高+{hs.highest_profit*100:.1f}% 回撤至+{profit*100:.1f}% → +5→+2")
        return True, f"阶梯止盈 +5→+2 (最高+{hs.highest_profit*100:.1f}% 当前+{profit*100:.1f}%)", 1.0
    # 达到新阶梯时记录
    if profit >= 0.09 and hs.highest_profit < 0.09:
        _log_check(stock, "阶梯止盈", f"进入+9%档", f"最高={hs.highest_profit*100:.1f}% 当前={profit*100:.1f}%")
    elif profit >= 0.07 and hs.highest_profit < 0.07:
        _log_check(stock, "阶梯止盈", f"进入+7%档", f"最高={hs.highest_profit*100:.1f}% 当前={profit*100:.1f}%")
    elif profit >= 0.05 and hs.highest_profit < 0.05:
        _log_check(stock, "阶梯止盈", f"进入+5%档", f"最高={hs.highest_profit*100:.1f}% 当前={profit*100:.1f}%")
    return False, "", 1.0


# ---------- 检查9: 时间止盈 ----------
def _check_time_stop(stock, now_price, limit_up_price, hs, now_str):
    """9:35前到过+5%但10:00仍未涨停 → 卖出"""
    if hs.time_stop_done:
        return False, "", 1.0
    if now_str < "100000":
        return False, "", 1.0
    hs.time_stop_done = True

    logger.info(f"  [{stock}] 时间止盈检查: 9:35前到过+5%={hs.reached_5pct_before_0935} 10:00现价={now_price} 涨停={limit_up_price}")

    if hs.reached_5pct_before_0935 and now_price < limit_up_price:
        profit = (now_price - hs.cost_price) / hs.cost_price if hs.cost_price > 0 else 0
        logger.error(f"  ❌ [{stock}] 时间止盈触发: 9:35前冲到+5%+ 但10:00未封板 现价+{profit*100:.1f}%")
        return True, "时间止盈 9:35前到+5%但10:00未涨停", 1.0
    if hs.reached_5pct_before_0935:
        logger.info(f"  [{stock}] 时间止盈: 到过+5%但10:00已涨停 → 不卖")
    return False, "", 1.0


# ---------- 检查9B: Dead Money 时间止损 ----------
def _check_time_decay(stock, now_price, last_close, limit_up_price, hs, now_str):
    """11:00 仍然涨幅不足 +7% 且未涨停 → 卖出，释放资金"""
    if hs.time_decay_done:
        return False, "", 1.0
    if now_str < "110000":
        return False, "", 1.0
    hs.time_decay_done = True

    if now_price >= limit_up_price:
        logger.info(f"  [{stock}] 时间止损(11:00): 已涨停 → 不卖")
        return False, "", 1.0

    rise = (now_price - last_close) / last_close if last_close > 0 else 0
    if rise < 0.07:
        logger.error(f"  ❌ [{stock}] 时间止损触发(11:00): 涨幅仅+{rise*100:.1f}% < 7% 释放资金")
        return True, f"时间止损 11:00仅+{rise*100:.1f}%", 1.0
    logger.info(f"  [{stock}] 时间止损(11:00): 涨幅+{rise*100:.1f}% ≥ 7% → 继续持有")
    return False, "", 1.0


# ---------- 检查5B: 一字板开板跳水 ----------
def _check_open_limit_crash(stock, now_price, open_price, limit_up_price, hs, now_str):
    """一字板开盘后开板跳水（现价 < 涨停价 × 0.98）→ 立即卖出"""
    if hs.open_crash_done:
        return False, "", 1.0
    if now_str < "093000" or now_str > "145700":
        return False, "", 1.0
    if open_price <= 0 or limit_up_price <= 0:
        return False, "", 1.0
    # 只对一字板开盘的持仓生效
    if open_price < limit_up_price:
        hs.open_crash_done = True  # 非一字板，永久跳过
        return False, "", 1.0
    # 一字板已开板
    if now_price < limit_up_price:
        drop = (now_price - limit_up_price) / limit_up_price
        if drop <= -0.02:
            hs.open_crash_done = True
            logger.error(f"  ❌ [{stock}] 一字板开板跳水: 涨停{limit_up_price} 现价{now_price} 跌幅{drop*100:.1f}%")
            return True, f"一字板开板跳水 {drop*100:.1f}%", 1.0
        # 开板但跌幅不足，继续监控
        _log_check(stock, "一字板开板监控", f"开板中", f"现价{now_price} 距涨停{drop*100:.1f}%")
    return False, "", 1.0


# ---------- 检查9C: 连续缩量阴跌（午后检查）----------
def _check_volume_dry(stock, hs, now_str):
    """13:00 检查：过去30分钟量能持续萎缩且价格持续走低 → 卖出"""
    if hs.volume_dry_done:
        return False, "", 1.0
    if now_str < "130000":
        return False, "", 1.0
    hs.volume_dry_done = True

    window_start = _time_subtract_minutes(now_str, 30)
    ticks = [t for t in hs.tick_buffer if t[0] >= window_start and t[0] <= now_str]
    if len(ticks) < 10:
        logger.info(f"  [{stock}] 缩量阴跌: tick不足10条，跳过")
        return False, "", 1.0

    mid = len(ticks) // 2
    first_vol = sum(t[2] for t in ticks[:mid])
    second_vol = sum(t[2] for t in ticks[mid:])
    first_amt = sum(t[3] for t in ticks[:mid])
    second_amt = sum(t[3] for t in ticks[mid:])

    first_vwap = first_amt / first_vol if first_vol > 0 else 0.0
    second_vwap = second_amt / second_vol if second_vol > 0 else 0.0
    vol_ratio = second_vol / first_vol if first_vol > 0 else 1.0

    if vol_ratio < 0.70 and second_vwap < first_vwap:
        logger.error(f"  ❌ [{stock}] 缩量阴跌触发(13:00): 量比{vol_ratio:.2f} 前半VWAP={first_vwap:.2f} 后半VWAP={second_vwap:.2f}")
        return True, f"缩量阴跌 量比{vol_ratio:.2f}", 1.0
    logger.info(f"  [{stock}] 缩量阴跌: 未触发 (量比{vol_ratio:.2f} 前半VWAP={first_vwap:.2f} 后半VWAP={second_vwap:.2f})")
    return False, "", 1.0


# ---------- 卖出调度器 ----------
def run_all_sell_checks(ticks: dict = None):
    """每秒调用一次，遍历所有持仓执行全部卖出检查，各规则互不阻塞。
    ticks 参数可选：如果外部已获取全量 tick，可直接传入以避免重复 API 调用。
    """
    if not state.positions:
        return

    now_str = datetime.datetime.now().strftime("%H%M%S")
    if now_str < "092500":
        return

    pos_stocks = list(state.positions.keys())
    if ticks is None:
        try:
            ticks = xtdata.get_full_tick(pos_stocks)
        except Exception:
            return
    if not ticks:
        return

    # 确保所有持仓都有 HoldState
    for stock in pos_stocks:
        if stock not in state.hold_states:
            pos = state.positions[stock]
            state.hold_states[stock] = HoldState(pos.get("cost", 0))

    for stock in pos_stocks:
        if stock not in ticks or stock not in state.hold_states:
            continue

        # T+1 约束：今天买入的股票无法卖出，跳过所有卖出检查
        if stock in state.today_bought:
            continue

        # 今日卖出被拒的股票，跳过所有卖出检查（见 on_order_error / on_stock_order）
        if stock in _sell_blocked:
            continue
        # 临时封锁检查（网络/超时等临时错误，5分钟后自动解除）
        blocked_until = _sell_blocked_until.get(stock, 0)
        if blocked_until > 0:
            if time.time() < blocked_until:
                continue
            else:
                del _sell_blocked_until[stock]  # 封锁过期，自动解除
                logger.info(f"  ⏰ [{stock}] 临时卖出封锁已过期，恢复卖出检查")

        pos = state.positions[stock]
        hs = state.hold_states[stock]
        td = ticks[stock]

        now_price, last_close, open_price = _parse_tick(td)
        if last_close == 0:
            continue

        cost_price = hs.cost_price if hs.cost_price > 0 else last_close
        limit_up = _round2(last_close * Config.LIMIT_UP_RATIO)
        volume = pos.get("volume", 0)
        if volume < 100:
            continue

        # 更新 tick 缓冲（仅在盘中时段，避免盘前脏数据）
        if "093000" <= now_str <= "150000":
            _update_tick_buffer(stock, hs, now_str, now_price, td)

        # 持续更新关键状态（仅盘中时段有效）
        if "093000" <= now_str <= "145700":
            profit = (now_price - cost_price) / cost_price if cost_price > 0 else 0
            prev_highest = hs.highest_profit
            if profit > hs.highest_profit:
                hs.highest_profit = profit
            if now_price > hs.highest_price:
                hs.highest_price = now_price
            if now_price >= limit_up and not hs.touched_limit:
                hs.touched_limit = True
                logger.info(f"  📊 [{stock}] 首次摸板! 现价{now_price} 涨停{limit_up} 时间{now_str}")
            # 记录9:35前是否到过+5%（用于时间止盈检查）
            if not hs.reached_5pct_before_0935 and "093000" <= now_str <= "093500":
                if now_price > 0 and cost_price > 0 and (now_price - cost_price) / cost_price >= 0.05:
                    hs.reached_5pct_before_0935 = True
                    logger.info(f"  ⏰ [{stock}] 9:35前触发+5%标记 (现价{now_price} 涨幅+{(now_price - cost_price) / cost_price * 100:.1f}%)")

            # 9:35:01 将 open_5min_low 替换为20%分位数，防御闪崩毛刺
            if "093501" <= now_str <= "093600" and hs._prices_0930_0935:
                prices = sorted(hs._prices_0930_0935)
                idx = max(0, int(len(prices) * 0.20))
                low_20pct = _round2(prices[idx])
                if low_20pct != hs.open_5min_low:
                    logger.info(f"  [{stock}] open_5min_low 分位数修正: 原始最低{hs.open_5min_low} → 20%分位{low_20pct}")
                hs.open_5min_low = low_20pct
                hs._prices_0930_0935.clear()  # 释放内存

        # 收集所有检查结果（各检查互不阻塞，各自独立判断）
        checks = []

        # 持续触发型检查（9:30-14:57）
        if "093000" <= now_str <= "145700":
            checks.append(_check_loss_cut(stock, now_price, cost_price))
            checks.append(_check_intraday_drawdown(stock, now_price, hs, now_str))
            checks.append(_check_open_drawdown(stock, now_price, open_price, hs, now_str))
            checks.append(_check_break_low(stock, now_price, hs, now_str))
            checks.append(_check_limit_fail(stock, now_price, limit_up, hs, now_str))
            checks.append(_check_open_limit_crash(stock, now_price, open_price, limit_up, hs, now_str))
            checks.append(_check_ladder_stop(stock, now_price, cost_price, hs))

        # 一次性触发型检查
        checks.append(_check_auction_cut(stock, open_price, last_close, now_price, hs, now_str))
        checks.append(_check_avg_line(stock, hs, now_str))
        checks.append(_check_avg_line_after(stock, hs, now_str))
        checks.append(_check_waterfall(stock, open_price, last_close, now_price, hs, now_str))
        checks.append(_check_tail_close(stock, now_price, limit_up, hs, now_str))
        checks.append(_check_time_stop(stock, now_price, limit_up, hs, now_str))
        checks.append(_check_time_decay(stock, now_price, last_close, limit_up, hs, now_str))
        checks.append(_check_volume_dry(stock, hs, now_str))

        # 执行第一个触发的检查（同一周期同一只股只卖一次）
        for should_sell, reason, sell_frac in checks:
            if should_sell:
                sell_vol = int(volume * sell_frac / 100) * 100
                if sell_vol >= 100:
                    # 按检查类别去重，避免同一理由反复下单
                    # 冲涨停失败可能多次触发（回封后再次回落），去重key加入HHMM
                    if "冲涨停" in reason:
                        key = f"{stock}_{reason[:10]}_{now_str[:4]}"
                    else:
                        key = f"{stock}_{reason[:10]}"
                    if key not in _sell_flags:
                        _sell_flags[key] = True
                        # 完整上下文日志
                        name = NotifyPusher._name(stock)
                        profit_now = (now_price - cost_price) / cost_price * 100 if cost_price > 0 else 0
                        logger.info(f"  💸 卖出决策 | {name} | {reason}")
                        logger.info(f"     持仓{volume}股 成本{cost_price} 现价{now_price}({profit_now:+.1f}%) 涨停{limit_up}")
                        logger.info(f"     最高+{hs.highest_profit*100:.1f}% 摸板={hs.touched_limit}")
                        logger.info(f"     5min低{hs.open_5min_low} tick缓冲{len(hs.tick_buffer)}条")
                        _execute_sell(stock, sell_vol, reason)
                break


def _update_tick_buffer(stock: str, hs: HoldState, now_str: str, price: float, tick_raw: dict):
    """从 get_full_tick / 全推回调追加 tick 到缓冲，保留20分钟（确保9:45均线检查能访问9:30数据）。
    get_full_tick 返回的是当日累计量，需做差值得单笔增量，否则 VWAP 计算失真。
    （加锁保护，防止全推回调线程与主线程同时更新同一股票的 tick 缓冲）
    """
    if price <= 0:
        return
    with _state_lock:
        raw_vol = float(next((tick_raw.get(k) for k in ("volume", "Volume") if tick_raw.get(k) is not None), 0))
        raw_amt = float(next((tick_raw.get(k) for k in ("amount", "Amount") if tick_raw.get(k) is not None), 0))

        # 判断来源：get_full_tick 返回累计量（量随时间单调递增），全推回调返每笔量
        # 若 last_cum_vol == 0 且 raw_vol > 0，说明是首次收到数据，仅校准不追加
        #   （否则会将全日累计量当作单笔增量，严重扭曲 VWAP）
        if hs.last_cum_vol == 0.0 and raw_vol > 0:
            hs.last_cum_vol = raw_vol
            hs.last_cum_amt = raw_amt
            return  # 仅校准，不追加 tick
        elif raw_vol >= hs.last_cum_vol > 0:
            inc_vol = raw_vol - hs.last_cum_vol
            inc_amt = raw_amt - hs.last_cum_amt if raw_amt >= hs.last_cum_amt > 0 else price * inc_vol
        else:
            # 新的一天或数据重置，raw_vol < last_cum_vol
            inc_vol = raw_vol if raw_vol > 0 else 0
            inc_amt = raw_amt if raw_amt > 0 else price * inc_vol
        hs.last_cum_vol = raw_vol
        hs.last_cum_amt = raw_amt

        if inc_vol < 0:
            inc_vol = 0
        if inc_amt < 0:
            inc_amt = price * inc_vol

        # 只有发生了实际成交才追加（inc_vol > 0），避免重复追加同一笔数据
        if inc_vol > 0:
            hs.tick_buffer.append((now_str, price, inc_vol, inc_amt))

        # 只保留最近20分钟（用秒数做准确比较）
        cutoff_sec = int(now_str[:2]) * 3600 + int(now_str[2:4]) * 60 + int(now_str[4:6]) - 1200
        hs.tick_buffer = [
            t for t in hs.tick_buffer
            if int(t[0][:2]) * 3600 + int(t[0][2:4]) * 60 + int(t[0][4:6]) >= cutoff_sec
        ]

        # 9:30-9:35 收集所有价格，9:35:01 计算20%分位数作为 open_5min_low
        if "093000" <= now_str <= "093500":
            hs._prices_0930_0935.append(price)
            # 实时保留一个粗略最低价作为 fallback（9:35 后会被分位数覆盖）
            if hs.open_5min_low == 0 or price < hs.open_5min_low:
                hs.open_5min_low = price


# ============================================================
# Part 7 — 主流程
# ============================================================
def sync_positions_from_broker(mark_bought: bool = True):
    """从券商同步当前持仓到本地状态。mark_bought=False 时仅更新持仓不标记买入（用于每日重同步）"""
    try:
        pos_list = xt_trader.query_stock_positions(state.acc)
        if pos_list:
            for pos in pos_list:
                if pos.volume > 0:
                    state.positions[pos.stock_code] = {
                        "cost": pos.avg_price,
                        "volume": pos.volume,
                    }
                    if mark_bought:
                        state.bought_today.add(pos.stock_code)
                    # 初始化/更新卖出状态
                    if pos.stock_code not in state.hold_states:
                        cost = pos.avg_price if pos.avg_price > 0 else 0
                        state.hold_states[pos.stock_code] = HoldState(cost)
            logger.info(f"同步持仓: {[(k, v['volume']) for k, v in state.positions.items()]}"
                + (" (已标记买入)" if mark_bought else " (仅同步)"))
    except Exception as e:
        logger.info(f"同步持仓失败: {e}")

    try:
        asset = xt_trader.query_stock_asset(state.acc)
        if asset:
            state.available_cash = asset.cash
            state.total_asset = asset.total_asset
            # 记录开盘资产快照
            tracker.start_asset = asset.total_asset
            tracker.load_prev_asset()
            logger.info(f"资产: 可用={asset.cash:.0f} 市值={asset.market_value:.0f} 总资产={asset.total_asset:.0f}"
                + (f" | 上交易日资产={tracker.prev_day_asset:.0f}" if tracker.prev_day_asset > 0 else ""))
    except Exception as e:
        logger.info(f"查询资产失败: {e}")


def is_trading_time() -> bool:
    """判断当前是否在交易时段内"""
    now = datetime.datetime.now().strftime("%H%M%S")
    return "092500" <= now <= "150000"


def is_weekday() -> bool:
    """判断今天是否为工作日"""
    return datetime.date.today().weekday() < 5


# ============================================================
# 入口
# ============================================================
if __name__ == "__main__":
    logger.info("=" * 60)
    logger.info("首板接力策略启动（模拟版）")
    logger.info(f"参数: 最大持仓={Config.MAX_HOLD} | 扫板涨幅≥{Config.PRE_BUY_RISE*100}% | 单只上限={Config.MAX_PER_STOCK}元")
    logger.info("=" * 60)
    logger.log_config({k: v for k, v in vars(Config).items() if k.isupper()})

    # --- 1. 创建交易 API ---
    xt_trader = XtQuantTrader(Config.MINI_QMT_PATH, Config.SESSION_ID)
    state.acc = StockAccount(Config.ACCOUNT_ID, Config.ACCOUNT_TYPE)

    # --- 2. 注册回调 ---
    callback = StrategyCallback()
    xt_trader.register_callback(callback)
    xt_trader.start()

    # --- 3. 连接 MiniQMT ---
    connect_ret = xt_trader.connect()
    logger.info(f"交易连接结果: {connect_ret} (0=成功)")
    if connect_ret != 0:
        logger.error("❌ 交易连接失败，请检查 MiniQMT 是否已启动并登录")
        sys.exit(1)

    # --- 4. 订阅账号 ---
    sub_ret = xt_trader.subscribe(state.acc)
    logger.info(f"账号订阅结果: {sub_ret} (0=成功)")

    # --- 5. 同步已有持仓 ---
    sync_positions_from_broker()

    # --- 5.5 连接 xtdata 到正确的 MiniQMT 实例 ---
    connect_xtdata()

    # --- 6. 下载数据 + 盘前选股 ---
    state.all_main_board = download_all_data()
    candidates_raw = screen_first_board(state.all_main_board)
    logger.info(f"盘前候选池: {candidates_raw}")

    # --- 7. 等待竞价结束再过滤 ---
    if is_trading_time():
        # 如果已经过 9:25，直接进行竞价过滤
        now = datetime.datetime.now().strftime("%H%M%S")
        if now >= Config.AUCTION_TIME:
            state.candidate = auction_filter(candidates_raw)
            state.auction_done = True  # 已过滤，主循环不再重复
        else:
            state.candidate = candidates_raw  # 先用原始候选，等主循环到 9:25 再过滤
    else:
        logger.info("当前非交易时间，跳过竞价过滤，使用原始候选池")
        state.candidate = candidates_raw

    # --- 7.5 盘中重启：恢复上次运行时保存的状态 ---
    if is_trading_time():
        now_str = datetime.datetime.now().strftime("%H%M%S")
        if now_str >= "092500":
            _load_intraday_state()
            # 确保恢复的 bought_today 与 positions 一致
            for s in state.positions:
                state.bought_today.add(s)
            logger.info(f"盘中恢复: bought_today={state.bought_today} today_bought={state.today_bought}")

    # --- 8. 订阅全推行情（盘中监控核心）---
    if state.candidate:
        logger.info(f"订阅全推行情，监控 {len(state.candidate)} 只股票...")
        # 对候选池中的股票订阅tick行情
        for stock in state.candidate:
            try:
                xtdata.subscribe_quote(stock, period="tick", count=0)
            except Exception:
                continue
        # 同时注册全推回调（覆盖沪深全市场）
        try:
            xtdata.subscribe_whole_quote(["SH", "SZ"], callback=on_whole_quote_tick)
            logger.info("全推行情回调已注册")
        except Exception as e:
            logger.info(f"全推回调注册失败: {e}，将使用定时轮询模式")
    else:
        logger.warning("⚠ 候选池为空，仅进入监听模式")

    logger.info("策略初始化完成，进入主循环...")
    logger.info("=" * 60)

    # 启动通知
    tracker.candidates_count = len(candidates_raw)
    push.on_startup(len(state.candidate), state.available_cash, state.total_asset,
                    tracker.prev_day_asset)

    # --- 9. 主循环 ---
    _last_phase = ""              # 追踪阶段变化
    _last_status_log = ""         # 追踪上次状态日志分钟

    try:
        while True:
            now = datetime.datetime.now()
            now_str = now.strftime("%H%M%S")

            # 只在交易日运行
            if not is_weekday():
                logger.info("今日非交易日，策略休眠")
                time.sleep(3600)
                continue

            # 盘前：候选池为空时尽早刷新数据（覆盖周末/节假日挂机场景），6:00 后执行
            if not state._pre_market_refreshed and not state.candidate and now_str >= "060000" and now_str < "092500":
                state._pre_market_refreshed = True
                logger.info("候选池为空，盘前刷新数据并选股...")
                state.all_main_board = download_all_data()
                candidates_raw = screen_first_board(state.all_main_board)
                state.candidate = candidates_raw
                logger.info(f"盘前候选池已刷新: {len(state.candidate)} 只")
                if state.candidate:
                    for stock in state.candidate:
                        try:
                            xtdata.subscribe_quote(stock, period="tick", count=0)
                        except Exception:
                            continue
                    try:
                        xtdata.subscribe_whole_quote(["SH", "SZ"], callback=on_whole_quote_tick)
                        logger.info("全推行情回调已注册")
                    except Exception as e:
                        logger.warning(f"全推回调注册失败: {e}，将使用定时轮询模式")

            # 盘中阶段（9:25 ~ 15:00，卖出检查自带时间窗口无需单独尾盘阶段）
            if "092500" <= now_str < "150000":
                if _last_phase != "intraday":
                    _last_phase = "intraday"
                    logger.info(f"━━━ 进入盘中阶段 {now.strftime('%H:%M:%S')} ━━━")
                    logger.info(f"  候选池: {len(state.candidate)}只 | 持仓: {len(state.positions)}只 | 已买: {len(state.bought_today)}只")
                # 首次进入盘中：重同步持仓 + 执行竞价过滤 + 重置卖出标记
                if not state.auction_done:
                    state.auction_done = True
                    _sell_flags.clear()  # 新交易日重置卖出去重标记
                    _check_logged.clear()  # 新交易日重置日志限流
                    _candidate_logged.clear()  # 新交易日重置候选日志限流
                    _sell_blocked.clear()  # 新交易日重置卖出阻止标记
                    _sell_blocked_until.clear()  # 新交易日重置临时卖出封锁
                    state.bought_today.clear()  # 新交易日，清除"今日已买"标记
                    state.today_bought.clear()  # 新交易日，清除今日实际买入记录
                    state._window_closed_logged = False  # 重置10:30窗口提示
                    state._pre_market_refreshed = False   # 重置盘前刷新标记（下一交易日可用）
                    _heartbeat["callback_fired"] = False  # 重置全推回调首次触发标记
                    # 重同步券商持仓（过夜持仓重新纳入追踪），不标记为"今日买入"
                    sync_positions_from_broker(mark_bought=False)
                    # 防止过夜持仓被重复买入：将已持仓股票加入 bought_today
                    for s in state.positions:
                        state.bought_today.add(s)
                    # 重置所有持仓的一日性检查标记
                    for hs in state.hold_states.values():
                        hs.tick_buffer.clear()
                        hs.highest_price = 0.0
                        hs.highest_profit = 0.0
                        hs.touched_limit = False
                        hs.open_5min_low = 0.0
                        hs.limit_fail_time = ""
                        hs.limit_fail_sold_half = False
                        hs.reached_5pct_before_0935 = False
                        hs.auction_cut_done = False
                        hs.auction_cut_pending = False
                        hs.avg_line_done = False
                        hs.waterfall_done = False
                        hs.tail_close_done = False
                        hs.time_stop_done = False
                        hs.break_low_since = ""
                        hs.last_cum_vol = 0.0
                        hs.last_cum_amt = 0.0
                        hs._prices_0930_0935.clear()
                        hs.avg_line_after_done = ""
                        hs.time_decay_done = False
                        hs.open_crash_done = False
                        hs.volume_dry_done = False
                    logger.info("首次进入盘中，执行竞价过滤...")
                    state.candidate = auction_filter(state.candidate)
                    tracker.candidates_after_auction = len(state.candidate)
                    logger.info(f"竞价后候选池: {len(state.candidate)} 只")

                # 合并 tick 获取：一次 get_full_tick 同时服务卖出检查和买入轮询
                pos_stocks = list(state.positions.keys())
                all_monitored = list(set(pos_stocks + state.candidate))
                try:
                    all_ticks = xtdata.get_full_tick(all_monitored)
                except Exception:
                    all_ticks = None

                # 轮询兜底（每3秒检查候选池，防止全推回调失效）
                poll_candidates(all_ticks)

                # 卖出逻辑检查（每秒遍历所有持仓，各规则互不阻塞）
                run_all_sell_checks(all_ticks)

                # 日内最大亏损熔断检查
                if (Config.MAX_DAILY_LOSS_RATIO > 0 and tracker.start_asset > 0
                        and tracker.total_pnl < -tracker.start_asset * Config.MAX_DAILY_LOSS_RATIO):
                    state.trading_enabled = False
                    logger.alert(f"🛑 触发日内最大亏损熔断! 累计亏损{tracker.total_pnl:,.0f}元 "
                        f"> {tracker.start_asset * Config.MAX_DAILY_LOSS_RATIO:,.0f}元 ({Config.MAX_DAILY_LOSS_RATIO*100:.0f}%)")
                    push.on_circuit_breaker(
                        abs(tracker.total_pnl),
                        tracker.start_asset * Config.MAX_DAILY_LOSS_RATIO)

                # 每 30 秒刷新一次资产信息
                if now.second % 30 == 0:
                    try:
                        asset = xt_trader.query_stock_asset(state.acc)
                        if asset:
                            state.available_cash = asset.cash
                    except Exception:
                        pass

                # 每 5 分钟输出一次持仓状态摘要
                minute_key = now.strftime("%H%M")
                if minute_key != _last_status_log and now.second > 10:
                    _last_status_log = minute_key
                    if state.positions:
                        summary_parts = []
                        for s, p in state.positions.items():
                            hs = state.hold_states.get(s)
                            if hs:
                                profit = (hs.highest_profit or 0) * 100
                                touch = "摸板" if hs.touched_limit else "未摸"
                                summary_parts.append(
                                    f"{NotifyPusher._name(s)} {p['volume']}股 最高+{profit:.1f}% {touch}"
                                )
                        logger.info(f"📋 持仓摘要 [{len(state.positions)}只]: " + " | ".join(summary_parts))
                    elif state.candidate:
                        logger.info(f"📋 状态: 无持仓 | 候选{len(state.candidate)}只 | 已买{len(state.bought_today)}只 | "
                            f"可用{state.available_cash:.0f}元")
                    # 10:30 后扫板窗口关闭，提示一次
                    if "103000" <= now_str < "103500" and not getattr(state, "_window_closed_logged", False):
                        state._window_closed_logged = True
                        if state.bought_today:
                            logger.info(f"⏰ 扫板窗口已关闭(10:30) | 今日共买入{len(state.bought_today)}只")
                        else:
                            logger.info(f"⏰ 扫板窗口已关闭(10:30) | 今日无买入")

            # 收盘后（15:00+）
            elif now_str >= "150000":
                if _last_phase != "closed":
                    _last_phase = "closed"
                    state.trading_enabled = False
                    logger.info(f"━━━ 已收盘 {now.strftime('%H:%M:%S')} | 今日买入{len(state.bought_today)}只 | 剩余持仓{len(state.positions)}只 ━━━")

                # 收盘后风控补一次
                if now_str < "150100":
                    run_all_sell_checks()

                # 收盘后自动下载今日数据（每天仅触发一次）
                today_str = now.strftime("%Y%m%d")
                if "150500" <= now_str and state.last_download_date != today_str:
                    state.last_download_date = today_str
                    # 获取收盘资产快照
                    try:
                        asset = xt_trader.query_stock_asset(state.acc)
                        if asset:
                            state.available_cash = asset.cash
                            state.total_asset = asset.total_asset
                            tracker.end_cash = asset.cash
                            tracker.end_asset = asset.total_asset
                    except Exception:
                        pass
                    # 保存资产快照供下交易日比较
                    tracker.save_asset_snapshot(tracker.end_cash, tracker.end_asset)
                    # 构建收盘总结并推送
                    end_positions = len(state.positions)
                    lines = [
                        f"日期：**{tracker.date}**",
                        "",
                        f"📊 **交易统计**",
                        f"买入：**{len(tracker.buys)}** 笔 | 卖出：**{len(tracker.sells)}** 笔",
                        f"总买入：**¥{tracker.total_buy_amount:,.0f}** | 总卖出：**¥{tracker.total_sell_amount:,.0f}**",
                    ]
                    if tracker.sells:
                        lines.append(
                            f"实现盈亏：**{'+' if tracker.total_pnl >= 0 else ''}{tracker.total_pnl:,.0f}** 元 | "
                            f"胜率：**{tracker.win_rate:.0f}%** ({tracker.win_count}/{len(tracker.sells)})"
                        )
                    lines += [
                        "",
                        f"💼 **资产**",
                        f"开盘前：**¥{tracker.start_asset:,.0f}** | 收盘：**¥{tracker.end_asset:,.0f}**",
                        f"变化：**{'+' if tracker.asset_change() >= 0 else ''}{tracker.asset_change():,.0f}** "
                        f"({tracker.asset_change_pct():+.2f}%)",
                        "",
                        f"📦 **当前持仓**：**{end_positions}** 只",
                    ]
                    push.on_daily_summary({"lines": lines})
                    # 生成复盘报告（JSON + 增强 Excel）
                    reporter.update_symbol_pnl()
                    reporter.export_json(f"trade_logs/{tracker.date}_report.json")
                    reporter.export_excel(f"trade_logs/{tracker.date}_交易记录.xlsx")
                    # 下载数据 + 重新筛选
                    logger.info("收盘后自动下载今日日线数据...")
                    state.all_main_board = download_all_data()
                    candidates_raw = screen_first_board(state.all_main_board)
                    logger.info(f"明日候选池已就绪: {len(candidates_raw)} 只")
                    state.candidate = candidates_raw
                    # 重置当日状态（不清空持仓，过夜持仓保留到次日）
                    state.bought_today.clear()
                    state.auction_done = False
                    state._pre_market_refreshed = False
                    _last_phase = ""
                    _last_status_log = ""
                    # 重置 tracker
                    tracker.buys.clear()
                    tracker.sells.clear()
                    tracker.candidates_count = 0
                    tracker.candidates_after_auction = 0
                    logger.info("今日任务全部完成，策略进入待机...")

                time.sleep(300)  # 收盘后每5分钟检查一次

            # 早盘前（00:00 ~ 09:25）
            else:
                pass  # 等待开盘，不做操作

            time.sleep(1)

    except KeyboardInterrupt:
        logger.info("收到停止信号，策略退出...")
    except Exception as e:
        logger.info(f"主循环异常: {e}")
        logger.info(traceback.format_exc())
    finally:
        state.trading_enabled = False
        xt_trader.stop()
        logger.info("策略已停止")
