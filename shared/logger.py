# -*- coding: utf-8 -*-
"""
结构化日志模块 — 全链路日志（需求1）

分级：DEBUG / INFO / WARNING / ERROR / ALERT
轮转：每日自动切新文件，保留30天
追踪：trade_id 打通买入→持仓→卖出全链路
"""

import logging
import logging.handlers
import os


class StructuredLogger:
    """分级日志器，每日轮转，支持 phase 标记和 trade_id 追踪"""

    def __init__(self, log_path: str, level: str = "INFO", max_days: int = 30):
        self.log_path = log_path
        self._level_name = level
        self._logger = logging.getLogger(f"qmt_strategy_{os.path.basename(log_path)}")
        self._logger.setLevel(logging.DEBUG)  # 由 handler 控制实际输出级别
        self._logger.handlers.clear()

        # 文件输出：每日轮转，保留 max_days 天
        file_handler = logging.handlers.TimedRotatingFileHandler(
            filename=log_path,
            when="midnight",
            interval=1,
            backupCount=max_days,
            encoding="utf-8",
        )
        file_handler.suffix = "%Y%m%d"
        file_handler.setLevel(getattr(logging, level.upper(), logging.INFO))
        file_handler.setFormatter(logging.Formatter(
            "[%(asctime)s] [%(levelname)-7s] %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        ))
        self._logger.addHandler(file_handler)

        # 控制台输出：INFO 及以上（与文件一致）
        console_handler = logging.StreamHandler()
        console_handler.setLevel(logging.INFO)
        console_handler.setFormatter(logging.Formatter(
            "[%(asctime)s] [%(levelname)-7s] %(message)s",
            datefmt="%H:%M:%S",
        ))
        self._logger.addHandler(console_handler)

    def _fmt(self, msg: str, phase: str = "", trade_id: str = "") -> str:
        """组装日志消息：可选的 phase 和 trade_id 前缀"""
        parts = []
        if phase:
            parts.append(f"[{phase}]")
        if trade_id:
            parts.append(f"[{trade_id}]")
        parts.append(msg)
        return " ".join(parts)

    def debug(self, msg: str, phase: str = "", trade_id: str = ""):
        """调试信息，仅写入文件"""
        self._logger.debug(self._fmt(msg, phase, trade_id))

    def info(self, msg: str, phase: str = "", trade_id: str = ""):
        """正常流程日志"""
        self._logger.info(self._fmt(msg, phase, trade_id))

    def warning(self, msg: str, phase: str = "", trade_id: str = ""):
        """非致命问题"""
        self._logger.warning(self._fmt(msg, phase, trade_id))

    def error(self, msg: str, phase: str = "", trade_id: str = ""):
        """需要关注的错误"""
        self._logger.error(self._fmt(msg, phase, trade_id))

    def alert(self, msg: str, phase: str = "", trade_id: str = ""):
        """需要立即处理的告警（级别高于 ERROR）"""
        self._logger.critical(self._fmt(msg, phase, trade_id))

    def log_config(self, config_dict: dict):
        """启动时 dump 全部 Config 参数"""
        self.info("=" * 50, phase="启动")
        self.info("策略配置:", phase="启动")
        for k, v in sorted(config_dict.items()):
            self.info(f"  {k} = {v}", phase="启动")
        self.info("=" * 50, phase="启动")
