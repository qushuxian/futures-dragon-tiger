#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
多交易所重点期货品种 01·05·09 合约历史导入与自动增量同步引擎
(郑州商品交易所 纯碱 SA / 玻璃 FG + 大连商品交易所 焦煤 JM / 焦炭 J)
--------------------------------------------------------------------------------
功能：
1. 【历史冷启动导入】：
   - 郑商所 (CZCE)：自动扫描 temp/ 下官方历史包（ALLFUTURES*.zip / .txt / *FUTURES*.xlsx），
     提取纯碱 (SA) 与玻璃 (FG) 的 01/05/09 合约，将 3 位合约码标准化为 4 位 (如 SA701 -> SA2701)。
   - 大商所 (DCE)：自动扫描 temp/ 下官方全品种年度压缩包（allVarietyFtr*.zip 内 jm_ftr.xlsx / j_ftr.xlsx
     或独立 Excel），提取焦煤 (JM) 与焦炭 (J) 的 01/05/09 合约入库 SQLite。
2. 【未来自动增量同步】：
   - 郑商所 (SA/FG)：直连郑商所官方 DFS 静态日行情文本 FutureDataDaily.txt 低频限速补齐。
   - 大商所 (JM/J)：因大商所官网启用瑞数反爬 (HTTP 412)，采用经交叉验证与官方 0 差异的新浪财经新版日线接口
     InnerFuturesNewService.getDailyKLine，每日盘后 (北京时间 15:05 后) 仅拉取 6 个活跃合约增量补齐，
     且绝不覆盖已有官方归档记录、绝不混入盘中未收盘 K 线。
3. 【专业清洗与物化】：
   - 剔除千分位逗号；所有 <= 0.00 的占位脏价统一清洗为 NULL。
   - 统一落盘 SQLite (data/coking_coal.db -> futures_daily_bars)，并物化导出前端 JSON 与 .data.js 离线垫片。
"""

import os
import io
import sys
import re
import json
import time
import zipfile
import datetime
import argparse
import warnings
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, List, Any, Optional, Tuple, Set

import requests
from requests.adapters import HTTPAdapter
import pandas as pd
import openpyxl

warnings.filterwarnings("ignore", category=UserWarning, module="openpyxl")

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(CURRENT_DIR)
DATA_DIR = os.path.join(PROJECT_ROOT, "data")
TEMP_DIR = os.path.join(PROJECT_ROOT, "temp")
if CURRENT_DIR not in sys.path:
    sys.path.insert(0, CURRENT_DIR)
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

JSON_OUTPUT_PATH = os.path.join(DATA_DIR, "czce_spread_bars.json")
JS_OUTPUT_PATH = os.path.join(DATA_DIR, "czce_spread_bars.data.js")

CZCE_VARIETIES = ("SA", "FG")
DCE_VARIETIES = ("JM", "J")
TARGET_VARIETIES = ("FG", "SA", "JM", "J")
TARGET_MONTHS = ("01", "05", "09")
FG_TARGET_MONTHS = ("01", "03", "05", "07", "09", "11")
TARGET_MONTHS_BY_VARIETY: Dict[str, Tuple[str, ...]] = {
    "FG": FG_TARGET_MONTHS,
    "SA": TARGET_MONTHS,
    "JM": TARGET_MONTHS,
    "J": TARGET_MONTHS,
}

# 玻璃 (FG) 采集全部奇数月 (01/03/05/07/09/11，支持 1-3/3-5/5-7/7-9/9-11/11-1 非主力价差)；纯碱 (SA) 保持 01/05/09
CZCE_CONTRACT_PATTERN = re.compile(r"^(?:(FG)(\d)(01|03|05|07|09|11)|(SA)(\d)(01|05|09))$")
DCE_CONTRACT_PATTERN = re.compile(r"^(JM|J)(\d{2})(01|05|09)$", re.IGNORECASE)
DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")

HTTP_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
}

SINA_HEADERS = dict(HTTP_HEADERS, Referer="https://finance.sina.com.cn/")


def get_beijing_now() -> datetime.datetime:
    """获取当前北京时间 (UTC+8)，兼容本地及 GitHub Actions UTC 环境"""
    return datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=8)))


def parse_float(val: Any) -> Optional[float]:
    """安全解析浮点数值（去除千分位逗号，空值返回 None）"""
    if val is None:
        return None
    try:
        if pd.isna(val):
            return None
    except Exception:
        pass
    s = str(val).strip().replace(",", "")
    if not s or s in ("-", "--", "nan", "None"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def parse_int(val: Any) -> int:
    """安全解析整数（去除千分位逗号）"""
    f = parse_float(val)
    return int(round(f)) if f is not None else 0


def clean_positive_price(val: Optional[float]) -> Optional[float]:
    """合约绝对价格不可能 <= 0，将交易所无成交/交割配对日填入的 0.00 清洗为 None"""
    if val is None or val <= 0.0:
        return None
    return val


def normalize_date_str(raw: Any) -> Optional[str]:
    """将 YYYYMMDD / YYYY-MM-DD / datetime 统一归一化为 YYYY-MM-DD"""
    if raw is None:
        return None
    if isinstance(raw, (datetime.datetime, datetime.date)):
        return raw.strftime("%Y-%m-%d")
    s = str(raw).strip()
    if len(s) >= 10 and DATE_PATTERN.match(s[:10]):
        return s[:10]
    digits = re.sub(r"[^\d]", "", s)
    if len(digits) == 8:
        return f"{digits[:4]}-{digits[4:6]}-{digits[6:8]}"
    return None


# =========================================================================
# 郑商所 (CZCE) SA / FG 解析与导入
# =========================================================================

def standardize_czce_contract(contract_raw: str, trade_date: str) -> Optional[Tuple[str, str, str]]:
    """
    将郑商所 3 位合约代码 (如 SA701, FG305) 结合交易日期标准化为 4 位合约码 (SA2701, FG2305)。
    返回: (variety, contract_std, delivery_month) 或 None
    """
    code = str(contract_raw).strip().upper()
    m = CZCE_CONTRACT_PATTERN.match(code)
    if not m:
        return None

    if m.group(1):
        variety, y_digit_str, d_month_str = m.group(1), m.group(2), m.group(3)
    else:
        variety, y_digit_str, d_month_str = m.group(4), m.group(5), m.group(6)
    y_digit = int(y_digit_str)
    d_month = int(d_month_str)

    t_year = int(trade_date[:4])
    t_month = int(trade_date[5:7])
    t_ym = t_year * 12 + t_month

    matched_year = None
    for cand_year in (t_year, t_year + 1, t_year + 2):
        if cand_year % 10 == y_digit:
            cand_ym = cand_year * 12 + d_month
            if t_ym <= cand_ym <= t_ym + 15:
                matched_year = cand_year
                break

    if matched_year is None:
        for cand_year in (t_year, t_year + 1, t_year - 1):
            if cand_year % 10 == y_digit:
                matched_year = cand_year
                break

    yy = f"{matched_year % 100:02d}"
    contract_std = f"{variety}{yy}{d_month_str}"
    return variety, contract_std, d_month_str


def build_bar_record(
    trade_date: str,
    contract_raw: str,
    fields: List[Any],
    data_source: str,
) -> Optional[Dict[str, Any]]:
    """
    统一构造郑商所标准化日行情记录。
    fields 对应顺序 (13 列):
    [0]昨结算, [1]今开盘, [2]最高价, [3]最低价, [4]今收盘, [5]今结算,
    [6]涨跌1, [7]涨跌2, [8]成交量, [9]持仓量, [10]增减量, [11]成交额(万元), [12]交割结算价
    """
    if not DATE_PATTERN.match(trade_date):
        return None
    std = standardize_czce_contract(contract_raw, trade_date)
    if not std:
        return None
    variety, contract_std, delivery_month = std

    def _get(idx: int) -> Any:
        return fields[idx] if idx < len(fields) else None

    return {
        "exchange": "CZCE",
        "trade_date": trade_date,
        "variety": variety,
        "contract_raw": str(contract_raw).strip().upper(),
        "contract_std": contract_std,
        "delivery_month": delivery_month,
        "prev_settle": clean_positive_price(parse_float(_get(0))),
        "open": clean_positive_price(parse_float(_get(1))),
        "high": clean_positive_price(parse_float(_get(2))),
        "low": clean_positive_price(parse_float(_get(3))),
        "close": clean_positive_price(parse_float(_get(4))),
        "settle": clean_positive_price(parse_float(_get(5))),
        "chg_close": parse_float(_get(6)),
        "chg_settle": parse_float(_get(7)),
        "volume": parse_int(_get(8)),
        "open_interest": parse_int(_get(9)),
        "oi_change": parse_int(_get(10)),
        "turnover": parse_float(_get(11)) or 0.0,
        "delivery_settle": clean_positive_price(parse_float(_get(12))),
        "data_source": data_source,
    }


def _parse_history_txt_content(text: str, source_tag: str) -> List[Dict[str, Any]]:
    """解析郑商所年度历史文本 (含交易日期首列，15 列 | 分隔)"""
    records: List[Dict[str, Any]] = []
    for raw_line in text.splitlines():
        if "|" not in raw_line:
            continue
        parts = [p.strip() for p in raw_line.split("|")]
        if len(parts) < 13:
            continue
        trade_date = parts[0]
        contract_raw = parts[1]
        if not DATE_PATTERN.match(trade_date):
            continue
        rec = build_bar_record(trade_date, contract_raw, parts[2:], data_source=source_tag)
        if rec:
            records.append(rec)
    return records


def _parse_daily_txt_content(trade_date: str, text: str, source_tag: str = "czce_daily_txt") -> Tuple[List[Dict[str, Any]], bool]:
    """解析郑商所单日官方行情文本 FutureDataDaily.txt (无日期首列，14 列 | 分隔)"""
    records: List[Dict[str, Any]] = []
    has_any_contract = False

    for raw_line in text.splitlines():
        if "|" not in raw_line:
            continue
        parts = [p.strip() for p in raw_line.split("|")]
        if len(parts) < 12:
            continue
        first_col = parts[0]
        if first_col in ("合约代码", "小计", "总计", ""):
            continue
        if re.match(r"^[A-Z]{2}\d{3}$", first_col.upper()):
            has_any_contract = True
        rec = build_bar_record(trade_date, first_col, parts[1:], data_source=source_tag)
        if rec:
            records.append(rec)

    return records, has_any_contract


def import_local_temp_files(temp_dir: str = TEMP_DIR) -> List[Dict[str, Any]]:
    """自动扫描 temp/ 目录并解析郑商所官方历史包 (.zip 内 .txt / .txt / 郑商所 .xlsx)"""
    if not os.path.isdir(temp_dir):
        return []

    all_records: List[Dict[str, Any]] = []
    entries = sorted(os.listdir(temp_dir))
    for fname in entries:
        fpath = os.path.join(temp_dir, fname)
        if not os.path.isfile(fpath) or fname.startswith("."):
            continue

        lower = fname.lower()
        if lower.endswith(".zip"):
            try:
                with zipfile.ZipFile(fpath, "r") as zf:
                    zip_count = 0
                    for inner in zf.namelist():
                        inner_base = os.path.basename(inner)
                        if not inner_base.lower().endswith(".txt"):
                            continue
                        upper_base = inner_base.upper()
                        if not (upper_base.startswith("ALL") or upper_base.startswith("SA") or upper_base.startswith("FG")):
                            continue
                        raw_bytes = zf.read(inner)
                        try:
                            txt = raw_bytes.decode("utf-8")
                        except UnicodeDecodeError:
                            txt = raw_bytes.decode("gb18030", errors="ignore")
                        recs = _parse_history_txt_content(txt, source_tag=f"czce_zip:{fname}")
                        all_records.extend(recs)
                        zip_count += len(recs)
                    if zip_count > 0:
                        print(f"📦 [郑商所历史导入] {fname} -> 提取 SA/FG 01·05·09 记录 {zip_count} 条")
            except Exception as e:
                print(f"  ⚠️ 读取压缩包 {fname} 失败: {e}")

        elif lower.endswith(".txt"):
            try:
                with open(fpath, "rb") as f:
                    raw_bytes = f.read()
                try:
                    txt = raw_bytes.decode("utf-8")
                except UnicodeDecodeError:
                    txt = raw_bytes.decode("gb18030", errors="ignore")
                recs = _parse_history_txt_content(txt, source_tag=f"czce_txt:{fname}")
                all_records.extend(recs)
                if recs:
                    print(f"📄 [郑商所历史导入] {fname} -> 提取 SA/FG 01·05·09 记录 {len(recs)} 条")
            except Exception as e:
                print(f"  ⚠️ 读取文本 {fname} 失败: {e}")

        elif lower.endswith((".xlsx", ".xls")) and lower not in ("jm_ftr.xlsx", "j_ftr.xlsx"):
            try:
                df = pd.read_excel(fpath, header=None, engine="openpyxl" if lower.endswith(".xlsx") else None)
                xlsx_count = 0
                for idx in range(len(df)):
                    row_vals = list(df.iloc[idx].values)
                    if len(row_vals) < 13:
                        continue
                    t_date = str(row_vals[0]).strip()[:10]
                    if not DATE_PATTERN.match(t_date):
                        continue
                    rec = build_bar_record(t_date, row_vals[1], row_vals[2:], data_source=f"czce_xlsx:{fname}")
                    if rec:
                        all_records.append(rec)
                        xlsx_count += 1
                if xlsx_count > 0:
                    print(f"📊 [郑商所历史导入] {fname} -> 提取 SA/FG 01·05·09 记录 {xlsx_count} 条")
            except Exception as e:
                print(f"  ⚠️ 读取 Excel {fname} 失败: {e}")

    return all_records


# =========================================================================
# 大商所 (DCE) JM / J 官方历史包导入与新浪新版接口增量同步
# =========================================================================

def build_dce_bar_record(row_vals: Tuple[Any, ...], data_source: str) -> Optional[Dict[str, Any]]:
    """
    解析大商所官方历史 Excel 单行数据 (15 列):
    [0]商品/品种名称, [1]合约名称 (jm2601/j2601), [2]交易日期 (20260105),
    [3]开盘价, [4]最高价, [5]最低价, [6]收盘价, [7]前结算价, [8]结算价,
    [9]涨跌, [10]涨跌1, [11]成交量, [12]持仓量, [13]持仓量变化, [14]成交额
    """
    if not row_vals or len(row_vals) < 12:
        return None
    contract_raw = str(row_vals[1] or "").strip()
    m = DCE_CONTRACT_PATTERN.match(contract_raw)
    if not m:
        return None

    trade_date = normalize_date_str(row_vals[2])
    if not trade_date:
        return None

    variety = m.group(1).upper()
    yy = m.group(2)
    delivery_month = m.group(3)
    contract_std = f"{variety}{yy}{delivery_month}"

    def _get(idx: int) -> Any:
        return row_vals[idx] if idx < len(row_vals) else None

    return {
        "exchange": "DCE",
        "trade_date": trade_date,
        "variety": variety,
        "contract_raw": contract_raw.lower(),
        "contract_std": contract_std,
        "delivery_month": delivery_month,
        "prev_settle": clean_positive_price(parse_float(_get(7))),
        "open": clean_positive_price(parse_float(_get(3))),
        "high": clean_positive_price(parse_float(_get(4))),
        "low": clean_positive_price(parse_float(_get(5))),
        "close": clean_positive_price(parse_float(_get(6))),
        "settle": clean_positive_price(parse_float(_get(8))),
        "chg_close": parse_float(_get(9)),
        "chg_settle": parse_float(_get(10)),
        "volume": parse_int(_get(11)),
        "open_interest": parse_int(_get(12)),
        "oi_change": parse_int(_get(13)),
        "turnover": parse_float(_get(14)) or 0.0,
        "delivery_settle": None,
        "data_source": data_source,
    }


def _parse_dce_xlsx_bytes(raw_bytes: bytes, source_tag: str) -> List[Dict[str, Any]]:
    """使用 openpyxl 只读流式解析大商所 jm_ftr.xlsx / j_ftr.xlsx"""
    records: List[Dict[str, Any]] = []
    wb = openpyxl.load_workbook(io.BytesIO(raw_bytes), read_only=True, data_only=True)
    try:
        ws = wb.active
        for idx, row in enumerate(ws.iter_rows(values_only=True)):
            if idx == 0:
                continue
            rec = build_dce_bar_record(row, data_source=source_tag)
            if rec:
                records.append(rec)
    finally:
        wb.close()
    return records


def import_dce_temp_files(temp_dir: str = TEMP_DIR) -> List[Dict[str, Any]]:
    """自动扫描 temp/ 目录并解析大商所官方年度包 (.zip 内 jm_ftr.xlsx / j_ftr.xlsx 或独立文件)"""
    if not os.path.isdir(temp_dir):
        return []

    all_records: List[Dict[str, Any]] = []
    for fname in sorted(os.listdir(temp_dir)):
        fpath = os.path.join(temp_dir, fname)
        if not os.path.isfile(fpath) or fname.startswith("."):
            continue

        lower = fname.lower()
        if lower.endswith(".zip"):
            try:
                with zipfile.ZipFile(fpath, "r") as zf:
                    targets = [
                        n for n in zf.namelist()
                        if os.path.basename(n).lower() in ("jm_ftr.xlsx", "j_ftr.xlsx")
                    ]
                    if not targets:
                        continue
                    zip_count = 0
                    for inner in sorted(targets):
                        recs = _parse_dce_xlsx_bytes(zf.read(inner), source_tag=f"dce_zip:{fname}")
                        all_records.extend(recs)
                        zip_count += len(recs)
                    if zip_count > 0:
                        print(f"📦 [大商所历史导入] {fname} -> 提取 JM/J 01·05·09 记录 {zip_count} 条")
            except Exception as e:
                print(f"  ⚠️ 读取大商所压缩包 {fname} 失败: {e}")

        elif lower in ("jm_ftr.xlsx", "j_ftr.xlsx"):
            try:
                with open(fpath, "rb") as f:
                    recs = _parse_dce_xlsx_bytes(f.read(), source_tag=f"dce_xlsx:{fname}")
                all_records.extend(recs)
                if recs:
                    print(f"📊 [大商所历史导入] {fname} -> 提取 JM/J 01·05·09 记录 {len(recs)} 条")
            except Exception as e:
                print(f"  ⚠️ 读取大商所 Excel {fname} 失败: {e}")

    return all_records


def fetch_sina_dce_contract_kline(contract_std: str, timeout: float = 10.0, retries: int = 2) -> List[Dict[str, Any]]:
    """
    通过新浪财经新版期货日线接口 InnerFuturesNewService.getDailyKLine 获取单个大商所合约日线。
    返回原始 dict 列表: [{"d":"2026-12-01","o":...,"h":...,"l":...,"c":...,"v":...,"p":...,"s":...}, ...]
    """
    url = (
        "https://stock2.finance.sina.com.cn/futures/api/jsonp.php/"
        f"var%20_x=/InnerFuturesNewService.getDailyKLine?symbol={contract_std}"
    )
    for attempt in range(retries + 1):
        try:
            resp = requests.get(url, headers=SINA_HEADERS, timeout=timeout)
            if resp.status_code == 200 and resp.text:
                m = re.search(r"\((\[.*\])\)", resp.text, re.S)
                if m:
                    data = json.loads(m.group(1))
                    if isinstance(data, list):
                        return data
        except Exception:
            pass
        if attempt < retries:
            time.sleep(0.5 * (attempt + 1))
    return []


def generate_active_dce_contracts(start_date: datetime.date, end_date: datetime.date) -> List[str]:
    """根据日期区间生成大商所 JM/J 在该区间内活跃的 01/05/09 合约代码列表"""
    start_ym = start_date.year * 12 + start_date.month
    end_ym = end_date.year * 12 + end_date.month
    contracts: List[str] = []
    for var in DCE_VARIETIES:
        for yr in range(start_date.year, end_date.year + 3):
            yy = f"{yr % 100:02d}"
            for dm_str in TARGET_MONTHS:
                cand_ym = yr * 12 + int(dm_str)
                # 合约挂牌周期：交割月前约 12 个月至交割月当月
                if start_ym <= cand_ym <= end_ym + 14:
                    contracts.append(f"{var}{yy}{dm_str}")
    return contracts


def get_dce_db_state() -> Tuple[Dict[str, Set[str]], Set[Tuple[str, str]], Optional[str]]:
    """查询 SQLite 中大商所 JM/J 已入库日期、已有官方归档 (date, contract_std) 集合及最新日期"""
    from db_manager import get_db_connection
    conn = get_db_connection()
    cur = conn.cursor()

    cur.execute("""
        SELECT variety, trade_date, contract_std, data_source
        FROM futures_daily_bars
        WHERE variety IN ('JM', 'J') AND delivery_month IN ('01', '05', '09');
    """)
    dates_by_var: Dict[str, Set[str]] = {"JM": set(), "J": set()}
    official_keys: Set[Tuple[str, str]] = set()
    latest_date: Optional[str] = None
    for r in cur.fetchall():
        td = r["trade_date"]
        dates_by_var[r["variety"]].add(td)
        if latest_date is None or td > latest_date:
            latest_date = td
        if str(r["data_source"] or "").startswith(("dce_zip:", "dce_xlsx:")):
            official_keys.add((td, r["contract_std"]))
    conn.close()
    return dates_by_var, official_keys, latest_date


def sync_dce_incremental_bars(
    force: bool = False,
    past_days: Optional[int] = None,
    target_dates: Optional[List[str]] = None,
) -> int:
    """
    大商所 JM/J 01·05·09 自动增量同步（新浪新版日线接口）：
    - 仅拉取增量窗口内活跃的 6 个合约（JM/J 各 01/05/09），耗时 ~1 秒；
    - 绝不混入盘中未收盘 K 线（北京时间 15:05 前忽略当日 bar）；
    - 绝不覆写已从大商所官方归档导入的历史记录（保护官包结算与成交额字段）。
    """
    from db_manager import save_futures_daily_bars

    bj_now = get_beijing_now()
    bj_today = bj_now.date()
    bj_today_str = bj_today.strftime("%Y-%m-%d")
    market_closed_today = (bj_now.hour > 15) or (bj_now.hour == 15 and bj_now.minute >= 5)

    # 当日最大可安全落盘的闭市日期
    max_closed_date = bj_today if (bj_today.weekday() < 5 and market_closed_today) else (bj_today - datetime.timedelta(days=1))
    while max_closed_date.weekday() >= 5:
        max_closed_date -= datetime.timedelta(days=1)
    max_closed_str = max_closed_date.strftime("%Y-%m-%d")

    dates_by_var, official_keys, latest_dce_date = get_dce_db_state()
    latest_jm = max(dates_by_var["JM"]) if dates_by_var["JM"] else ""
    latest_j = max(dates_by_var["J"]) if dates_by_var["J"] else ""

    target_date_set = set(target_dates) if target_dates else None
    if target_date_set:
        scan_start = datetime.datetime.strptime(min(target_date_set), "%Y-%m-%d").date()
        scan_end = datetime.datetime.strptime(max(target_date_set), "%Y-%m-%d").date()
    elif past_days:
        scan_start = max_closed_date - datetime.timedelta(days=max(past_days * 2, 15))
        scan_end = max_closed_date
    elif latest_dce_date:
        latest_dt = datetime.datetime.strptime(latest_dce_date, "%Y-%m-%d").date()
        if (
            not force
            and latest_jm >= max_closed_str
            and latest_j >= max_closed_str
            and len(dates_by_var["JM"]) == len(dates_by_var["J"])
        ):
            print(
                f"⏩ 焦煤(JM)/焦炭(J) 01·05·09 合约日行情均已完整同步 "
                f"(JM={len(dates_by_var['JM'])}日, J={len(dates_by_var['J'])}日，最新: {latest_dce_date})。"
            )
            return 0
        scan_start = (latest_dt - datetime.timedelta(days=30)) if force else (latest_dt - datetime.timedelta(days=3))
        scan_end = max_closed_date
    else:
        # 若库中完全无大商所历史数据，则直接拉取近 4 年活跃与历史合约
        scan_start = datetime.date(bj_today.year - 3, 1, 1)
        scan_end = max_closed_date

    contracts = generate_active_dce_contracts(scan_start, scan_end)
    scan_start_str = scan_start.strftime("%Y-%m-%d")
    scan_end_str = scan_end.strftime("%Y-%m-%d")
    print(f"🌐 [大商所增量同步] 正在从新浪新版日线接口检查 {len(contracts)} 个 JM/J 活跃合约 ({scan_start_str} ~ {scan_end_str})...")

    new_records: List[Dict[str, Any]] = []
    for sym in contracts:
        time.sleep(0.10)
        klines = fetch_sina_dce_contract_kline(sym)
        if not klines:
            continue
        m = DCE_CONTRACT_PATTERN.match(sym)
        if not m:
            continue
        var, dm_str = m.group(1).upper(), m.group(3)

        prev_settle_val: Optional[float] = None
        for row in klines:
            d_str = str(row.get("d") or "").strip()[:10]
            if not DATE_PATTERN.match(d_str):
                continue
            settle_val = clean_positive_price(parse_float(row.get("s")))

            # 严格过滤：不落盘未来日期或当日未收盘盘中 K 线
            if d_str > bj_today_str or (d_str == bj_today_str and not market_closed_today):
                prev_settle_val = settle_val
                continue

            in_window = (
                (d_str in target_date_set) if target_date_set
                else (scan_start_str <= d_str <= scan_end_str)
            )
            if in_window:
                # 保护已有大商所官方历史包记录不被新浪增量覆盖
                if (d_str, sym) not in official_keys or force:
                    # 非强制模式下，已有该日期数据的历史日也不必重复覆盖（仅补新日期或缺失合约）
                    if force or target_date_set or (d_str not in dates_by_var[var]) or (d_str > (latest_dce_date or "")):
                        close_val = clean_positive_price(parse_float(row.get("c")))
                        chg_close = round(close_val - prev_settle_val, 2) if (close_val is not None and prev_settle_val is not None) else None
                        chg_settle = round(settle_val - prev_settle_val, 2) if (settle_val is not None and prev_settle_val is not None) else None
                        new_records.append({
                            "exchange": "DCE",
                            "trade_date": d_str,
                            "variety": var,
                            "contract_raw": sym.lower(),
                            "contract_std": sym,
                            "delivery_month": dm_str,
                            "prev_settle": prev_settle_val,
                            "open": clean_positive_price(parse_float(row.get("o"))),
                            "high": clean_positive_price(parse_float(row.get("h"))),
                            "low": clean_positive_price(parse_float(row.get("l"))),
                            "close": close_val,
                            "settle": settle_val,
                            "chg_close": chg_close,
                            "chg_settle": chg_settle,
                            "volume": parse_int(row.get("v")),
                            "open_interest": parse_int(row.get("p")),
                            "oi_change": 0,
                            "turnover": 0.0,
                            "delivery_settle": None,
                            "data_source": "sina_inner_daily",
                        })

            prev_settle_val = settle_val

    if new_records:
        saved_dce = save_futures_daily_bars(new_records)
        dates_added = sorted({r["trade_date"] for r in new_records})
        print(f"✅ [大商所增量同步] 成功写入 {saved_dce} 条 JM/J 日行情 ({dates_added[0]} ~ {dates_added[-1]})。")
        return saved_dce
    else:
        print(f"⏩ [大商所增量同步] 区间内无新增收盘日线（最新已同步至 {latest_dce_date or '无'}）。")
        return 0


# =========================================================================
# 郑商所 (CZCE) 官方按日增量拉取
# =========================================================================

def fetch_czce_daily_file(
    trade_date: str,
    timeout: float = 10.0,
    retries: int = 2,
    session: Optional[requests.Session] = None,
) -> Tuple[str, Optional[str], int]:
    """拉取郑商所单日官方行情静态文本 FutureDataDaily.txt"""
    date_clean = trade_date.replace("-", "")
    year = date_clean[:4]
    url = f"http://www.czce.com.cn/cn/DFSStaticFiles/Future/{year}/{date_clean}/FutureDataDaily.txt"

    getter = session.get if session is not None else requests.get
    last_status = 0
    for attempt in range(retries + 1):
        try:
            resp = getter(url, headers=HTTP_HEADERS, timeout=timeout)
            last_status = resp.status_code
            if resp.status_code == 200:
                try:
                    txt = resp.content.decode("utf-8")
                except UnicodeDecodeError:
                    txt = resp.content.decode("gb18030", errors="ignore")
                return trade_date, txt, 200
            if resp.status_code == 404:
                return trade_date, None, 404
        except Exception:
            pass
        if attempt < retries:
            time.sleep(0.5 * (attempt + 1))

    return trade_date, None, last_status


def get_db_daily_bar_coverage() -> Tuple[Dict[str, Set[str]], Set[str]]:
    """查询 SQLite 中已完整入库 SA(3个月: 01/05/09) 与 FG(6个月: 01/03/05/07/09/11) 的日期集合，以及已知非交易日集合"""
    from db_manager import get_db_connection
    conn = get_db_connection()
    cur = conn.cursor()

    complete_by_var: Dict[str, Set[str]] = {"SA": set(), "FG": set()}

    cur.execute("""
        SELECT trade_date, COUNT(DISTINCT delivery_month) as m_cnt
        FROM futures_daily_bars
        WHERE variety = 'SA' AND delivery_month IN ('01', '05', '09')
        GROUP BY trade_date
        HAVING m_cnt >= 3;
    """)
    for r in cur.fetchall():
        complete_by_var["SA"].add(r["trade_date"])

    cur.execute("""
        SELECT trade_date, COUNT(DISTINCT delivery_month) as m_cnt
        FROM futures_daily_bars
        WHERE variety = 'FG' AND delivery_month IN ('01', '03', '05', '07', '09', '11')
        GROUP BY trade_date
        HAVING m_cnt >= 6;
    """)
    for r in cur.fetchall():
        complete_by_var["FG"].add(r["trade_date"])

    cur.execute("SELECT trade_date FROM trade_calendar WHERE is_trading_day = 0;")
    non_trading = {r["trade_date"] for r in cur.fetchall()}

    conn.close()
    return complete_by_var, non_trading


def get_existing_czce_bar_keys() -> Set[Tuple[str, str]]:
    """查询 SQLite 中已存在的郑商所 (trade_date, contract_std) 键集合，用于补录新月份时不覆写已有历史官包记录"""
    from db_manager import get_db_connection
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("SELECT trade_date, contract_std FROM futures_daily_bars WHERE variety IN ('SA', 'FG');")
    keys = {(r["trade_date"], r["contract_std"]) for r in cur.fetchall()}
    conn.close()
    return keys


def mark_non_trading_dates(dates: List[str]) -> None:
    """将确认休市的历史工作日记入 trade_calendar(is_trading_day=0)，避免后续重复请求"""
    if not dates:
        return
    from db_manager import get_db_connection
    conn = get_db_connection()
    conn.executemany("""
        INSERT INTO trade_calendar (trade_date, is_trading_day, notes)
        VALUES (?, 0, 'CZCE非交易日')
        ON CONFLICT(trade_date) DO NOTHING;
    """, [(d,) for d in dates])
    conn.commit()
    conn.close()


def build_incremental_date_list(
    complete_by_var: Dict[str, Set[str]],
    non_trading: Set[str],
    force: bool = False,
    past_days: Optional[int] = None,
    target_dates: Optional[List[str]] = None,
) -> List[str]:
    """计算需要从郑商所官方按日接口拉取的增量/缺口日期清单"""
    bj_now = get_beijing_now()
    today = bj_now.date()
    today_str = today.strftime("%Y-%m-%d")
    market_closed_today = (bj_now.hour > 15) or (bj_now.hour == 15 and bj_now.minute >= 5)
    both_complete = complete_by_var["SA"] & complete_by_var["FG"]

    if target_dates:
        return sorted(set(target_dates))

    if past_days:
        start_dt = today - datetime.timedelta(days=max(past_days * 2, 15))
        cand: List[str] = []
        curr = start_dt
        while curr <= today:
            if curr.weekday() < 5:
                ds = curr.strftime("%Y-%m-%d")
                if ds == today_str and not market_closed_today and not force:
                    curr += datetime.timedelta(days=1)
                    continue
                if force or (ds not in both_complete and (ds not in non_trading or ds == today_str)):
                    cand.append(ds)
            curr += datetime.timedelta(days=1)
        return cand

    one_sided_missing = (complete_by_var["SA"] ^ complete_by_var["FG"])
    all_present = complete_by_var["SA"] | complete_by_var["FG"]
    if all_present:
        latest_present = datetime.datetime.strptime(max(all_present), "%Y-%m-%d").date()
        scan_start = latest_present + datetime.timedelta(days=1)
    else:
        scan_start = datetime.date(today.year, 1, 1)

    forward_dates: Set[str] = set()
    curr = scan_start
    while curr <= today:
        if curr.weekday() < 5:
            ds = curr.strftime("%Y-%m-%d")
            if ds == today_str and not market_closed_today and not force:
                curr += datetime.timedelta(days=1)
                continue
            if ds not in non_trading or ds == today_str:
                forward_dates.add(ds)
        curr += datetime.timedelta(days=1)

    if today.weekday() < 5 and market_closed_today and today_str not in both_complete:
        forward_dates.add(today_str)

    if force:
        recent_start = today - datetime.timedelta(days=45)
        curr = recent_start
        while curr <= today:
            if curr.weekday() < 5:
                forward_dates.add(curr.strftime("%Y-%m-%d"))
            curr += datetime.timedelta(days=1)

    return sorted(one_sided_missing | forward_dates)


# =========================================================================
# 统一调度主流程与全库质量体检
# =========================================================================

def sync_czce_spread_bars(
    force: bool = False,
    past_days: Optional[int] = None,
    target_dates: Optional[List[str]] = None,
    skip_temp: bool = False,
) -> None:
    """全流程：本地 temp 历史包导入 (CZCE+DCE) -> 官方/新浪按日增量补齐 -> SQLite -> 物化前端 JSON/JS"""
    from db_manager import init_db, save_futures_daily_bars, export_futures_spreads_to_frontend
    init_db()

    complete_by_var, non_trading = get_db_daily_bar_coverage()
    existing_czce_days = len(complete_by_var["SA"] & complete_by_var["FG"])
    dce_dates_by_var, _, _ = get_dce_db_state()
    existing_dce_days = len(dce_dates_by_var["JM"] & dce_dates_by_var["J"])

    total_written = 0

    # 1. 本地 temp 历史包导入（郑商所 + 大商所各自按需冷启动，或指定 --force 时执行）
    if not skip_temp and os.path.isdir(TEMP_DIR):
        if force or existing_czce_days < 700:
            czce_temp_records = import_local_temp_files(TEMP_DIR)
            if czce_temp_records:
                saved = save_futures_daily_bars(czce_temp_records)
                total_written += saved
                print(f"✅ [郑商所历史底座] 已将 temp/ 中 {saved} 条 SA/FG 01·05·09 日行情写入 SQLite。")
                complete_by_var, non_trading = get_db_daily_bar_coverage()

        if force or existing_dce_days < 700:
            print("📂 [大商所历史底座] 检测到 temp/ 目录，正在扫描并导入大商所官方历史包...")
            dce_temp_records = import_dce_temp_files(TEMP_DIR)
            if dce_temp_records:
                saved_dce = save_futures_daily_bars(dce_temp_records)
                total_written += saved_dce
                print(f"✅ [大商所历史底座] 已将 temp/ 中 {saved_dce} 条 JM/J 01·05·09 日行情写入 SQLite。")

    # 2. 郑商所 SA/FG 官方按日增量同步
    dates_to_fetch = build_incremental_date_list(
        complete_by_var=complete_by_var,
        non_trading=non_trading,
        force=force,
        past_days=past_days,
        target_dates=target_dates,
    )

    today_str = get_beijing_now().strftime("%Y-%m-%d")
    if not dates_to_fetch:
        latest_d = max(complete_by_var["SA"] & complete_by_var["FG"]) if (complete_by_var["SA"] & complete_by_var["FG"]) else "无"
        print(f"⏩ 纯碱(SA 01·05·09)/玻璃(FG 01·03·05·07·09·11) 合约日行情均已完整同步 (共 {len(complete_by_var['SA'] & complete_by_var['FG'])} 个交易日，最新: {latest_d})。")
    else:
        print(f"🌐 [郑商所增量同步] 待从郑商所拉取 {len(dates_to_fetch)} 个交易日 ({dates_to_fetch[0]} ~ {dates_to_fetch[-1]})...")
        fetched_records: List[Dict[str, Any]] = []
        confirmed_holidays: List[str] = []
        failed_dates: List[str] = []
        existing_czce_keys = set() if force else get_existing_czce_bar_keys()

        is_bulk = len(dates_to_fetch) > 20
        max_workers = min(6, len(dates_to_fetch)) if is_bulk else min(3, max(1, len(dates_to_fetch)))
        req_delay = 0.04 if is_bulk else 0.12

        http_session = requests.Session()
        adapter = HTTPAdapter(pool_connections=max_workers + 4, pool_maxsize=max_workers + 4)
        http_session.mount("http://", adapter)
        http_session.mount("https://", adapter)

        def _fetch_worker(d_str: str) -> Tuple[str, Optional[str], int]:
            time.sleep(req_delay)
            return fetch_czce_daily_file(d_str, session=http_session)

        done_cnt = 0
        try:
            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                futures = {executor.submit(_fetch_worker, d): d for d in dates_to_fetch}
                for fut in as_completed(futures):
                    d_str, txt, status = fut.result()
                    done_cnt += 1
                    if status == 200 and txt:
                        recs, has_market = _parse_daily_txt_content(d_str, txt)
                        if recs:
                            # 非强制模式下跳过库中已存在的官包记录，仅增量写入缺失合约（如补录 FG 03/07/11）
                            for rec in recs:
                                if force or (rec["trade_date"], rec["contract_std"]) not in existing_czce_keys:
                                    fetched_records.append(rec)
                        elif not has_market and d_str < today_str:
                            confirmed_holidays.append(d_str)
                    elif status == 404:
                        if d_str < today_str:
                            confirmed_holidays.append(d_str)
                    else:
                        failed_dates.append(f"{d_str}(HTTP {status})")

                    if done_cnt % 60 == 0 or done_cnt == len(dates_to_fetch):
                        print(f"  -> 抓取进度: {done_cnt}/{len(dates_to_fetch)} (累计新增提取 {len(fetched_records)} 条记录)")
        finally:
            http_session.close()

        if fetched_records:
            saved_inc = save_futures_daily_bars(fetched_records)
            total_written += saved_inc
            print(f"✅ [郑商所增量同步] 成功写入 {saved_inc} 条 SA/FG 日行情记录至 SQLite。")
        if confirmed_holidays:
            mark_non_trading_dates(confirmed_holidays)
            print(f"🗓️ 已记录 {len(confirmed_holidays)} 个历史非交易日跳过后续重复请求。")
        if failed_dates:
            print(f"⚠️ 以下日期拉取未成功（下次调度将自动重试）: {failed_dates[:8]}")

    # 3. 大商所 JM/J 自动增量同步
    total_written += sync_dce_incremental_bars(force=force, past_days=past_days, target_dates=target_dates)

    # 4. 仅在有新增日行情写入或前端发布文件缺失时物化导出，避免无变化空提交
    if total_written > 0 or force or not os.path.exists(JSON_OUTPUT_PATH) or not os.path.exists(JS_OUTPUT_PATH):
        export_futures_spreads_to_frontend(JSON_OUTPUT_PATH, JS_OUTPUT_PATH, varieties=TARGET_VARIETIES)
        print(f"📊 [SQLite 聚合发布] 已生成: {JSON_OUTPUT_PATH} ({os.path.getsize(JSON_OUTPUT_PATH) // 1024} KB)")
        print(f"🚀 [SQLite 离线垫片] 已生成: {JS_OUTPUT_PATH} ({os.path.getsize(JS_OUTPUT_PATH) // 1024} KB)")
    else:
        print("⏩ 本次无新增跨期日行情记录，跳过重写前端发布文件（避免无意义时间戳提交）。")


def verify_czce_spread_data() -> bool:
    """全面质量审计：核验 郑商所(FG/SA) + 大商所(JM/J) 各年份交易日覆盖、01/05/09 完整性、无异常 0 价与最新价差"""
    print("=" * 76)
    print("🩺 正在对 SQLite 跨期合约日行情 (CZCE: FG/SA + DCE: JM/J) 进行质量体检...")
    print("=" * 76)

    from db_manager import init_db, get_db_connection
    init_db()
    conn = get_db_connection()
    cur = conn.cursor()

    cur.execute("""
        SELECT exchange, variety, SUBSTR(trade_date, 1, 4) as yr,
               COUNT(DISTINCT trade_date) as days,
               COUNT(*) as rows,
               MIN(trade_date) as min_d,
               MAX(trade_date) as max_d
        FROM futures_daily_bars
        WHERE variety IN ('FG', 'SA', 'JM', 'J')
        GROUP BY exchange, variety, yr
        ORDER BY exchange ASC, variety ASC, yr ASC;
    """)
    stats = cur.fetchall()
    if not stats:
        print("❌ futures_daily_bars 表中暂无数据！")
        conn.close()
        return False

    for s in stats:
        print(f"  📌 [{s['exchange']:4s}] {s['variety']:2s} | {s['yr']}年: {s['days']:3d} 交易日, {s['rows']:3d} 条记录 ({s['min_d']} ~ {s['max_d']})")

    issues: List[str] = []
    soft_warnings: List[str] = []
    today_bj_str = get_beijing_now().strftime("%Y-%m-%d")

    # 1. 检查 CZCE 每日合约完整性：SA 必须 3 合约 (01/05/09)，FG 必须 6 合约 (01/03/05/07/09/11)
    cur.execute("""
        SELECT variety, trade_date, COUNT(DISTINCT delivery_month) as m_cnt
        FROM futures_daily_bars
        WHERE (variety = 'SA' AND delivery_month IN ('01', '05', '09'))
           OR (variety = 'FG' AND delivery_month IN ('01', '03', '05', '07', '09', '11'))
        GROUP BY variety, trade_date
        HAVING (variety = 'SA' AND m_cnt != 3) OR (variety = 'FG' AND m_cnt != 6);
    """)
    incomplete_czce = cur.fetchall()
    hist_inc_czce = [dict(r) for r in incomplete_czce if r["trade_date"] < today_bj_str]
    today_inc_czce = [dict(r) for r in incomplete_czce if r["trade_date"] >= today_bj_str]
    if hist_inc_czce:
        issues.append(f"郑商所历史存在不完整日 (SA需3月/FG需6月) {len(hist_inc_czce)} 条: {hist_inc_czce[:5]}")
    if today_inc_czce:
        soft_warnings.append(f"郑商所今日 ({today_bj_str}) 尚在陆续披露中，下次定时任务将自动补齐: {today_inc_czce}")

    # 2. 检查 DCE 官方归档日必须严格完整 3 个合约（新浪增量日允许低流动性无成交合约自然缺省）
    cur.execute("""
        SELECT variety, trade_date, COUNT(DISTINCT delivery_month) as m_cnt
        FROM futures_daily_bars
        WHERE variety IN ('JM', 'J') AND data_source LIKE 'dce_%'
        GROUP BY variety, trade_date
        HAVING m_cnt != 3;
    """)
    incomplete_dce = cur.fetchall()
    if incomplete_dce:
        issues.append(f"大商所官包存在非 3 合约完整日 {len(incomplete_dce)} 条: {[dict(r) for r in incomplete_dce[:5]]}")

    # 3. 检查全表是否残留 <= 0.00 脏价格
    cur.execute("""
        SELECT COUNT(*) as cnt
        FROM futures_daily_bars
        WHERE open <= 0 OR high <= 0 OR low <= 0 OR close <= 0 OR settle <= 0;
    """)
    zero_p = cur.fetchone()["cnt"]
    if zero_p > 0:
        issues.append(f"存在 {zero_p} 条未清洗的 <= 0.00 脏价格记录")

    # 4. 检查各交易所内部品种交易日期对齐情况（当日盘后分批出数造成的临时 1 天未对齐降级为软告警）
    for exch_name, pair_vars in (("郑商所 SA/FG", ("SA", "FG")), ("大商所 JM/J", ("JM", "J"))):
        cur.execute("""
            SELECT trade_date, COUNT(DISTINCT variety) as v_cnt
            FROM futures_daily_bars
            WHERE variety IN (?, ?)
            GROUP BY trade_date
            HAVING v_cnt < 2;
        """, pair_vars)
        unaligned = [r["trade_date"] for r in cur.fetchall()]
        hist_unaligned = [d for d in unaligned if d < today_bj_str]
        today_unaligned = [d for d in unaligned if d >= today_bj_str]
        if hist_unaligned:
            issues.append(f"{exch_name} 历史日期未对齐 {len(hist_unaligned)} 天: {hist_unaligned[:5]}")
        if today_unaligned:
            soft_warnings.append(f"{exch_name} 今日 ({today_bj_str}) 品种出数时间差暂未对齐（下次调度将自动补齐）: {today_unaligned}")

    # 5. 打印最新交易日 4 大品种收盘价及价差
    print("\n🎯 各品种最新交易日 01·05·09 收盘价与月间价差:")
    for var in TARGET_VARIETIES:
        cur.execute("SELECT MAX(trade_date) as max_d FROM futures_daily_bars WHERE variety = ?;", (var,))
        row_d = cur.fetchone()
        latest_d = row_d["max_d"] if row_d else None
        if not latest_d:
            issues.append(f"品种 {var} 暂无任何日行情记录")
            continue
        cur.execute("""
            SELECT delivery_month, contract_std, open, high, low, close, settle
            FROM futures_daily_bars
            WHERE trade_date = ? AND variety = ?
            ORDER BY delivery_month ASC;
        """, (latest_d, var))
        m_map = {r["delivery_month"]: dict(r) for r in cur.fetchall()}
        c01, c05, c09 = m_map.get("01"), m_map.get("05"), m_map.get("09")
        p01 = c01["close"] if c01 else None
        p05 = c05["close"] if c05 else None
        p09 = c09["close"] if c09 else None
        s15 = round(p01 - p05, 2) if (p01 is not None and p05 is not None) else None
        s59 = round(p05 - p09, 2) if (p05 is not None and p09 is not None) else None
        s91 = round(p09 - p01, 2) if (p09 is not None and p01 is not None) else None
        if var == "FG":
            c03, c07, c11 = m_map.get("03"), m_map.get("07"), m_map.get("11")
            p03 = c03["close"] if c03 else None
            p07 = c07["close"] if c07 else None
            p11 = c11["close"] if c11 else None
            s13 = round(p01 - p03, 2) if (p01 is not None and p03 is not None) else None
            s35 = round(p03 - p05, 2) if (p03 is not None and p05 is not None) else None
            s57 = round(p05 - p07, 2) if (p05 is not None and p07 is not None) else None
            s79 = round(p07 - p09, 2) if (p07 is not None and p09 is not None) else None
            s911 = round(p09 - p11, 2) if (p09 is not None and p11 is not None) else None
            s111 = round(p11 - p01, 2) if (p11 is not None and p01 is not None) else None
            print(
                f"  - {var:2s} [{latest_d}]: "
                f"{c01['contract_std'] if c01 else '--'}={p01}, "
                f"{c03['contract_std'] if c03 else '--'}={p03}, "
                f"{c05['contract_std'] if c05 else '--'}={p05}, "
                f"{c07['contract_std'] if c07 else '--'}={p07}, "
                f"{c09['contract_std'] if c09 else '--'}={p09}, "
                f"{c11['contract_std'] if c11 else '--'}={p11}"
            )
            print(
                f"      主力价差: 01-05={s15}, 05-09={s59}, 09-01={s91} | "
                f"非主力价差: 03-05={s35}, 05-07={s57}, 07-09={s79}, 09-11={s911}, 11-01={s111}, 01-03={s13}"
            )
        else:
            print(
                f"  - {var:2s} [{latest_d}]: "
                f"{c01['contract_std'] if c01 else '--'}={p01}, "
                f"{c05['contract_std'] if c05 else '--'}={p05}, "
                f"{c09['contract_std'] if c09 else '--'}={p09} "
                f"| 收盘价差: 01-05={s15}, 05-09={s59}, 09-01={s91}"
            )

    conn.close()

    if soft_warnings:
        print("\n⏳ 当日盘后临时提示（不阻断流水线，下次调度将自动补全）:")
        for sw in soft_warnings:
            print(f"  - {sw}")

    if issues:
        print("\n⚠️ 体检发现以下历史/数据异常:")
        for iss in issues:
            print(f"  - {iss}")
        print("=" * 76)
        return False

    print("\n✅ 全部 4 大品种 (FG/SA/JM/J) 01·05·09 日行情数据校验通过，完整且无脏价！")
    print("=" * 76)
    return True


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="郑商所(SA/FG)+大商所(JM/J) 01·05·09 合约历史导入与自动增量同步引擎")
    parser.add_argument("--force", action="store_true", default=False, help="强制重新导入 temp 并刷新近期数据")
    parser.add_argument("--past-days", type=int, default=None, help="增量同步最近 N 个交易日")
    parser.add_argument("--date", "--dates", dest="dates", nargs="*", default=None, help="指定同步的交易日 (YYYY-MM-DD)")
    parser.add_argument("--skip-temp", action="store_true", default=False, help="跳过扫描 temp/ 历史包")
    parser.add_argument("--verify", action="store_true", help="执行数据质量全面体检")
    args = parser.parse_args()

    parsed_dates: List[str] = []
    if args.dates:
        for item in args.dates:
            parsed_dates.extend(re.findall(r"\d{4}-\d{2}-\d{2}", item))

    if args.verify:
        ok = verify_czce_spread_data()
        sys.exit(0 if ok else 1)
    else:
        sync_czce_spread_bars(
            force=args.force,
            past_days=args.past_days,
            target_dates=parsed_dates or None,
            skip_temp=args.skip_temp,
        )
        ok = verify_czce_spread_data()
        sys.exit(0 if ok else 1)
