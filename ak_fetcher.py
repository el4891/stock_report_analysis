# -*- coding: utf-8 -*-
"""akshare 数据下载统一封装。

覆盖 4 类数据：
  1. 股票列表（沪深京交易所官网接口）
  2. 当日行情（新浪）
  3. ETF 历史行情（东财，中文列）
  4. 财务报表（东财 F10，经 ak_field_map 转中文万元 T 型）
"""
import os
import time
import warnings
from io import BytesIO

import pandas as pd
import requests
import akshare as ak

import ak_field_map


def symbol_prefix(code):
    """6 -> SH，0/3 -> SZ，其余(4/8/9) -> BJ。"""
    code = str(code).zfill(6)
    if code.startswith('6'):
        return 'SH'
    if code.startswith(('0', '3')):
        return 'SZ'
    return 'BJ'


def read_config_codes(path=None):
    """读取白名单配置 config.ini（一行一个股票代码）。

    文件存在且含有效代码时返回 6 位代码字符串列表，否则返回 None（全市场模式）。
    支持 '000002'、'sz000002'、'000002.SZ' 等写法；# 或 ; 开头为注释。
    """
    if path is None:
        path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'config.ini')
    if not os.path.exists(path):
        return None

    codes = []
    with open(path, encoding='utf-8') as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith('#') or line.startswith(';'):
                continue
            token = line.split()[0].split('.')[0].strip()
            if token[:2].lower() in ('sh', 'sz', 'bj'):
                token = token[2:]
            if token.isdigit():
                codes.append(token.zfill(6))
    return codes if codes else None


def _date_int(s):
    """日期列 -> int 型 YYYYMMDD（缺失为 0）。"""
    t = pd.to_datetime(s, errors='coerce')
    return (t.dt.year * 10000 + t.dt.month * 100 + t.dt.day).fillna(0).astype(int)


def _fetch_szse_list():
    """深交所 A 股列表。

    akshare 的 stock_info_sz_name_code 内置 timeout=15 秒，但深交所该接口
    实际响应常需 75~100 秒，必然超时；故此处自定义长超时 + 重试。
    """
    url = "https://www.szse.cn/api/report/ShowReport"
    params = {
        "SHOWTYPE": "xlsx",
        "CATALOGID": "1110",
        "TABKEY": "tab1",
        "random": "0.6935816432433362",
    }
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                      "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
        "Referer": "https://www.szse.cn/market/product/stock/list/index.html",
    }
    last = None
    for _ in range(3):
        try:
            r = requests.get(url, params=params, headers=headers, timeout=180)
            with warnings.catch_warnings():
                warnings.simplefilter("always")
                df = pd.read_excel(BytesIO(r.content))
            if len(df) > 10:
                return df
            last = RuntimeError("深交所返回数据为空")
        except Exception as e:
            last = e
        time.sleep(3)
    raise last


def get_stock_list():
    """沪深京 A 股列表。

    返回 DataFrame[code, name, 上市日期, 总股本(亿股), 流通股本(亿股), 行业, 地区(空)]。
    上交所接口无股本/行业字段，相应位置为 NaN（后续从财报补齐总股本）。
    """
    frames = []

    # 深交所（自定义长超时请求，akshare 内置 15 秒超时不够）
    sz = _fetch_szse_list()
    sz['A股代码'] = (
        sz['A股代码'].astype(str).str.split('.', expand=True).iloc[:, 0]
        .str.zfill(6).str.replace('000nan', '')
    )
    sz = sz[['板块', 'A股代码', 'A股简称', 'A股上市日期', 'A股总股本', 'A股流通股本', '所属行业']]
    sz = sz.rename(columns={
        'A股代码': 'code', 'A股简称': 'name', 'A股上市日期': '上市日期',
        'A股总股本': '总股本', 'A股流通股本': '流通股本', '所属行业': '行业',
    })
    sz['code'] = sz['code'].astype(str).str.zfill(6)
    sz['上市日期'] = _date_int(sz['上市日期'])
    sz['总股本'] = sz['总股本'].astype(str).str.replace(',', '', regex=False).apply(pd.to_numeric, errors='coerce') / 1e8
    sz['流通股本'] = sz['流通股本'].astype(str).str.replace(',', '', regex=False).apply(pd.to_numeric, errors='coerce') / 1e8
    frames.append(sz[['code', 'name', '上市日期', '总股本', '流通股本', '行业']])

    # 上交所（主板 + 科创板；无总股本/流通股本/行业）
    for sym in ('主板A股', '科创板'):
        sh = ak.stock_info_sh_name_code(symbol=sym)
        sh = sh.rename(columns={'证券代码': 'code', '证券简称': 'name', '上市日期': '上市日期'})
        sh['code'] = sh['code'].astype(str).str.zfill(6)
        sh['上市日期'] = _date_int(sh['上市日期'])
        frames.append(sh[['code', 'name', '上市日期']])

    # 北交所
    bj = ak.stock_info_bj_name_code()
    bj = bj.rename(columns={
        '证券代码': 'code', '证券简称': 'name', '上市日期': '上市日期',
        '总股本': '总股本', '流通股本': '流通股本', '所属行业': '行业',
    })
    bj['code'] = bj['code'].astype(str).str.zfill(6)
    bj['上市日期'] = _date_int(bj['上市日期'])
    bj['总股本'] = pd.to_numeric(bj['总股本'], errors='coerce') / 1e8
    bj['流通股本'] = pd.to_numeric(bj['流通股本'], errors='coerce') / 1e8
    frames.append(bj[['code', 'name', '上市日期', '总股本', '流通股本', '行业']])

    result = pd.concat(frames, ignore_index=True)
    result = result.reindex(columns=['code', 'name', '上市日期', '总股本', '流通股本', '行业'])
    result['地区'] = ''  # 地区字段置空
    return result


def get_today_price():
    """当日全市场行情。返回 DataFrame[code, trade]（code 为 6 位数字字符串）。"""
    df = ak.stock_zh_a_spot()
    df = df.rename(columns={'代码': 'code', '名称': 'name', '最新价': 'trade'})
    df['code'] = df['code'].astype(str).str[-6:]
    return df[['code', 'trade']]


def get_stock_name_map():
    """{6 位代码: 名称}，来自新浪行情；失败返回空 dict。"""
    try:
        df = ak.stock_zh_a_spot()
        df = df.rename(columns={'代码': 'code', '名称': 'name'})
        df['code'] = df['code'].astype(str).str[-6:]
        return dict(zip(df['code'], df['name']))
    except Exception:
        return {}


def get_etf_hist(code, period='daily'):
    """ETF 历史行情（中文列）。period: daily / weekly / monthly。"""
    return ak.fund_etf_hist_em(symbol=str(code), period=period, adjust='')


def fetch_finance_reports(code):
    """下载三张财报并转换为中文 T 型（万元）。返回 dict{balance, income, cash_flow}。"""
    symbol = symbol_prefix(code) + str(code).zfill(6)
    return {
        'balance': ak_field_map.to_cn_balance(ak.stock_balance_sheet_by_report_em(symbol=symbol)),
        'income': ak_field_map.to_cn_income(ak.stock_profit_sheet_by_report_em(symbol=symbol)),
        'cash_flow': ak_field_map.to_cn_cashflow(ak.stock_cash_flow_sheet_by_report_em(symbol=symbol)),
    }


def download_finance_reports(code, folder, balance_dir='balance', income_dir='income', cashflow_dir='cash_flow'):
    """下载三张财报并落盘（存在且为最新字段版本则跳过）。返回是否全部就绪。"""
    code = str(code).zfill(6)
    paths = {
        'balance': os.path.join(folder, balance_dir, code + '.csv'),
        'income': os.path.join(folder, income_dir, code + '.csv'),
        'cash_flow': os.path.join(folder, cashflow_dir, code + '.csv'),
    }
    if all(os.path.exists(p) for p in paths.values()):
        # 旧版缓存不含新增字段（资本公积/未分配利润）时重新下载
        try:
            if '资本公积(万元)' in pd.read_csv(paths['balance'], encoding='gbk', index_col=0).index:
                return True
        except Exception:
            pass
    try:
        sheets = fetch_finance_reports(code)
        for key, df in sheets.items():
            if df is not None and not df.empty:
                os.makedirs(os.path.dirname(paths[key]), exist_ok=True)
                df.to_csv(paths[key], encoding='gbk')
    except Exception:
        return False
    return all(os.path.exists(p) for p in paths.values())
