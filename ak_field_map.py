# -*- coding: utf-8 -*-
"""东方财富财报 DataFrame -> 网易财经风格中文 CSV 的字段映射与单位转换。

东财接口返回英文列名、单位「元」的纵向表（每行一个报告期）；
本项目历史代码依赖中文列名「XX(万元)」、单位「万元」的 T 型表
（index=科目名，columns=报告期）。本模块完成：
  1. 英文列名 -> 中文列名
  2. 元 -> 万元（除以 10000；总股本 股 -> 亿股，除以 1e8）
  3. 纵向表 -> T 型表
"""
import pandas as pd

# 资产负债表：东财英文列 -> 中文列（万元）
BALANCE_MAP = {
    'MONETARYFUNDS': '货币资金(万元)',
    'SHORT_LOAN': '短期借款(万元)',
    'LONG_LOAN': '长期借款(万元)',
    'BOND_PAYABLE': '应付债券(万元)',
    'FIXED_ASSET': '固定资产(万元)',
    'CIP': '在建工程(万元)',
    'OTHER_RECE': '其他应收款(万元)',
    'OTHER_PAYABLE': '其他应付款(万元)',
    'NOTE_ACCOUNTS_RECE': '应收票据及应收账款(万元)',
    'TOTAL_ASSETS': '资产总计(万元)',
    'TOTAL_CURRENT_ASSETS': '流动资产合计(万元)',
    'TOTAL_CURRENT_LIAB': '流动负债合计(万元)',
    'TOTAL_LIABILITIES': '负债合计(万元)',
    'TOTAL_PARENT_EQUITY': '归属于母公司股东权益合计(万元)',
    'DIVIDEND_PAYABLE': '应付股利(万元)',
    'INVENTORY': '存货(万元)',
    'CAPITAL_RESERVE': '资本公积(万元)',
    'UNASSIGN_RPOFIT': '未分配利润(万元)',
    'FVTPL_FINASSET': '交易性金融资产(万元)',
    'CREDITOR_INVEST': '债权投资(万元)',
    'FVTOCI_FINASSET': '其他债权投资(万元)',
    'OTHER_EQUITY_TOOL': '其他权益工具投资(万元)',
    'OTHER_NONCURRENT_FINASSET': '其他非流动金融资产(万元)',
}

# 利润表：东财英文列 -> 中文列（万元）
INCOME_MAP = {
    'TOTAL_OPERATE_INCOME': '营业总收入(万元)',
    'TOTAL_OPERATE_COST': '营业总成本(万元)',
    'TOTAL_PROFIT': '利润总额(万元)',
    'NONBUSINESS_INCOME': '营业外收入(万元)',
    'NONBUSINESS_EXPENSE': '营业外支出(万元)',
    'NETPROFIT': '净利润(万元)',
    'SALE_EXPENSE': '销售费用(万元)',
    'MANAGE_EXPENSE': '管理费用(万元)',
    'FINANCE_EXPENSE': '财务费用(万元)',
    'RESEARCH_EXPENSE': '研发费用(万元)',
    'REINSURE_EXPENSE': '分保费用(万元)',
}

# 现金流量表：东财英文列 -> 中文列（万元）
CASHFLOW_MAP = {
    'SALES_SERVICES': '销售商品、提供劳务收到的现金(万元)',
    'NETCASH_OPERATE': '经营活动产生的现金流量净额(万元)',
    'NETCASH_INVEST': '投资活动产生的现金流量净额(万元)',
    'NETCASH_FINANCE': '筹资活动产生的现金流量净额(万元)',
    'CCE_ADD': '现金及现金等价物的净增加额(万元)',
    'ASSIGN_DIVIDEND_PORFIT': '分配股利、利润或偿付利息所支付的现金(万元)',
}


def _prep(df):
    """预处理：REPORT_DATE 转 'YYYY-MM-DD'，去重后 set_index。返回 (df, 报告期列表)。"""
    if df is None or df.empty:
        return None, []
    d = df.copy()
    d['REPORT_DATE'] = pd.to_datetime(d['REPORT_DATE'], errors='coerce').dt.strftime('%Y-%m-%d')
    d = d.dropna(subset=['REPORT_DATE']).drop_duplicates(subset=['REPORT_DATE'])
    d = d.set_index('REPORT_DATE')
    return d, list(d.index)


def _to_cn(df, field_map):
    """东财纵向表 -> 中文 T 型表（index=科目, columns=报告期, 值/10000）。"""
    d, _ = _prep(df)
    if d is None:
        return pd.DataFrame()
    rows = {}
    for src, dst in field_map.items():
        if src in d.columns:
            rows[dst] = pd.to_numeric(d[src], errors='coerce') / 10000.0
    return pd.DataFrame(rows).T


def _add_row(out, dates, name, series):
    """向 T 型表追加一行（按报告期对齐）。"""
    if out.empty:
        out = pd.DataFrame(index=[name], columns=dates)
    if name not in out.index:
        out.loc[name] = pd.Series(series, index=series.index).reindex(out.columns)
    return out


def to_cn_balance(df):
    out = _to_cn(df, BALANCE_MAP)
    d, _ = _prep(df)
    if d is None or 'SHARE_CAPITAL' not in d.columns:
        return out
    share = pd.to_numeric(d['SHARE_CAPITAL'], errors='coerce') / 1e8  # 股 -> 亿股
    out = _add_row(out, list(d.index), '总股本(亿股)', share)
    return out


def to_cn_income(df):
    out = _to_cn(df, INCOME_MAP)
    d, _ = _prep(df)
    if d is None:
        return out
    # 资产减值损失（新准则）= 资产减值损失 + 信用减值损失
    impairment = pd.Series(0.0, index=d.index)
    if 'ASSET_IMPAIRMENT_LOSS' in d.columns:
        impairment += pd.to_numeric(d['ASSET_IMPAIRMENT_LOSS'], errors='coerce').fillna(0)
    if 'CREDIT_IMPAIRMENT_LOSS' in d.columns:
        impairment += pd.to_numeric(d['CREDIT_IMPAIRMENT_LOSS'], errors='coerce').fillna(0)
    out = _add_row(out, list(d.index), '资产减值损失(万元)', impairment / 10000.0)
    return out


def to_cn_cashflow(df):
    return _to_cn(df, CASHFLOW_MAP)
