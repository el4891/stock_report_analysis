import os
import configparser

from datetime import datetime
import pandas as pd
import ak_fetcher
from stock_analysis.stock_sum import stock_sum

out_folder = os.path.dirname(os.path.abspath(__file__)) + '/out'
stock_report_dir = os.path.dirname(os.path.abspath(__file__)) + '/finance'

s_sum = None

calcu_end_year = 2016  # 计算平均利润的截止年,包括该年
month_day = '-12-31'
max_pe = 20

DEBUG = True

today = str(datetime.now())[:10]

# 加载配置文件，集中管理过滤/运行参数（年份、报告期、最大市盈率及过滤阈值）
config_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'evan_analysis.ini')
CONFIG = configparser.ConfigParser()
CONFIG.read(config_path, encoding='utf-8')
if not CONFIG.sections():
    raise SystemExit('错误：无法读取配置文件 %s，请确认文件存在' % config_path)


def filter_stock_by_cwbb(year):
    # 从配置文件读取财务报表过滤阈值
    profit_asset_ratio_min = CONFIG.getfloat('filter', 'profit_asset_ratio_min')
    non_main_asset_ratio_max = CONFIG.getfloat('filter', 'non_main_asset_ratio_max')
    receivable_ratio_max = CONFIG.getfloat('filter', 'receivable_ratio_max')
    interest_debt_ratio_max = CONFIG.getfloat('filter', 'interest_debt_ratio_max')
    other_receivable_profit_ratio_max = CONFIG.getfloat('filter', 'other_receivable_profit_ratio_max')
    other_payable_profit_ratio_max = CONFIG.getfloat('filter', 'other_payable_profit_ratio_max')
    impairment_profit_ratio_max = CONFIG.getfloat('filter', 'impairment_profit_ratio_max')
    cash_interest_debt_ratio_min = CONFIG.getfloat('filter', 'cash_interest_debt_ratio_min')
    non_operating_income_ratio_max = CONFIG.getfloat('filter', 'non_operating_income_ratio_max')
    non_operating_expense_ratio_max = CONFIG.getfloat('filter', 'non_operating_expense_ratio_max')
    gross_margin_min = CONFIG.getfloat('filter', 'gross_margin_min')
    expense_profit_ratio_max = CONFIG.getfloat('filter', 'expense_profit_ratio_max')
    operating_cash_flow_min = CONFIG.getfloat('filter', 'operating_cash_flow_min')
    operating_invest_cash_ratio_min = CONFIG.getfloat('filter', 'operating_invest_cash_ratio_min')
    cash_increase_profit_min = CONFIG.getfloat('filter', 'cash_increase_profit_min')
    net_profit_min = CONFIG.getfloat('filter', 'net_profit_min')
    profit_growth_min = CONFIG.getfloat('filter', 'profit_growth_min')
    cash_flow_profit_ratio_min = CONFIG.getfloat('filter', 'cash_flow_profit_ratio_min')
    profit_yoy_min = CONFIG.getfloat('filter', 'profit_yoy_min')

    gplb = s_sum.get_summary_report_data()

    # 依次记录各过滤条件（名称、保留条件掩码），用于输出被排除股票
    filters = []

    for i in range(year - 2, year + 1):
        filters.append(('利润总额占生产资产比例%s大于%g' % (i, profit_asset_ratio_min), gplb['利润总额(万元)' + str(i)] / gplb['生产资产(万元)' + str(i)] > profit_asset_ratio_min))
        filters.append(('非主业资产占总资产比例%s小于%g' % (i, non_main_asset_ratio_max), gplb['非主业资产(万元)' + str(i)] / gplb['资产总计(万元)' + str(i)] < non_main_asset_ratio_max))
        filters.append(('应收款占总资产比例%s小于%g' % (i, receivable_ratio_max), gplb['应收款(万元)' + str(i)] / gplb['资产总计(万元)' + str(i)] < receivable_ratio_max))
        filters.append(('有息负债占总资产比例%s小于%g' % (i, interest_debt_ratio_max), gplb['有息负债(万元)' + str(i)] / gplb['资产总计(万元)' + str(i)] < interest_debt_ratio_max))
        filters.append(('其他应收款占平均利润比例%s小于%g' % (i, other_receivable_profit_ratio_max), gplb['其他应收款(万元)' + str(i)] / gplb['平均利润(万元)'] < other_receivable_profit_ratio_max))
        filters.append(('其他应付款占平均利润比例%s小于%g' % (i, other_payable_profit_ratio_max), gplb['其他应付款(万元)' + str(i)] / gplb['平均利润(万元)'] < other_payable_profit_ratio_max))
        filters.append(('资产减值损失占平均利润比例%s小于%g' % (i, impairment_profit_ratio_max), abs(gplb['资产减值损失(万元)' + str(i)]) / gplb['平均利润(万元)'] < impairment_profit_ratio_max))

        filters.append(('货币资金占有息负债比例%s大于%g' % (i, cash_interest_debt_ratio_min), gplb['货币资金(万元)' + str(i)] / gplb['有息负债(万元)' + str(i)] > cash_interest_debt_ratio_min))

        filters.append(('营业外收入占营业总收入比例%s小于%g' % (i, non_operating_income_ratio_max), abs(gplb['营业外收入(万元)' + str(i)]) / abs(gplb['营业总收入(万元)' + str(i)]) < non_operating_income_ratio_max))
        filters.append(('营业外支出占营业总成本比例%s小于%g' % (i, non_operating_expense_ratio_max), abs(gplb['营业外支出(万元)' + str(i)]) / abs(gplb['营业总成本(万元)' + str(i)]) < non_operating_expense_ratio_max))
        filters.append(('毛利率%s大于%g' % (i, gross_margin_min), gplb['毛利率(%)' + str(i)] > gross_margin_min))

        filters.append(('费用总和占营业利润比例%s小于%g' % (i, expense_profit_ratio_max), gplb['费用总和(万元)' + str(i)] / (gplb['营业总收入(万元)' + str(i)] - gplb['营业总成本(万元)' + str(i)]) < expense_profit_ratio_max))

        filters.append(('经营活动现金流量净额%s大于%g' % (i, operating_cash_flow_min), gplb['经营活动产生的现金流量净额(万元)' + str(i)] > operating_cash_flow_min))
        filters.append(('经营现金流占投资现金流比例%s大于%g' % (i, operating_invest_cash_ratio_min), gplb['经营活动产生的现金流量净额(万元)' + str(i)] / abs(gplb['投资活动产生的现金流量净额(万元)' + str(i)]) > operating_invest_cash_ratio_min))
        filters.append(('现金净增加额加净利润%s大于%g' % (i, cash_increase_profit_min), gplb['现金及现金等价物的净增加额(万元)' + str(i)] + gplb['净利润(万元)' + str(i)] > cash_increase_profit_min))
        filters.append(('净利润%s大于%g' % (i, net_profit_min), gplb['净利润(万元)' + str(i)] > net_profit_min))
        filters.append(('净利润增长率%s大于%g' % (i, profit_growth_min), gplb['净利润增长率(%)' + str(i)] > profit_growth_min))

    # 近三年经营现金流与净利润之比（原在循环内重复计算，与年份无关，移出后等价且仅记录一次）
    filters.append(('近三年经营现金流与净利润之比大于%g' % cash_flow_profit_ratio_min, (gplb['经营活动产生的现金流量净额(万元)' + str(year)]
                     + gplb['经营活动产生的现金流量净额(万元)' + str(year - 1)]
                     + gplb['经营活动产生的现金流量净额(万元)' + str(year - 2)])
                    / (gplb['净利润(万元)' + str(year)] + gplb['净利润(万元)' + str(year - 1)] + gplb['净利润(万元)' + str(year - 2)]) > cash_flow_profit_ratio_min))

    filters.append(('利润同比大于%g' % profit_yoy_min, gplb['利润同比(%)'] > profit_yoy_min))

    # 记录被排除的股票及对应的过滤项目
    excluded_records = []
    for rule_name, keep in filters:
        for code, name in gplb.loc[~keep, '名字'].items():
            excluded_records.append({'股票代码': code, '股票名字': name, '被排除的项目': rule_name})
    excluded_df = pd.DataFrame(excluded_records)
    if not excluded_df.empty:
        excluded_df.to_csv(os.path.join(out_folder, '%s%s被排除股票%s.csv' % (calcu_end_year, month_day, today)), index=False, encoding='utf-8')

    # 依次应用所有过滤条件（取各条件交集的股票）
    keep_all = pd.Series(True, index=gplb.index)
    for _, keep in filters:
        keep_all = keep_all & keep
    gplb = gplb[keep_all]

    file = os.path.join(out_folder, '%s%s财务报表筛选后的公司%s.csv' % (calcu_end_year, month_day, today))
    gplb.to_csv(file, encoding='utf-8')

def filter_stock_by_average_pe(src_path, min, max):
    gplb = pd.read_csv(src_path, index_col=0, encoding='utf-8')

    # 获取当前股票价格
    price_path = os.path.join(out_folder, '股票价格%s.csv' % (today))
    if not os.path.exists(price_path):
        ak_fetcher.get_today_price().set_index('code').to_csv(price_path, encoding="utf-8")

    current_price = pd.read_csv(price_path, encoding="utf-8", index_col=0)
    current_price = current_price[['trade']]
    current_price.columns = ['价格']
    gplb = gplb[
        ['名字', '行业', '地区', '流通股本', '总股本', '总资产(万)', '市净率', '每股净资', '利润同比(%)', '毛利率(%)', '净利润率(%)', '平均利润(万元)', '净利润(万元)' + str(calcu_end_year)]]

    data = pd.merge(gplb, current_price, left_index=True, right_index=True)

    # 市净率 = 价格 / 每股净资产
    data['市净率'] = data['价格'] / data['每股净资'].replace(0, float('nan'))
    # 因为这里的平均利润单位是万元，而总股本单位是亿，价格单位是元
    data['平均市盈率'] = data['总股本'] * data['价格'] * 10000 / data['平均利润(万元)']
    # 市盈率 = 当前市值 / 最新报告期净利润（等价于 当前价 / 每股收益；亏损记为空）
    data['市盈率'] = data['总股本'] * data['价格'] * 10000 / data['净利润(万元)' + str(calcu_end_year)].replace(0, float('nan'))
    data.loc[data['净利润(万元)' + str(calcu_end_year)] <= 1, '市盈率'] = float('nan')
    print('\n%s:' % today)
    print()
    print('%d个公司' % data.shape[0])
    print('3年市盈率中位数%.1f' % round(data['平均市盈率'].median(), 1))
    print('市净率中位数%.1f' % round(data['市净率'].median(), 1))
    half_year_pe_scale = CONFIG.getfloat('pe_filter', 'half_year_pe_scale')
    data = data[data['平均市盈率'] < (month_day == '-06-30' and max * half_year_pe_scale or max)]
    data = data[data['平均市盈率'] > min]
    data['平均市盈率'] = data['平均市盈率'].round(1)
    data['平均利润(万元)'] = data['平均利润(万元)'].round()
    data['市净率'] = data['市净率'].round(1)
    data['总股本'] = data['总股本'].round()
    data['流通股本'] = data['流通股本'].round()
    average_pe_file = \
        os.path.join(out_folder, '%s%s-3年平均市盈率在%s和%s之间的公司%s.xlsx' % (calcu_end_year, month_day, min, max, today))
    data.to_excel(average_pe_file)


if __name__ == '__main__':
    # 直接从配置文件读取运行参数（年份、报告期、最大市盈率）
    calcu_end_year = CONFIG.getint('runtime', 'default_year')
    choose = CONFIG.getint('runtime', 'default_report_period')
    max_pe = CONFIG.getint('runtime', 'default_max_pe')

    if choose == 2:
        month_day = '-06-30'
    elif choose == 3:
        month_day = '-09-30'

    s_sum = stock_sum(calcu_end_year, month_day, stock_report_dir, out_folder)

    filter_stock_by_cwbb(calcu_end_year)

    filter_stock_by_average_pe(
        os.path.join(out_folder, '%s%s财务报表筛选后的公司%s.csv' % (calcu_end_year, month_day, today))
        , CONFIG.getfloat('pe_filter', 'avg_pe_lower'), max_pe)  # 这个函数是根据平均pe过滤股票
