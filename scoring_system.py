#!/usr/bin/python3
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

# 加载配置文件，集中管理过滤/策略参数（默认值与运行时输入）
config_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'scoring_system.ini')
CONFIG = configparser.ConfigParser()
CONFIG.read(config_path, encoding='utf-8')
if not CONFIG.sections():
    raise SystemExit('错误：无法读取配置文件 %s，请确认文件存在' % config_path)


def pianyi_func(data, year):

    for i in range(year - 2, year + 1):
        data = data[data['经营活动产生的现金流量净额(万元)' + str(i)] > 10000]
        data = data[data['净利润(万元)' + str(i)] > 10000]

    data = data[data['应收款(万元)' + str(year)] / data['资产总计(万元)' + str(year)] < 0.4]
    data = data[data['货币资金(万元)' + str(year)] + (data['流动资产合计(万元)' + str(year)] - data['货币资金(万元)' + str(year)]) / 5 > data['负债合计(万元)' + str(year)]]

    data = data[data['净利润增长率(%)'+ str(year)] + data['净利润增长率(%)'+ str(year - 1)] + data['净利润增长率(%)'+ str(year - 2)] > 30]
    data = data[(data['经营活动产生的现金流量净额(万元)' + str(year)] + data['经营活动产生的现金流量净额(万元)' + str(year - 1)] + data['经营活动产生的现金流量净额(万元)' + str(year - 2)] + data['经营活动产生的现金流量净额(万元)' + str(year - 3)]) / (data['净利润(万元)' + str(year)] + data['净利润(万元)' + str(year - 1)] + data['净利润(万元)' + str(year - 2)] + data['净利润(万元)' + str(year - 3)]) > 1.2]
    data = data[data['毛利率(%)' + str(year)] + data['毛利率(%)' + str(year - 1)] + data['毛利率(%)' + str(year - 2)] + data['毛利率(%)' + str(year - 3)] > 40]

    data['平均市净率'] = data['价格'] / ((data['流动资产合计(万元)' + str(year)]  - data['负债合计(万元)' + str(year)]) / data['总股本'] / 10000)

    data['每股平均利润'] = data['每股平均利润'].round(3)

    data['阈值净利率'] = (data['净利润增长率(%)' + str(year)] * 1.4 + data['净利润增长率(%)' + str(year - 1)] * 1.2 + data[
        '净利润增长率(%)' + str(year - 2)]) / 13
    data['阈值净利率'] = data['阈值净利率'].round(1)

    data['阈值毛利率'] = (data['毛利率(%)' + str(year)] * 1.2 + data['毛利率(%)' + str(year - 1)] * 1.1 + data[
        '毛利率(%)' + str(year - 2)]) / 16
    data['阈值毛利率'] = data['阈值毛利率'].round(1)

    data['阈值市盈率'] = 5 + data['阈值净利率'] + data['阈值毛利率']
    data['阈值市盈率'] = data['阈值市盈率'].round(1)

    data = data[data['平均市盈率'] < 21]
    data = data[data['平均市净率'] < 3]

    data = data[['名字', '行业', '地区', '每股平均利润', '阈值市盈率', '价格', '平均市盈率', '平均市净率']]

    data.to_excel(os.path.join(out_folder, '%s便宜股票.xlsx' % (today)))

def operation_func(data, year):
    # 从配置文件读取操作策略倍数
    pe_20_multiplier = CONFIG.getfloat('operation', 'pe_20_multiplier')
    buy_6 = CONFIG.getfloat('operation', 'buy_6_multiplier')
    buy_4 = CONFIG.getfloat('operation', 'buy_4_multiplier')
    buy_3 = CONFIG.getfloat('operation', 'buy_3_multiplier')
    buy_2 = CONFIG.getfloat('operation', 'buy_2_multiplier')
    buy_1 = CONFIG.getfloat('operation', 'buy_1_multiplier')
    sell_1 = CONFIG.getfloat('operation', 'sell_1_multiplier')
    sell_2 = CONFIG.getfloat('operation', 'sell_2_multiplier')
    sell_3 = CONFIG.getfloat('operation', 'sell_3_multiplier')
    sell_4 = CONFIG.getfloat('operation', 'sell_4_multiplier')
    sell_6 = CONFIG.getfloat('operation', 'sell_6_multiplier')
    sell_8 = CONFIG.getfloat('operation', 'sell_8_multiplier')
    buyable_hold_multiplier = CONFIG.getfloat('operation', 'buyable_hold_multiplier')

    data['每股平均利润'] = data['每股平均利润'].round(3)

    data['阈值净利率'] = (data['净利润增长率(%)' + str(year)] * 1.4 + data['净利润增长率(%)' + str(year - 1)] * 1.2 + data['净利润增长率(%)' + str(year - 2)]) / 13
    data['阈值净利率'] = data['阈值净利率'].round(1)

    data['阈值毛利率'] = (data['毛利率(%)' + str(year)] * 1.2 + data['毛利率(%)' + str(year - 1)] * 1.1 + data['毛利率(%)' + str(year - 2)]) / 16
    data['阈值毛利率'] = data['阈值毛利率'].round(1)

    data['阈值市盈率'] = 5 + data['阈值净利率'] + data['阈值毛利率']
    data['阈值市盈率'] = data['阈值市盈率'].round(1)

    data['静观其变'] = data['阈值市盈率'] * data['每股平均利润']
    data['静观其变'] = data['静观其变'].round(1)
    
    data['买入六份'] = data['静观其变'] * buy_6
    data['买入六份'] = data['买入六份'].round(1)

    data['买入四份'] = data['静观其变'] * buy_4
    data['买入四份'] = data['买入四份'].round(1)

    data['买入三份'] = data['静观其变'] * buy_3
    data['买入三份'] = data['买入三份'].round(1)

    data['买入两份'] = data['静观其变'] * buy_2
    data['买入两份'] = data['买入两份'].round(1)

    data['买入一份'] = data['静观其变'] * buy_1
    data['买入一份'] = data['买入一份'].round(1)

    data['卖出一份'] = data['静观其变'] * sell_1
    data['卖出一份'] = data['卖出一份'].round(1)

    data['卖出两份'] = data['静观其变'] * sell_2
    data['卖出两份'] = data['卖出两份'].round(1)

    data['卖出三份'] = data['静观其变'] * sell_3
    data['卖出三份'] = data['卖出三份'].round(1)

    data['卖出四份'] = data['静观其变'] * sell_4
    data['卖出四份'] = data['卖出四份'].round(1)

    data['卖出六份'] = data['静观其变'] * sell_6
    data['卖出六份'] = data['卖出六份'].round(1)

    data['卖出八份'] = data['静观其变'] * sell_8
    data['卖出八份'] = data['卖出八份'].round(1)

    data['二十倍市盈率'] = data['每股平均利润'] * pe_20_multiplier
    data['二十倍市盈率'] = data['二十倍市盈率'].round(1)

    data = data[['名字', '行业', '地区', '每股平均利润', '阈值市盈率', '阈值净利率', '阈值毛利率', '价格', '二十倍市盈率',
                 '买入六份', '买入四份', '买入三份', '买入两份', '买入一份', '静观其变',
                 '卖出一份', '卖出两份', '卖出三份', '卖出四份', '卖出六份', '卖出八份']]

    data = data[data['价格'] < data['二十倍市盈率']]

    data.to_excel(os.path.join(out_folder, '%s操作策略.xlsx' % (today)))

    data = data[data['价格'] < data['静观其变'] * buyable_hold_multiplier]

    data.to_excel(os.path.join(out_folder, '%s可买入股票.xlsx' % (today)))

def filter_stock_by_cwbb(year):
    # 从配置文件读取财务报表过滤阈值
    cash_flow_min = CONFIG.getfloat('filter', 'cash_flow_min')
    net_profit_min = CONFIG.getfloat('filter', 'net_profit_min')
    cash_increase_min = CONFIG.getfloat('filter', 'cash_increase_min')
    receivable_ratio_max = CONFIG.getfloat('filter', 'receivable_ratio_max')
    debt_cover_discount = CONFIG.getfloat('filter', 'debt_cover_discount')
    debt_cover_ratio = CONFIG.getfloat('filter', 'debt_cover_ratio')
    profit_growth_sum_min = CONFIG.getfloat('filter', 'profit_growth_sum_min')
    cash_flow_profit_ratio_min = CONFIG.getfloat('filter', 'cash_flow_profit_ratio_min')
    gross_margin_sum_min = CONFIG.getfloat('filter', 'gross_margin_sum_min')
    avg_profit_margin_min = CONFIG.getfloat('filter', 'avg_profit_margin_min')
    avg_pe_min = CONFIG.getfloat('filter', 'avg_pe_min')
    avg_dividend_yield_min = CONFIG.getfloat('filter', 'avg_dividend_yield_min')

    gplb = s_sum.get_summary_report_data()

    # 获取当前股票价格
    price_path = os.path.join(out_folder, '股票价格%s.csv' % (today))
    if not os.path.exists(price_path):
        ak_fetcher.get_today_price().set_index('code').to_csv(price_path, encoding="utf-8")

    current_price = pd.read_csv(price_path, encoding="utf-8", index_col=0)
    current_price = current_price[['trade']]
    current_price.columns = ['价格']

    gplb = pd.merge(gplb, current_price, left_index=True, right_index=True)

    # 因为这里的平均利润单位是万元，而总股本单位是亿，价格单位是元
    gplb['平均市盈率'] = gplb['总股本'] * gplb['价格'] * 10000 / gplb['平均利润(万元)']
    gplb['平均股息率'] = gplb['总股本'] * gplb['价格'] * 10000 / gplb['平均股息(万元)']
    # 市盈率 = 当前市值 / 最新报告期净利润（等价于 当前价 / 每股收益；亏损记为空）
    gplb['市盈率'] = gplb['总股本'] * gplb['价格'] * 10000 / gplb['净利润(万元)' + str(year)].replace(0, float('nan'))
    gplb.loc[gplb['净利润(万元)' + str(year)] <= 1, '市盈率'] = float('nan')
    gplb['平均利润率'] = gplb['平均利润(万元)'] / (gplb['营业总成本(万元)' + str(year)] + gplb['营业总成本(万元)' + str(year - 1)] + gplb['营业总成本(万元)' + str(year - 2)] +gplb['营业总成本(万元)' + str(year - 3)]) * 4 * 100

    # 依次记录各过滤条件（名称、保留条件掩码），用于输出被排除股票
    filters = []
    filters.append(('平均市盈率大于%g' % avg_pe_min, gplb['平均市盈率'] > avg_pe_min))
    filters.append(('平均股息率大于%g' % avg_dividend_yield_min, gplb['平均股息率'] > avg_dividend_yield_min))

    #pianyi_func(gplb, year)

    for i in range(year - 2, year + 1):
        #gplb = gplb[gplb['利润总额(万元)' + str(i)] / gplb['生产资产(万元)' + str(i)] > 0.1]
        #gplb = gplb[gplb['非主业资产(万元)' + str(i)] / gplb['资产总计(万元)' + str(i)] < 0.2]
        #gplb = gplb[gplb['应收款(万元)' + str(i)] / gplb['资产总计(万元)' + str(i)] < 0.3]
        #gplb = gplb[gplb['有息负债(万元)' + str(i)] / gplb['资产总计(万元)' + str(i)] < 0.6]
        #gplb = gplb[gplb['其他应收款(万元)' + str(i)] / gplb['平均利润(万元)'] < 0.3]
        #gplb = gplb[gplb['其他应付款(万元)' + str(i)] / gplb['平均利润(万元)'] < 0.4]
        #gplb = gplb[abs(gplb['资产减值损失(万元)' + str(i)]) / gplb['平均利润(万元)'] < 0.3]

        #gplb = gplb[gplb['货币资金(万元)' + str(i)] / gplb['有息负债(万元)' + str(i)] > 1]
        #gplb = gplb[abs(gplb['营业外收入(万元)' + str(i)]) / abs(gplb['营业总收入(万元)' + str(i)]) < 0.4]
        #gplb = gplb[abs(gplb['营业外支出(万元)' + str(i)]) / abs(gplb['营业总成本(万元)' + str(i)]) < 0.4]

        #gplb = gplb[gplb['费用总和(万元)' + str(i)] / (gplb['营业总收入(万元)' + str(i)] - gplb['营业总成本(万元)' + str(i)]) < 1.1]
        filters.append(('经营活动产生的现金流量净额%s大于%g' % (i, cash_flow_min), gplb['经营活动产生的现金流量净额(万元)' + str(i)] > cash_flow_min))
        filters.append(('净利润%s大于%g' % (i, net_profit_min), gplb['净利润(万元)' + str(i)] > net_profit_min))

        #gplb = gplb[gplb['净利润增长率(%)'+ str(i)] > 0]
        #gplb = gplb[gplb['经营活动产生的现金流量净额(万元)' + str(i)] / abs(gplb['投资活动产生的现金流量净额(万元)' + str(i)]) > 0.4]

    filters.append(('近四年现金及现金等价物净增加额大于%g' % cash_increase_min, gplb['现金及现金等价物的净增加额(万元)' + str(year)] + gplb['现金及现金等价物的净增加额(万元)' + str(year - 1)]
                + gplb['现金及现金等价物的净增加额(万元)' + str(year - 2)] + gplb['现金及现金等价物的净增加额(万元)' + str(year - 3)] > cash_increase_min))

    filters.append(('应收款占总资产比例小于%g' % receivable_ratio_max, gplb['应收款(万元)' + str(year)] / gplb['资产总计(万元)' + str(year)] < receivable_ratio_max))
    filters.append(('偿债能力充足', gplb['货币资金(万元)' + str(year)] + (gplb['流动资产合计(万元)' + str(year)] - gplb['货币资金(万元)' + str(year)]) / debt_cover_discount > gplb['负债合计(万元)' + str(year)] * debt_cover_ratio))

    filters.append(('近三年净利润增长率之和大于%g' % profit_growth_sum_min, gplb['净利润增长率(%)'+ str(year)] + gplb['净利润增长率(%)'+ str(year - 1)] + gplb['净利润增长率(%)'+ str(year - 2)] > profit_growth_sum_min))
    filters.append(('近四年经营现金流与净利润之比大于%g' % cash_flow_profit_ratio_min, (gplb['经营活动产生的现金流量净额(万元)' + str(year)] + gplb['经营活动产生的现金流量净额(万元)' + str(year - 1)] + gplb['经营活动产生的现金流量净额(万元)' + str(year - 2)] + gplb['经营活动产生的现金流量净额(万元)' + str(year - 3)]) / (gplb['净利润(万元)' + str(year)] + gplb['净利润(万元)' + str(year - 1)] + gplb['净利润(万元)' + str(year - 2)] + gplb['净利润(万元)' + str(year - 3)]) > cash_flow_profit_ratio_min))
    filters.append(('近四年毛利率之和大于%g' % gross_margin_sum_min, gplb['毛利率(%)' + str(year)] + gplb['毛利率(%)' + str(year - 1)] + gplb['毛利率(%)' + str(year - 2)] + gplb['毛利率(%)' + str(year - 3)] > gross_margin_sum_min))
    filters.append(('平均利润率大于%g' % avg_profit_margin_min, gplb['平均利润率'] > avg_profit_margin_min))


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

    file = os.path.join(out_folder, '%s%s财务报表评分后的公司%s.csv' % (calcu_end_year, month_day, today))
    gplb.to_csv(file, encoding='utf-8')

    operation_func(gplb, year)


def filter_stock_by_average_pe(src_path, min, max):
    data = pd.read_csv(src_path, index_col=0, encoding='utf-8')

    # 市净率 = 价格 / 每股净资产
    if '每股净资' in data.columns:
        data['市净率'] = data['价格'] / data['每股净资'].replace(0, float('nan'))

    data = data[
        ['名字', '价格', '行业', '地区', '总股本', '总资产(万)', '市净率', '每股平均利润', '平均市盈率', '平均股息率', '平均利润率', '利润同比(%)', '毛利率(%)', '净利润率(%)', '平均利润(万元)', '净利润增长率(%)'+ str(calcu_end_year - 2), '净利润增长率(%)'+ str(calcu_end_year - 1), '净利润增长率(%)'+ str(calcu_end_year)]]

    print('\n%s:' % today)
    print()
    print('%d个公司' % data.shape[0])
    print('3年市盈率中位数%.1f' % round(data['平均市盈率'].median(), 1))
    print('市净率中位数%.1f' % round(data['市净率'].median(), 1))
    half_year_pe_scale = CONFIG.getfloat('pe_filter', 'half_year_pe_scale')
    data = data[data['平均市盈率'] < (month_day == '-06-30' and max * half_year_pe_scale or max)]
    data = data[data['平均市盈率'] > min]
    data['平均市盈率'] = data['平均市盈率'].round(1)
    data['平均利润(万元)'] = data['平均利润(万元)'].round(1)
    data['市净率'] = data['市净率'].round(1)

    for i in range(calcu_end_year - 2, calcu_end_year + 1):
        data['净利润增长率(%)' + str(i)] = data['净利润增长率(%)' + str(i)].round(1)

    average_pe_file = \
        os.path.join(out_folder, '%s%s-3年平均市盈率在%s和%s之间的公司评分%s.xlsx' % (calcu_end_year, month_day, min, max, today))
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
        os.path.join(out_folder, '%s%s财务报表评分后的公司%s.csv' % (calcu_end_year, month_day, today))
        , CONFIG.getfloat('pe_filter', 'avg_pe_lower'), max_pe)  # 这个函数是根据平均pe过滤股票
