import os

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


def filter_stock_by_cwbb(year):
    gplb = s_sum.get_summary_report_data()

    # 依次记录各过滤条件（名称、保留条件掩码），用于输出被排除股票
    filters = []

    for i in range(year - 2, year + 1):
        filters.append(('利润总额占生产资产比例%s大于0.1' % i, gplb['利润总额(万元)' + str(i)] / gplb['生产资产(万元)' + str(i)] > 0.1))
        filters.append(('非主业资产占总资产比例%s小于0.1' % i, gplb['非主业资产(万元)' + str(i)] / gplb['资产总计(万元)' + str(i)] < 0.1))
        filters.append(('应收款占总资产比例%s小于0.3' % i, gplb['应收款(万元)' + str(i)] / gplb['资产总计(万元)' + str(i)] < 0.3))
        filters.append(('有息负债占总资产比例%s小于0.6' % i, gplb['有息负债(万元)' + str(i)] / gplb['资产总计(万元)' + str(i)] < 0.6))
        filters.append(('其他应收款占平均利润比例%s小于0.2' % i, gplb['其他应收款(万元)' + str(i)] / gplb['平均利润(万元)'] < 0.2))
        filters.append(('其他应付款占平均利润比例%s小于0.35' % i, gplb['其他应付款(万元)' + str(i)] / gplb['平均利润(万元)'] < 0.35))
        filters.append(('资产减值损失占平均利润比例%s小于0.3' % i, abs(gplb['资产减值损失(万元)' + str(i)]) / gplb['平均利润(万元)'] < 0.3))

        filters.append(('货币资金占有息负债比例%s大于0.85' % i, gplb['货币资金(万元)' + str(i)] / gplb['有息负债(万元)' + str(i)] > 0.85))

        filters.append(('营业外收入占营业总收入比例%s小于0.2' % i, abs(gplb['营业外收入(万元)' + str(i)]) / abs(gplb['营业总收入(万元)' + str(i)]) < 0.2))
        filters.append(('营业外支出占营业总成本比例%s小于0.2' % i, abs(gplb['营业外支出(万元)' + str(i)]) / abs(gplb['营业总成本(万元)' + str(i)]) < 0.2))
        filters.append(('毛利率%s大于10' % i, gplb['毛利率(%)' + str(i)] > 10))

        filters.append(('费用总和占营业利润比例%s小于0.95' % i, gplb['费用总和(万元)' + str(i)] / (gplb['营业总收入(万元)' + str(i)] - gplb['营业总成本(万元)' + str(i)]) < 0.95))

        filters.append(('经营活动现金流量净额%s大于0' % i, gplb['经营活动产生的现金流量净额(万元)' + str(i)] > 0))
        filters.append(('经营现金流占投资现金流比例%s大于0.5' % i, gplb['经营活动产生的现金流量净额(万元)' + str(i)] / abs(gplb['投资活动产生的现金流量净额(万元)' + str(i)]) > 0.5))
        filters.append(('现金净增加额加净利润%s大于0' % i, gplb['现金及现金等价物的净增加额(万元)' + str(i)] + gplb['净利润(万元)' + str(i)] > 0))
        filters.append(('净利润%s大于0' % i, gplb['净利润(万元)' + str(i)] > 0))
        filters.append(('净利润增长率%s大于10' % i, gplb['净利润增长率(%)' + str(i)] > 10))

    # 近三年经营现金流与净利润之比（原在循环内重复计算，与年份无关，移出后等价且仅记录一次）
    filters.append(('近三年经营现金流与净利润之比大于1', (gplb['经营活动产生的现金流量净额(万元)' + str(year)]
                     + gplb['经营活动产生的现金流量净额(万元)' + str(year - 1)]
                     + gplb['经营活动产生的现金流量净额(万元)' + str(year - 2)])
                    / (gplb['净利润(万元)' + str(year)] + gplb['净利润(万元)' + str(year - 1)] + gplb['净利润(万元)' + str(year - 2)]) > 1))

    filters.append(('利润同比大于0', gplb['利润同比(%)'] > 0))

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
    data = data[data['平均市盈率'] < (month_day == '-06-30' and max * 2 or max)]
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
    input_year = int(input('输入需要分析的年份：\n'))
    if input_year <= datetime.now().year:
        calcu_end_year = input_year

    choose = input('1: 年报 2: 半年报 3: 三季度报\n')

    if choose == '2':
        month_day = '-06-30'
    elif choose == '3':

        month_day = '-09-30'

    max_pe = int(input('输入最大市盈率：\n'))

    s_sum = stock_sum(calcu_end_year, month_day, stock_report_dir, out_folder)

    filter_stock_by_cwbb(calcu_end_year)

    filter_stock_by_average_pe(
        os.path.join(out_folder, '%s%s财务报表筛选后的公司%s.csv' % (calcu_end_year, month_day, today))
        , 1, max_pe)  # 这个函数是根据平均pe过滤股票
