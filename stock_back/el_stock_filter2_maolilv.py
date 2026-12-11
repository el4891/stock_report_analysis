from stock_data.data_processing.GetData import *
import pandas
from concurrent.futures import ThreadPoolExecutor


def strategy(code):
    flag = True
    gd = GetData(code)

    平均毛利率 = 0.0
    平均净资产收益率 = 0.0

    年数 = 7
    结束年份 = 2020
    for year in range(结束年份 - 年数, 结束年份):
        净利润 = str(gd.get_data('净利润(万元)', year))
        if 净利润.isdigit() and 净利润 != '0':
            cur_净利润 = float(净利润)
        else:
            flag = False
            break

        归属于母公司股东权益合计 = str(gd.get_data('归属于母公司股东权益合计(万元)', year))
        # print(code)
        # print(归属于母公司股东权益合计)
        if 归属于母公司股东权益合计.isdigit() and 归属于母公司股东权益合计 != '0':
            cur_净资产收益率 = cur_净利润 / float(归属于母公司股东权益合计)
            if cur_净资产收益率 < 0.1:
                flag = False
                break
            else:
                平均净资产收益率 += cur_净资产收益率
        else:
            flag = False
            break

        营业总收入 = str(gd.get_data('营业总收入(万元)', year))
        营业总成本 = str(gd.get_data('营业总成本(万元)', year))
        if 营业总收入.isdigit() and 营业总收入 != '0' and 营业总成本.isdigit() and 营业总成本 != '0':
            cur_营业总收入 = float(营业总收入)
            cur_营业总成本 = float(营业总成本)

            毛利率 = (cur_营业总收入 - cur_营业总成本) / cur_营业总收入

            if 毛利率 < 0.25:
                flag = False
                break
            else:
                平均毛利率 += 毛利率
        else:
            flag = False
            break

    平均毛利率 = 平均毛利率 / 年数
    平均净资产收益率 = 平均净资产收益率 / 年数
    if 平均毛利率 < 0.4 or 平均净资产收益率 < 0.2:
        flag = False

    if flag:
        print(df[df['code'] == code])
        print(平均毛利率  * 100)
        print(平均净资产收益率  * 100)


if __name__ == '__main__':
    stock_list_path = "data/stock_list/list.csv"
    df = pandas.read_csv(stock_list_path, encoding="utf8")
    fromat_f = lambda x: '%06d' % x
    df['code'] = df['code'].apply(fromat_f)

    df = df.iloc[:, 0:4]

    print(df)
    codes = df['code'].tolist()

    # strategy('601966')

    pool_size = 8
    func = strategy
    with ThreadPoolExecutor(max_workers=pool_size) as pool:
        list(pool.map(func, codes))



