from stock_data.data_processing.GetData import *
import pandas
from concurrent.futures import ThreadPoolExecutor


def strategy(code):
    flag = True
    gd = GetData(code)

    现金流总额 = 0.0
    净利润总额 = 0.0
    for year in range(2011, 2021):
        净利润 = str(gd.get_data('净利润(万元)', year))
        if 净利润.isdigit() and 净利润 != '0':
            cur_净利润 = float(净利润)
            净利润总额 += cur_净利润
        else:
            flag = False
            break

        经营活动产生的现金流量净额 = str(gd.get_data('经营活动产生的现金流量净额(万元)', year))
        if 经营活动产生的现金流量净额.isdigit():
            # if float(经营活动产生的现金流量净额) / cur_净利润 < 0.75:
            #     flag = False
            #     break
            现金流总额 += float(经营活动产生的现金流量净额)
        else:
            flag = False
            break

        归属于母公司股东权益合计 = str(gd.get_data('归属于母公司股东权益合计(万元)', year))
        # print(code)
        # print(归属于母公司股东权益合计)
        if 归属于母公司股东权益合计.isdigit() and 归属于母公司股东权益合计 != '0':
            if cur_净利润 / float(归属于母公司股东权益合计) < 0.2:
                flag = False
                break
        else:
            flag = False
            break

    if 现金流总额 < 净利润总额:
        flag = False

    if flag:
        print(df[df['code'] == code])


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



