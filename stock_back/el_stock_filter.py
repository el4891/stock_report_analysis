from stock_data.data_processing.GetData import *
import pandas
from concurrent.futures import ThreadPoolExecutor


def strategy(code):
    flag = True
    gd = GetData(code)

    last_净利润 = 0.1
    last_营业总收入 = 0.1
    sum_现金流量净额 = 0.1
    sum_净利润 = 0.1

    for year in range(2015, 2021):
        净利润 = gd.get_data('净利润(万元)', year)
        if 净利润.isdigit():
            cur_净利润 = float(净利润)
            if cur_净利润 <= 0 or cur_净利润 / last_净利润 < 0.9:
                flag = False
                break

            last_净利润 = cur_净利润
            sum_净利润 += cur_净利润
        else:
            flag = False
            break

        经营活动产生的现金流量净额 = gd.get_data('经营活动产生的现金流量净额(万元)', year)
        if 经营活动产生的现金流量净额.isdigit():
            if float(经营活动产生的现金流量净额) < cur_净利润:
                flag = False
                break
        else:
            flag = False
            break

        分配股利利润或偿付利息 = gd.get_data('分配股利、利润或偿付利息所支付的现金(万元)', year)

        if 分配股利利润或偿付利息.isdigit():
            cur_分配股利利润或偿付利息 = float(分配股利利润或偿付利息)
        else:
            cur_分配股利利润或偿付利息 = 0.0

        现金及现金等价物的净增加额 = gd.get_data('现金及现金等价物的净增加额(万元)', year)
        if 现金及现金等价物的净增加额.isdigit():
            cur_现金及现金等价物的净增加额 = float(现金及现金等价物的净增加额)
            sum_现金流量净额 = sum_现金流量净额 + cur_现金及现金等价物的净增加额 + cur_分配股利利润或偿付利息

            if sum_现金流量净额 < sum_净利润 * 0.4:
                flag = False
                break
        else:
            flag = False
            break

        营业总收入 = gd.get_data('营业总收入(万元)', year)
        if 营业总收入.isdigit():
            cur_营业总收入 = float(营业总收入)
            if cur_营业总收入 <= 0 or cur_营业总收入 / last_营业总收入 < 0.9:
                flag = False
                break
            last_营业总收入 = cur_营业总收入
        else:
            flag = False
            break

        if last_净利润 / last_营业总收入 < 0.1:
            flag = False
            break

        货币资金 = gd.get_data('货币资金(万元)', year)
        if 货币资金.isdigit():
            cur_货币资金 = float(货币资金)

            流动负债合计 = gd.get_data('流动负债合计(万元)', year)
            if 流动负债合计.isdigit():
                cur_流动负债合计 = float(流动负债合计)
                if cur_流动负债合计 <= 0.0 or cur_货币资金 / cur_流动负债合计 < 0.9:
                    flag = False
                    break
            else:
                flag = False
                break

        else:
            flag = False
            break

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



