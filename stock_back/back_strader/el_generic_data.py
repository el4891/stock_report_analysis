import backtrader
import pandas
import datetime
import os


def get_data(csv):
    # akshare fund_etf_hist_em 中文列序：
    # 列0=index, 列1=日期, 列2=开盘, 列3=收盘, 列4=最高, 列5=最低, 列6=成交量
    data = backtrader.feeds.GenericCSVData(
        dataname=csv,
        fromdate=datetime.datetime(2018, 1, 1),
        todate=datetime.datetime(2020, 12, 31),

        nullvalue=0.0,

        dtformat=('%Y-%m-%d'),

        datetime=1,
        open=2,
        close=3,
        high=4,
        low=5,
        volume=6,
        openinterest=-1
    )

    return data


def generic_data(stock_code):
    hist_data_path = "data/history/hist_data/hist_data_{0}.csv"
    bt_data_path = "data/history/bt_data/{0}.csv"

    dest = bt_data_path.format(stock_code)

    # akshare 返回时间升序，无需反转
    df = pandas.read_csv(hist_data_path.format(stock_code), encoding="utf8")

    if not os.path.exists(dest):
        df.to_csv(dest)

    return get_data(dest)


def generic_week_data(stock_code):
    hist_data_path = "data/history/hist_data/hist_data_w_{0}.csv"
    bt_data_path = "data/history/bt_data/w_{0}.csv"

    dest = bt_data_path.format(stock_code)

    # akshare 返回时间升序，无需反转
    df = pandas.read_csv(hist_data_path.format(stock_code), encoding="utf8")

    if not os.path.exists(dest):
        df.to_csv(dest)

    return get_data(dest)
