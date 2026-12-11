import os
import sys

# 定位项目根目录（stock_back/stock_data -> 项目根目录），便于 import ak_fetcher
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import pandas
import ak_fetcher
from concurrent.futures import ThreadPoolExecutor

hist_data_path = "data/history/hist_data/hist_data_{0}.csv"
hist_w_data_path = "data/history/hist_data/hist_data_w_{0}.csv"

codes_list = "data/stock_list/etf.csv"

codes = ["162411", "513050"]


def get_hist_data(code):
    try:
        print(code)
        df = ak_fetcher.get_etf_hist(code, period='daily')
        df.to_csv(hist_data_path.format(code), encoding='utf-8')

        df = ak_fetcher.get_etf_hist(code, period='weekly')
        df.to_csv(hist_w_data_path.format(code), encoding='utf-8')
    except Exception as e:
        print(code, 'failed:', e)


if __name__ == "__main__":
    cfg_codes = ak_fetcher.read_config_codes()
    if cfg_codes:
        # 白名单模式：只下载 config.ini 指定的标的
        codes = cfg_codes
    else:
        df = pandas.read_csv(codes_list)
        df["基金代码"] = df["基金代码"].apply(str)
        print(df)
        codes += df["基金代码"].tolist()

    print(codes)

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(get_hist_data, codes))
