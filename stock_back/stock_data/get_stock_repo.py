import os
import sys

# 定位项目根目录与 stock_back 目录，便于 import ak_fetcher 与 stock_data 包
_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, _ROOT)
sys.path.insert(0, os.path.join(_ROOT, 'stock_back'))

import pandas
from concurrent.futures import ThreadPoolExecutor

from stock_data.data_processing.DownloadReport import *
import ak_fetcher

stock_list_path = "data/stock_list/list.csv"

if __name__ == '__main__':
    cfg_codes = ak_fetcher.read_config_codes()
    if cfg_codes:
        # 白名单模式：只下载 config.ini 指定的股票
        codes = cfg_codes
    else:
        # 全市场模式：读取 list.csv
        df = pandas.read_csv(stock_list_path, encoding="utf8")
        fromat_f = lambda x: '%06d' % x
        df['code'] = df['code'].apply(fromat_f)
        codes = df['code'].tolist()

    dr = DownloadReport("data/finance")

    func = dr.download_report

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(func, codes))
