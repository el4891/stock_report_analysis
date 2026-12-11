import os
import sys

# 定位项目根目录（stock_back/stock_data -> 项目根目录），便于 import ak_fetcher
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import pandas
import ak_fetcher

stock_list_path = "data/stock_list/list.csv"

if __name__ == '__main__':
    cfg_codes = ak_fetcher.read_config_codes()
    if cfg_codes:
        # 白名单模式：只输出 config.ini 指定的股票
        names = ak_fetcher.get_stock_name_map()
        df = pandas.DataFrame({
            'code': [int(c) for c in cfg_codes],
            'name': [names.get(c, '') for c in cfg_codes],
        })
    else:
        # 全市场模式
        df = ak_fetcher.get_stock_list()
        df['code'] = df['code'].astype(int)

    # list.csv 下游仅依赖 code 列（6 位数字），保持与历史输出兼容
    df.to_csv(stock_list_path, index=False, encoding='utf-8')

    df = pandas.read_csv(stock_list_path, encoding="utf8")
    print(df[['code', 'name']].head())
