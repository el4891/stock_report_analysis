import os
import sys

# 定位 stock_back 目录，便于 import stock_data 包
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from stock_data.data_processing.MergeData import *

stock_list_path = "data/stock_list/list.csv"
report_path = "data/finance"


if __name__ == '__main__':
    md = MergeData(report_path, stock_list_path)

    md.merge()
