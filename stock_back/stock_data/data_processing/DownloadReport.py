import os
import sys

# 定位项目根目录，便于 import 根目录下的 ak_fetcher
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import ak_fetcher


class DownloadReport:

    def __init__(self, path):
        """
        path 为保存财务报表的路径
        """
        self.__floder = path

    def download_report(self, code):
        # 下载三张报表（资产负债表/利润表/现金流量表）到 balance/income/cash_flow 子目录
        # 三张均已存在时自动跳过
        ak_fetcher.download_finance_reports(code, self.__floder, 'balance', 'income', 'cash_flow')
