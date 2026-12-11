import os
import sys
from datetime import datetime

import pandas as pd

# 定位项目根目录，便于 import 根目录下的 ak_fetcher
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import ak_fetcher


class stock_sum():

    """报表数据汇总类

    Parameters
    --------------
    __year  报表年份
    __m_d 报表月日
    __floder 报表源目录
    __out 结果输出目录
    --------------
    """

    def __init__(self, year, month_day, bb_floder, output_path):
        self.__year = year
        self.__m_d = month_day
        self.__floder = bb_floder
        self.__out = output_path
        self.__today = str(datetime.now())[:10]

    def summary_report(self):
        cfg_codes = ak_fetcher.read_config_codes()
        stock_list_path = os.path.join(self.__out, '股票列表%s.csv' % (self.__today))

        empty_cols = ['市盈率', '总资产(万)', '流动资产', '固定资产', '公积金', '每股公积金',
                      '每股收益', '每股净资', '市净率', '未分利润', '每股未分配', '收入同比(%)',
                      '利润同比(%)', '毛利率(%)', '净利润率(%)', '股东人数']

        # 全市场股票列表缓存（不存在、或为旧版白名单空表时重新生成）
        need_download = not os.path.exists(stock_list_path)
        if not need_download:
            cached = pd.read_csv(stock_list_path, encoding='utf-8', index_col=0)
            need_download = len(cached) < 1000  # 非全市场缓存，重新生成

        if need_download:
            data = ak_fetcher.get_stock_list()
            data = data.rename(columns={'name': '名字'})
            for col in empty_cols:
                data[col] = None
            data = data.set_index('code')
            data.index.names = ['代码']
            data.to_csv(stock_list_path, encoding='utf-8')

        data = pd.read_csv(stock_list_path, encoding='utf-8', index_col=0)
        data.index = data.index.astype(str).str.zfill(6)

        if cfg_codes:
            # 白名单模式：只保留 config.ini 指定股票（跳过上市日期过滤）
            data = data[data.index.isin(cfg_codes)]
        else:
            # 全市场模式：上市日期过滤
            if self.__m_d == '-12-31':
                data = data[data['上市日期'] < (self.__year - 3) * 10000]
            else:
                data = data[data['上市日期'] < (self.__year - 4) * 10000]

            data = data[data['上市日期'] > 1989 * 10000]

        data = self.__add_cwbb_data(data, self.__year)

        data['每股平均利润'] = data['平均利润(万元)'] / data['总股本'] / 10000

        # 市盈率 = 当前市值 / 最新报告期净利润（并缓存当日价格供下游复用）
        try:
            price_df = ak_fetcher.get_today_price().set_index('code')
            price_df.to_csv(os.path.join(self.__out, '股票价格%s.csv' % (self.__today)), encoding='utf-8')

            price_series = data.index.astype(str).str.zfill(6).map(price_df['trade'])
            net_profit = data['净利润(万元)' + str(self.__year)]
            data['市盈率'] = data['总股本'] * price_series * 10000 / net_profit.replace(0, float('nan'))
            data.loc[net_profit <= 1, '市盈率'] = float('nan')
        except Exception:
            pass

        data.to_csv(
            os.path.join(self.__out, '%s%s财务指标分析汇总.csv' % (self.__year, self.__m_d)), encoding='utf-8')

    def get_summary_report_data(self):
        self.__create_folder_if_need(self.__out)
        report_path = os.path.join(self.__out, '%s%s财务指标分析汇总.csv' % (self.__year, self.__m_d))
        if not os.path.exists(report_path):
            self.summary_report()

        return pd.read_csv(report_path, encoding='utf-8', index_col=0)

    def __download_report(self, code):
        # 三张报表（资产负债表/利润表/现金流量表）下载到 zcfzb/lrb/xjllb 子目录，存在则跳过
        ak_fetcher.download_finance_reports(code, self.__floder, 'zcfzb', 'lrb', 'xjllb')

    def __create_folder_if_need(self, path):
        if not os.path.exists(path):  # 如果该文件夹不存在，创建文件夹
            os.makedirs(path)
        elif not os.path.isdir(path):
            os.makedirs(path)

    def __read_report(self, code, sub):
        """读取已落盘的报表 CSV，转置为 index=报告期, columns=科目。"""
        path = os.path.join(self.__floder, sub, code + '.csv')
        df = pd.read_csv(path, encoding='gbk', index_col=0)
        return df.T

    @staticmethod
    def __val(report, key, date):
        """取某科目某报告期的值，缺失返回 0.00001。"""
        try:
            if key not in report.columns:
                return 0.00001
            v = report[key][date]
        except Exception:
            return 0.00001
        try:
            fv = float(v)
        except Exception:
            return 0.00001
        if pd.isna(fv):
            return 0.00001
        return fv

    @staticmethod
    def __latest(report, key):
        """取某科目最新报告期（report.index 为降序报告期）的值，缺失返回 None。"""
        try:
            if key not in report.columns:
                return None
            s = report[key].dropna()
            return float(s.iloc[0]) if not s.empty else None
        except Exception:
            return None

    @staticmethod
    def __yoy(report, key):
        """同比（最新报告期 vs 去年同报告期），缺失返回 None。"""
        try:
            if key not in report.columns:
                return None
            s = report[key].dropna()
            if s.empty:
                return None
            latest_date = str(s.index[0])
            last_year_date = str(int(latest_date[:4]) - 1) + latest_date[4:]
            if last_year_date not in s.index:
                return None
            old_value = float(s.loc[last_year_date])
            if old_value == 0:
                return None
            return (float(s.loc[latest_date]) - old_value) / abs(old_value) * 100
        except Exception:
            return None

    def __add_cwbb_data(self, data, year):
        for index, row in data.iterrows():
            try:
                code = '%06d' % int(index)
                self.__download_report(code)

                # 现金流量表
                xjllb_data = self.__read_report(code, 'xjllb')
                for i in range(year - 3, year + 1):
                    d = str(i) + self.__m_d
                    data.loc[index, '经营活动产生的现金流量净额(万元)' + str(i)] = \
                        self.__val(xjllb_data, '经营活动产生的现金流量净额(万元)', d)
                    data.loc[index, '投资活动产生的现金流量净额(万元)' + str(i)] = \
                        self.__val(xjllb_data, '投资活动产生的现金流量净额(万元)', d)
                    data.loc[index, '筹资活动产生的现金流量净额(万元)' + str(i)] = \
                        self.__val(xjllb_data, '筹资活动产生的现金流量净额(万元)', d)
                    data.loc[index, '现金及现金等价物的净增加额(万元)' + str(i)] = \
                        self.__val(xjllb_data, '现金及现金等价物的净增加额(万元)', d)

                # 资产负债表
                zcfzb_data = self.__read_report(code, 'zcfzb')

                pingjun_guxi = 0
                for i in range(year - 3, year + 1):
                    d = str(i) + self.__m_d
                    data.loc[index, '有息负债(万元)' + str(i)] = \
                        self.__val(zcfzb_data, '短期借款(万元)', d) \
                        + self.__val(zcfzb_data, '长期借款(万元)', d) \
                        + self.__val(zcfzb_data, '应付债券(万元)', d)

                    # 新准则口径：非主业资产 = 各类金融投资资产
                    data.loc[index, '非主业资产(万元)' + str(i)] = \
                        self.__val(zcfzb_data, '交易性金融资产(万元)', d) \
                        + self.__val(zcfzb_data, '债权投资(万元)', d) \
                        + self.__val(zcfzb_data, '其他债权投资(万元)', d) \
                        + self.__val(zcfzb_data, '其他权益工具投资(万元)', d) \
                        + self.__val(zcfzb_data, '其他非流动金融资产(万元)', d)

                    # 新准则口径：生产资产 = 固定资产 + 在建工程
                    data.loc[index, '生产资产(万元)' + str(i)] = \
                        self.__val(zcfzb_data, '固定资产(万元)', d) \
                        + self.__val(zcfzb_data, '在建工程(万元)', d)

                    data.loc[index, '货币资金(万元)' + str(i)] = self.__val(zcfzb_data, '货币资金(万元)', d)
                    data.loc[index, '其他应收款(万元)' + str(i)] = self.__val(zcfzb_data, '其他应收款(万元)', d)
                    data.loc[index, '其他应付款(万元)' + str(i)] = self.__val(zcfzb_data, '其他应付款(万元)', d)

                    # 新准则口径：应收款 = 应收票据及应收账款 + 其他应收款
                    data.loc[index, '应收款(万元)' + str(i)] = \
                        self.__val(zcfzb_data, '应收票据及应收账款(万元)', d) \
                        + self.__val(zcfzb_data, '其他应收款(万元)', d)

                    data.loc[index, '资产总计(万元)' + str(i)] = self.__val(zcfzb_data, '资产总计(万元)', d)
                    data.loc[index, '流动资产合计(万元)' + str(i)] = self.__val(zcfzb_data, '流动资产合计(万元)', d)
                    data.loc[index, '负债合计(万元)' + str(i)] = self.__val(zcfzb_data, '负债合计(万元)', d)

                    if self.__m_d == '-12-31':
                        data.loc[index, '应付股利(万元)' + str(i)] = max(
                            self.__val(zcfzb_data, '应付股利(万元)', str(i) + '-12-31'),
                            self.__val(zcfzb_data, '应付股利(万元)', str(i) + '-09-30'),
                            self.__val(zcfzb_data, '应付股利(万元)', str(i) + '-06-30'),
                            self.__val(zcfzb_data, '应付股利(万元)', str(i) + '-03-31'))
                    else:
                        data.loc[index, '应付股利(万元)' + str(i)] = self.__val(zcfzb_data, '应付股利(万元)', d)

                    pingjun_guxi += data['应付股利(万元)' + str(i)][index]

                    data.loc[index, '存货(万元)' + str(i)] = self.__val(zcfzb_data, '存货(万元)', d)

                data.loc[index, '平均股息(万元)'] = pingjun_guxi / 4

                # 总股本：从财报补齐（覆盖列表阶段可能缺失的沪市值），单位亿股
                if '总股本(亿股)' in zcfzb_data.columns:
                    share = zcfzb_data['总股本(亿股)'].dropna()
                    if not share.empty:
                        data.loc[index, '总股本'] = float(share.iloc[0])

                # 利润表
                lrb_data = self.__read_report(code, 'lrb')

                average_profit = 0
                for i in range(year - 3, year + 1):
                    d = str(i) + self.__m_d
                    data.loc[index, '利润总额(万元)' + str(i)] = self.__val(lrb_data, '利润总额(万元)', d)
                    data.loc[index, '营业总收入(万元)' + str(i)] = self.__val(lrb_data, '营业总收入(万元)', d)
                    data.loc[index, '营业外收入(万元)' + str(i)] = self.__val(lrb_data, '营业外收入(万元)', d)
                    data.loc[index, '营业总成本(万元)' + str(i)] = self.__val(lrb_data, '营业总成本(万元)', d)
                    data.loc[index, '营业外支出(万元)' + str(i)] = self.__val(lrb_data, '营业外支出(万元)', d)
                    data.loc[index, '资产减值损失(万元)' + str(i)] = self.__val(lrb_data, '资产减值损失(万元)', d)
                    data.loc[index, '费用总和(万元)' + str(i)] = \
                        self.__val(lrb_data, '销售费用(万元)', d) \
                        + self.__val(lrb_data, '管理费用(万元)', d) \
                        + self.__val(lrb_data, '财务费用(万元)', d) \
                        + self.__val(lrb_data, '研发费用(万元)', d) \
                        + self.__val(lrb_data, '分保费用(万元)', d)

                    data.loc[index, '净利润(万元)' + str(i)] = self.__val(lrb_data, '净利润(万元)', d)

                    average_profit += data['净利润(万元)' + str(i)][index]

                    try:
                        income = self.__val(lrb_data, '营业总收入(万元)', d)
                        cost = self.__val(lrb_data, '营业总成本(万元)', d)
                        data.loc[index, '毛利率(%)' + str(i)] = (income - cost) / income * 100
                    except Exception:
                        data.loc[index, '毛利率(%)' + str(i)] = -10.0

                data.loc[index, '平均利润(万元)'] = average_profit / 4

                # ---- 汇总快照列（取最新报告期）----
                latest_assets = self.__latest(zcfzb_data, '资产总计(万元)')
                latest_current_assets = self.__latest(zcfzb_data, '流动资产合计(万元)')
                latest_fixed_assets = self.__latest(zcfzb_data, '固定资产(万元)')
                latest_capital_reserve = self.__latest(zcfzb_data, '资本公积(万元)')
                latest_unassign_profit = self.__latest(zcfzb_data, '未分配利润(万元)')
                latest_parent_equity = self.__latest(zcfzb_data, '归属于母公司股东权益合计(万元)')

                latest_income = self.__latest(lrb_data, '营业总收入(万元)')
                latest_cost = self.__latest(lrb_data, '营业总成本(万元)')
                latest_netprofit = self.__latest(lrb_data, '净利润(万元)')

                data.loc[index, '总资产(万)'] = latest_assets
                data.loc[index, '流动资产'] = latest_current_assets
                data.loc[index, '固定资产'] = latest_fixed_assets
                data.loc[index, '公积金'] = latest_capital_reserve
                data.loc[index, '未分利润'] = latest_unassign_profit

                total_share = data.loc[index, '总股本']
                if total_share is not None and not pd.isna(total_share) and float(total_share) > 0:
                    total_share = float(total_share)
                    if latest_netprofit is not None:
                        data.loc[index, '每股收益'] = latest_netprofit / total_share / 10000
                    if latest_parent_equity is not None:
                        data.loc[index, '每股净资'] = latest_parent_equity / total_share / 10000
                    if latest_capital_reserve is not None:
                        data.loc[index, '每股公积金'] = latest_capital_reserve / total_share / 10000
                    if latest_unassign_profit is not None:
                        data.loc[index, '每股未分配'] = latest_unassign_profit / total_share / 10000

                if latest_income and latest_cost is not None:
                    data.loc[index, '毛利率(%)'] = (latest_income - latest_cost) / latest_income * 100
                if latest_income and latest_netprofit is not None:
                    data.loc[index, '净利润率(%)'] = latest_netprofit / latest_income * 100

                data.loc[index, '收入同比(%)'] = self.__yoy(lrb_data, '营业总收入(万元)')
                data.loc[index, '利润同比(%)'] = self.__yoy(lrb_data, '净利润(万元)')

                for i in range(year - 2, year + 1):
                    lirun_now = float(data['净利润(万元)' + str(i)][index])
                    lirun_lastyear = float(data['净利润(万元)' + str(i - 1)][index])

                    if lirun_lastyear == 0:
                        lirun_lastyear = 0.00001

                    data.loc[index, '净利润增长率(%)' + str(i)] = (lirun_now - lirun_lastyear) * 100 / lirun_lastyear

            except Exception as e:
                try:
                    os.remove(os.path.join(self.__floder, 'lrb', code + '.csv'))
                except Exception:
                    pass
                try:
                    os.remove(os.path.join(self.__floder, 'xjllb', code + '.csv'))
                except Exception:
                    pass
                try:
                    os.remove(os.path.join(self.__floder, 'zcfzb', code + '.csv'))
                except Exception:
                    pass
                print(code, e)

        return data
