from __future__ import (absolute_import, division, print_function,
                        unicode_literals)

import backtrader as bt
from back_strader.el_generic_data import *
import threading

# print_threold = 0.0

# Create a Stratey
class TestStrategy(bt.Strategy):
    params = (
        ('upper', 600),
        ('lower', 400),
        ('sell', 1),
        ('buy', 1),
        ('code', ''),
        ('printlog', False),
    )

    def log(self, txt, dt=None, doprint=False):
        ''' Logging function fot this strategy'''
        if self.params.printlog or doprint:
            dt = dt or self.datas[0].datetime.date(0)
            print('%s, %s' % (dt.isoformat(), txt))

    def __init__(self):
        # Keep a reference to the "close" line in the data[0] dataseries
        self.dataclose = self.datas[0].close

        # To keep track of pending orders and buy price/commission
        self.order = None
        self.buyprice = None
        self.buycomm = None

    def notify_order(self, order):
        if order.status in [order.Submitted, order.Accepted]:
            # Buy/Sell order submitted/accepted to/by broker - Nothing to do
            return

        # Check if an order has been completed
        # Attention: broker could reject order if not enough cash
        if order.status in [order.Completed]:
            if order.isbuy():
                self.log(
                    'BUY EXECUTED, Price: %.2f, Cost: %.2f, Comm %.2f' %
                    (order.executed.price,
                     order.executed.value,
                     order.executed.comm))

                self.buyprice = order.executed.price
                self.buycomm = order.executed.comm
            else:  # Sell
                self.log('SELL EXECUTED, Price: %.2f, Cost: %.2f, Comm %.2f' %
                         (order.executed.price,
                          order.executed.value,
                          order.executed.comm))

            self.log('value total: %.2f stock size %d stock value %.2f' %
                     (self.broker.getvalue(), self.position.size, order.executed.price * self.position.size))

            self.bar_executed = len(self)

        elif order.status in [order.Canceled, order.Margin, order.Rejected]:
            self.log('Order Canceled/Margin/Rejected')

        # Write down: no pending order
        self.order = None

    def notify_trade(self, trade):
        if not trade.isclosed:
            return

        self.log('OPERATION PROFIT, GROSS %.2f, NET %.2f' %
                 (trade.pnl, trade.pnlcomm))

    def next(self):
        # Simply log the closing price of the series from the reference
        # self.log('Close, %.2f ma %.2f' % (self.dataclose[0], self.sma[0]))

        # Check if an order is pending ... if yes, we cannot send a 2nd one
        if self.order:
            return

        # Check if we are in the market
        # if not self.position:
            # Not yet ... we MIGHT BUY if ...

        if self.position.size * self.dataclose[0] < self.params.lower:
            buy_size = int(self.params.buy / self.dataclose[0])

            # BUY, BUY, BUY!!! (with all possible default parameters)
            self.log('BUY CREATE, %.2f' % self.dataclose[0])

            # Keep track of the created order to avoid a 2nd order
            self.order = self.buy(size=buy_size)
            # self.log(self.position)

        # else:
        if self.position.size * self.dataclose[0] > self.params.upper:

            if self.position:
                # print(self.position.size)
                sell_size = int(self.params.sell / self.dataclose[0])
                if self.position.size < sell_size:
                    sell_size = self.position.size
                # SELL, SELL, SELL!!! (with all possible default parameters)
                self.log('SELL CREATE, %.2f' % self.dataclose[0])

                # Keep track of the created order to avoid a 2nd order
                self.order = self.sell(size=sell_size)
                # self.log(self.position)

    def stop(self):
        # global print_threold
        if self.broker.getvalue() > 200:
            # print_threold = self.broker.getvalue()
            self.log('code %s Ending Value %.2f buy %d sell %d upper %d lower %d' %
                     (self.params.code, self.broker.getvalue(), self.params.buy, self.params.sell, self.params.upper, self.params.lower),
                     doprint=True)


if __name__ == '__main__':
    codes = ["510300", "510500", "513050", "162411", "159928"]
    # codes = ["510300"]

    for code in codes:
        print("----------------------------------------")
        print_threold = 500
        # Create a cerebro entity
        cerebro = bt.Cerebro()

        # Add a strategy

        strats = cerebro.optstrategy(
            TestStrategy, code=code,
            upper=550,
            lower=400,
            sell=20,
            buy=20,
            printlog=True)

        # strats = cerebro.optstrategy(
        #     TestStrategy, code=code,
        #     upper=range(400, 610, 50),
        #     lower=range(300, 560, 50),
        #     sell=range(20, 71, 10),
        #     buy=range(20, 71, 10))

        # strats = cerebro.optstrategy(
        #     TestStrategy, code=code,
        #     upper=550,
        #     lower=400,
        #     sell=range(20, 71, 10),
        #     buy=range(20, 71, 10))

        # data = generic_data(code)
        data = generic_week_data(code)

        # Add the Data Feed to Cerebro
        cerebro.adddata(data)

        # Set our desired cash start
        cerebro.broker.setcash(500.0)

        # Add a FixedSize sizer according to the stake
        # cerebro.addsizer(bt.sizers.FixedSize, stake=100)

        # Set the commission
        cerebro.broker.setcommission(commission=0.008)

        # Run over everything
        cerebro.run(maxcpus=4)

        # cerebro.plot()

