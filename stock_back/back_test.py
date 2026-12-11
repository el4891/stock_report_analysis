from __future__ import (absolute_import, division, print_function,
                        unicode_literals)

import backtrader as bt
from back_strader.el_generic_data import *


print_threold = 0.0

# Create a Stratey
class TestStrategy(bt.Strategy):
    params = (
        ('maperiod', 15),
        ('sell', 1),
        ('buy', 1),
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

        # Add a MovingAverageSimple indicator
        self.sma = bt.indicators.SimpleMovingAverage(
            self.datas[0], period=self.params.maperiod)

    def notify_order(self, order):
        if order.status in [order.Submitted, order.Accepted]:
            # Buy/Sell order submitted/accepted to/by broker - Nothing to do
            return

        # Check if an order has been completed
        # Attention: broker could reject order if not enough cash
        if order.status in [order.Completed]:
            if order.isbuy():
                self.log(
                    'BUY EXECUTED, Price: %.2f, Cost: %.2f, Comm %.2f value total: %.2f stock size %d' %
                    (order.executed.price,
                     order.executed.value,
                     order.executed.comm, self.broker.getvalue(), self.position.size))

                self.buyprice = order.executed.price
                self.buycomm = order.executed.comm
            else:  # Sell
                self.log('SELL EXECUTED, Price: %.2f, Cost: %.2f, Comm %.2f value total: %.2f stock size %d' %
                         (order.executed.price,
                          order.executed.value,
                          order.executed.comm, self.broker.getvalue(), self.position.size))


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

        if self.dataclose[0] < self.sma[0] and self.dataclose[-1] < self.sma[-1]:

            # BUY, BUY, BUY!!! (with all possible default parameters)
            self.log('BUY CREATE, %.2f' % self.dataclose[0])

            # Keep track of the created order to avoid a 2nd order
            self.order = self.buy(size=self.params.buy)
            # self.log(self.position)

        # else:
        if self.dataclose[0] > self.sma[0] and self.dataclose[-1] > self.sma[-1]:

            if self.position:
                # print(self.position.size)
                sell_size = self.params.sell
                if self.position.size < sell_size:
                    sell_size = self.position.size
                # SELL, SELL, SELL!!! (with all possible default parameters)
                self.log('SELL CREATE, %.2f' % self.dataclose[0])

                # Keep track of the created order to avoid a 2nd order
                self.order = self.sell(size=sell_size)
                # self.log(self.position)

    def stop(self):
        global print_threold
        if self.broker.getvalue() > print_threold:
            print_threold = self.broker.getvalue()
            self.log('(MA Period %2d) Ending Value %.2f buy %d sell %d' %
                     (self.params.maperiod, self.broker.getvalue(), self.params.buy, self.params.sell), doprint=True)


if __name__ == '__main__':
    # Create a cerebro entity
    cerebro = bt.Cerebro()

    # Add a strategy

    # strats = cerebro.optstrategy(
    #     TestStrategy,
    #     maperiod=range(1, 40), sell=range(10, 100), buy=range(10, 100))

    strats = cerebro.optstrategy(
        TestStrategy,
        maperiod=2, sell=13, buy=28, printlog=True)

    # Create a Data Feed
    code = "513050"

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

