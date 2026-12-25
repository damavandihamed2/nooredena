import unittest
from unittest.mock import patch
import pandas as pd
from accounting.services.cardex import CardexEngine
from accounting.services.event_processor import build_events, process_events
from accounting.services.option_trades import prepare_option_trades
from test_option_opening import opening
from test_transfer_events import trade


def option(kind='BUY', qty=10, amount=100, **kwargs):
    row = opening(date='1404/11/01', volume=qty)
    row.pop('total_cost'); row.pop('side')
    row.update(type=kind, option_type_id=1, option_type='CALL', broker_id=1,
               broker='B', underlying_volume=qty*1000,
               debtor=amount if kind=='BUY' else 0, creditor=amount if kind=='SELL' else 0)
    row.update(kwargs)
    return row


class OptionTradeTests(unittest.TestCase):
    def test_short_reversal(self):
        e=CardexEngine()
        for row in [option('SELL',100,50000000), option('BUY',40,12000000), option('BUY',80,32000000)]:
            e.process_option_trade(row)
        df=e.get_cardex()
        self.assertEqual(df.type.tolist(), ['SELL_TO_OPEN','BUY_TO_CLOSE','BUY_TO_CLOSE','BUY_TO_OPEN'])
        self.assertEqual(df.total_cost.tolist(),[-50000000,-30000000,0,8000000])
        self.assertEqual(df.realized_pnl.sum(),14000000)
        self.assertEqual(df.debtor.sum(),44000000)
        self.assertEqual(df.creditor.sum(),50000000)
        self.assertEqual(e.get_closing_positions('1404/11/01').volume.tolist(),[20])

    def test_long_reversal_rounding(self):
        e=CardexEngine()
        e.process_option_trade(option('BUY',3,10))
        e.process_option_trade(option('SELL',1,6))
        e.process_option_trade(option('SELL',3,10))
        df=e.get_cardex()
        self.assertEqual(df.total_cost.tolist(),[10,6,0,-4])
        self.assertEqual(df.creditor.sum(),16)
        self.assertEqual(df.realized_pnl.sum(),2)
        self.assertEqual(df.underlying_volume.tolist(),[3000,1000,2000,1000])

    def test_short_rounding(self):
        e=CardexEngine(); e.process_option_trade(option('SELL',3,10)); e.process_option_trade(option('BUY',1,2))
        df=e.get_cardex(); self.assertEqual(df.total_cost.tolist(),[-10,-6]); self.assertEqual(df.iloc[-1].sold_cost,-4); self.assertEqual(df.iloc[-1].realized_pnl,2)

    def test_add_and_close(self):
        for first, second, cost in [('BUY','SELL',30),('SELL','BUY',-30)]:
            e=CardexEngine(); e.process_option_trade(option(first,1,10)); e.process_option_trade(option(first,2,20)); e.process_option_trade(option(second,3,30))
            self.assertEqual(e.get_cardex().total_cost.tolist(),[10 if first=='BUY' else -10,cost,0]); self.assertEqual(e.get_cardex().realized_pnl.sum(),0)

    def test_order(self):
        for side, expected in [(1,['SELL_TO_CLOSE','BUY_TO_OPEN']), (2,['BUY_TO_CLOSE','SELL_TO_OPEN']), (None,['BUY_TO_OPEN','SELL_TO_CLOSE'])]:
            e=CardexEngine()
            if side: e.load_opening_positions(pd.DataFrame([opening(side=side,volume=10,total_cost=100 if side==1 else -100)]))
            events=build_events(trades_df=pd.DataFrame(columns=trade('BUY',1,1,5).keys()), corporate_actions_df=pd.DataFrame(), opening_date='1404/10/30',end_date='1404/11/30',option_trades_df=pd.DataFrame([option('SELL'),option('BUY')]))
            process_events(engine=e,events=events)
            self.assertEqual(e.get_cardex().type.tolist()[-2:],expected)

    def test_invalid_and_size_change(self):
        e=CardexEngine(); e.process_option_trade(option())
        for row in [option(underlying_volume=1),option(debtor=-1),option(creditor=1),option(contract_size=2000,underlying_volume=20000)]:
            with self.assertRaises(ValueError): e.process_option_trade(row)
            self.assertEqual(len(e.records),1)

    def test_rollback(self):
        e=CardexEngine(); e.process_option_trade(option('SELL',1,10)); original=e.apply_event
        def fail(row,*args,**kwargs):
            if row['type']=='BUY_TO_OPEN': raise RuntimeError('failure')
            return original(row,*args,**kwargs)
        with patch.object(e,'apply_event',side_effect=fail):
            with self.assertRaises(RuntimeError): e.process_option_trade(option('BUY',2,20))
        self.assertEqual(len(e.records),1); self.assertEqual(e.get_closing_positions('1404/11/01').total_cost.tolist(),[-10])

    def test_duplicate(self):
        with self.assertRaises(ValueError): prepare_option_trades(pd.DataFrame([option(),option()]))
