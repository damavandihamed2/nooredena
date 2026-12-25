import unittest

import pandas as pd

from accounting.services.cardex import CardexEngine
from accounting.services.event_processor import build_events, process_events
from accounting.services.trades import prepare_trades
from accounting.services.option_exercises import prepare_exercise_trades


class TradeDescriptionTests(unittest.TestCase):
    def test_new_source_to_cardex(self):
        instruments = pd.DataFrame([
            dict(symbol='نماد', base_symbol='نماد', market_id=1,
                 market='TSE', asset_type_id=1, asset_type='STOCK'),
        ])
        common = dict(date='1404/11/01', portfolio_id=1, portfolio='P1',
                      broker_id=1, broker='B', symbol='نماد')
        brokers = pd.DataFrame([
            dict(common, type='BUY', volume=3, debtor=100, creditor=0),
            dict(common, type='SELL', volume=1, debtor=0, creditor=50),
        ])
        settlements = pd.DataFrame([
            dict(common, symbol='ضنماد', base_symbol='نماد', exercise_type=2,
                 option_type=1, type=1, volume=1, contract_size=2, value=60),
        ])
        exercise = prepare_exercise_trades(settlements)
        trades = prepare_trades(brokers, instruments,
                                pd.DataFrame(columns=['contribution']), exercise)
        events = build_events(trades_df=trades, corporate_actions_df=pd.DataFrame(),
                              opening_date='1404/10/30', end_date='1404/11/30')
        engine = CardexEngine()
        process_events(engine=engine, events=events)
        cardex = engine.get_cardex()
        self.assertEqual(cardex.description.tolist(), [
            'خرید 3 سهم نماد با میانگین مبلغ خالص 33.33 ریال',
            'اعمال فیزیکی ضنماد',
            'فروش 1 سهم نماد با میانگین مبلغ خالص 50 ریال',
        ])
        self.assertEqual(cardex.total_cost.tolist(), [100, 160, 128])
        self.assertEqual(cardex.iloc[-1].realized_pnl, 18)
        self.assertNotIn('description', brokers.columns)

    def test_units_and_rounding(self):
        for asset_type, asset_type_id, unit in [('FUND', 5, 'واحد'),
                ('RIGHTS', 2, 'حق تقدم'), ('DEPOSIT_CERTIFICATE', 10, 'گواهی')]:
            with self.subTest(asset_type=asset_type):
                engine = CardexEngine()
                row = dict(date='1404/11/01', portfolio_id=1, portfolio='P1',
                           broker_id=1, broker='B', symbol='نماد', base_symbol='نماد',
                           market_id=1, market='TSE', asset_type_id=asset_type_id,
                           asset_type=asset_type, side=1, contract_size=1,
                           corporate_action_id=42 if asset_type=='RIGHTS' else None,
                           type='BUY', volume=8, debtor=1, creditor=0)
                engine.process_trade(row)
                self.assertEqual(engine.records[-1]['description'],
                                 f'خرید 8 {unit} نماد با میانگین مبلغ خالص 0.13 ریال')
                self.assertEqual(engine.records[-1]['total_cost'], 1)

    def test_empty_source(self):
        brokers = pd.DataFrame(columns=['date','portfolio_id','portfolio','broker_id',
                                        'broker','symbol','type','volume','debtor','creditor'])
        instruments = pd.DataFrame(columns=['symbol','base_symbol','market_id','market',
                                            'asset_type_id','asset_type'])
        trades = prepare_trades(brokers, instruments, pd.DataFrame(columns=['contribution']))
        self.assertTrue(trades.empty)
        self.assertIn('description', trades.columns)
