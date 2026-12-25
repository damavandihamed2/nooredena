import unittest
from unittest.mock import patch

import pandas as pd

from accounting.services.cardex import CardexEngine
from accounting.services.event_processor import build_events, process_events
from accounting.services.option_adjustments import calculate_adjusted_contract_size
from test_option_opening import opening
from test_option_trades import option
from test_transfer_events import trade


def action(**kwargs):
    return dict(dict(id=4188, symbol='BASE', date='1404/12/27',
                     underwriting_end_date=None, registration_date='1405/01/22',
                     previous_capital=2378440544949000, new_capital=3382000000000000,
                     contribution=0, reserve=1003559455051000), **kwargs)


def events(actions, trades=()):
    return build_events(trades_df=pd.DataFrame(columns=trade('BUY', 1, 1, 5).keys()),
                        corporate_actions_df=pd.DataFrame(actions),
                        option_trades_df=pd.DataFrame(trades) if trades else None,
                        opening_date='1404/10/30', end_date='1405/03/31')


class OptionAdjustmentTests(unittest.TestCase):
    def test_rounding_and_invalid(self):
        self.assertEqual(calculate_adjusted_contract_size(1000, 2378440544949000, 3382000000000000), 1422)
        self.assertEqual(calculate_adjusted_contract_size(1000, 10000, 13335), 1334)
        self.assertEqual(calculate_adjusted_contract_size(1422, 4, 5), 1778)
        self.assertEqual(calculate_adjusted_contract_size(1000, 10000, 13334), 1333)
        for args in [(0, 1, 2), (1, 0, 2), (1, 2, 2), (1, 2, 1), (1.5, 1, 2)]:
            with self.assertRaises(ValueError):
                calculate_adjusted_contract_size(*args)

    def test_real_case_and_same_day_priority(self):
        e = CardexEngine()
        rows = [option('SELL', 17000, 56941341, date='1404/11/28'),
                option('BUY', 1, 1423, date='1404/12/27', contract_size=1422, underlying_volume=1422)]
        process_events(engine=e, events=events([action()], rows))
        df = e.get_cardex()
        self.assertEqual(df.type.tolist(), ['SELL_TO_OPEN', 'OPTION_CONTRACT_ADJUSTMENT', 'BUY_TO_CLOSE'])
        self.assertEqual(df.total_cost.tolist(), [-56941341, -56941341, -56937991])
        self.assertEqual(df.balance_volume.tolist(), [17000, 17000, 16999])
        self.assertEqual(df.realized_pnl.sum(), 1927)
        self.assertEqual(df.iloc[1].underlying_volume_change, 7174000)
        self.assertEqual(df.iloc[1].source_corporate_action_id, 4188)
        self.assertEqual(df.iloc[1].previous_contract_size, 1000)
        self.assertEqual(df.iloc[1].volume_change, 0)
        self.assertEqual(df.iloc[1].cost_change, 0)

    def test_multiple_portfolios_and_no_stock(self):
        e = CardexEngine()
        e.load_opening_positions(pd.DataFrame([opening(), opening(portfolio_id=26, symbol='PUT', side=1, total_cost=100), opening(symbol='OTHER', base_symbol='OTHER')]))
        process_events(engine=e, events=events([action()]))
        self.assertEqual(e.get_closing_positions('1405/03/31').contract_size.tolist(), [1422, 1422, 1000])
        self.assertEqual(e.get_cardex().type.tolist().count('OPTION_CONTRACT_ADJUSTMENT'), 2)

    def test_sequential_and_source_independent(self):
        e = CardexEngine()
        e.load_opening_positions(pd.DataFrame([opening()]))
        second = action(id=2, date='1405/02/01', registration_date=None, previous_capital=4, new_capital=5, reserve=0, contribution=0)
        process_events(engine=e, events=events([second, action()]))
        self.assertEqual(e.get_closing_positions('1405/03/31').contract_size.tolist(), [1778])

    def test_no_open_position_and_out_of_range(self):
        e = CardexEngine()
        process_events(engine=e, events=events([action()]))
        self.assertFalse(e.records)
        e = CardexEngine()
        e.load_opening_positions(pd.DataFrame([opening()]))
        process_events(engine=e, events=events([action(date='1404/10/01')]))
        self.assertEqual(e.get_closing_positions('1405/03/31').contract_size.tolist(), [1000])

    def test_duplicate_and_rollback(self):
        e = CardexEngine()
        e.load_opening_positions(pd.DataFrame([opening(), opening(portfolio_id=26)]))
        payload = dict(action_id=4188, symbol='BASE', date='1404/12/27', previous_capital=1000, new_capital=1422)
        original = e.apply_event
        def fail(row, *args, **kwargs):
            if row['portfolio_id'] == 26:
                raise RuntimeError('failure')
            return original(row, *args, **kwargs)
        with patch.object(e, 'apply_event', side_effect=fail):
            with self.assertRaises(RuntimeError):
                e.process_option_contract_adjustment(**payload)
        self.assertEqual(len(e.records), 2)
        self.assertEqual(e.get_closing_positions('1405/03/31').contract_size.tolist(), [1000, 1000])
        e.process_option_contract_adjustment(**payload)
        with self.assertRaises(ValueError):
            e.process_option_contract_adjustment(**payload)
        with self.assertRaises(ValueError):
            events([action(), action()])
