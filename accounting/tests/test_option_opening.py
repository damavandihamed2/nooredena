import unittest
import pandas as pd
from accounting.services.cardex import CardexEngine


def opening(**kwargs):
    return dict(dict(date='1404/10/30', portfolio_id=1, portfolio='P1',
                     market_id=1, market='TSE', asset_type_id=7, asset_type='OPTION',
                     symbol='OPT1', base_symbol='BASE', side=2, volume=1255,
                     total_cost=-181537000, contract_size=1000,
                     corporate_action_id=None), **kwargs)


class OptionOpeningTests(unittest.TestCase):
    def test_mixed_opening(self):
        engine = CardexEngine()
        rows = [opening(), opening(side=1, volume=5, total_cost=100),
                opening(asset_type='STOCK', asset_type_id=1, symbol='BASE',
                        side=1, volume=10, total_cost=500, contract_size=1)]
        engine.load_opening_positions(pd.DataFrame(rows))
        cardex = engine.get_cardex()
        self.assertEqual(cardex.total_cost.tolist(), [-181537000, 100, 500])
        self.assertEqual(cardex.balance_volume.tolist(), [1255, 5, 10])
        self.assertEqual(cardex.type.tolist(), ['OPENING'] * 3)
        self.assertTrue(cardex.realized_pnl.isna().all())
        self.assertTrue(cardex.debtor.eq(0).all())
        self.assertTrue(cardex.creditor.eq(0).all())
        self.assertAlmostEqual(cardex.iloc[0].avg_cost, -181537000 / 1255)
        closing = engine.get_closing_positions('1404/10/30')
        self.assertEqual(closing.total_cost.tolist(), [-181537000, 100, 500])
        self.assertEqual(closing.contract_size.tolist(), [1000, 1000, 1])

    def test_invalid_opening(self):
        for row in (opening(total_cost=10), opening(side=1), opening(side=3),
                    opening(asset_type='STOCK', asset_type_id=1),
                    opening(volume=0), opening(contract_size=0)):
            with self.subTest(row=row):
                engine = CardexEngine()
                with self.assertRaises(ValueError):
                    engine.load_opening_positions(pd.DataFrame([row]))
                self.assertFalse(engine.positions)
                self.assertFalse(engine.records)

    def test_zero_cost_short(self):
        engine = CardexEngine()
        engine.load_opening_positions(pd.DataFrame([opening(total_cost=0)]))
        self.assertEqual(engine.get_cardex().iloc[0].total_cost, 0)

    def test_option_trade_not_silently_processed(self):
        engine = CardexEngine()
        with self.assertRaises(NotImplementedError):
            engine.process_trade(opening(side=1, total_cost=100, type='BUY'))
        self.assertFalse(engine.positions)
