import unittest

import pandas as pd

from accounting.services.cardex import CardexEngine
from accounting.services.event_processor import build_events, process_events
from test_option_opening import opening
from test_option_trades import option
from test_transfer_events import trade


EXPIRY = "1404/11/01"
INSTRUMENTS = pd.DataFrame([{
    "symbol": "BASE", "base_symbol": "BASE", "market_id": 1, "market": "TSE",
    "asset_type_id": 1, "asset_type": "STOCK",
}])


def settlement(**overrides):
    return dict({
        "date": EXPIRY, "portfolio_id": 1, "broker_id": "1", "broker": "B",
        "symbol": "OPT1", "base_symbol": "BASE", "type": 2, "option_type": 1,
        "exercise_type": 1, "contract_size": 1000, "volume": 1, "value": 20,
    }, **overrides)


def events(*rows, expirations=None, trades=None):
    if expirations is None:
        expirations = pd.DataFrame([{"symbol": "OPT1", "expiration_date": EXPIRY}])
    return build_events(
        trades_df=pd.DataFrame(columns=trade("BUY", 1, 1, 5).keys()),
        corporate_actions_df=pd.DataFrame(),
        opening_date="1404/10/30",
        end_date=EXPIRY,
        option_settlements_df=pd.DataFrame(rows),
        option_expirations_df=expirations,
        option_trades_df=trades,
        instruments_df=INSTRUMENTS,
    )


class OptionSettlementTests(unittest.TestCase):
    def make_engine(self, *, side=2, with_stock=False):
        rows = [opening(side=side, volume=3, total_cost=100 if side == 1 else -100)]
        if with_stock:
            rows.append(opening(
                asset_type="STOCK", asset_type_id=1, side=1, symbol="BASE",
                volume=1000, total_cost=10, contract_size=1,
            ))
        engine = CardexEngine()
        engine.load_opening_positions(pd.DataFrame(rows))
        return engine

    def test_cash_default_and_expiry_for_both_sides(self):
        for side, sign in ((1, 1), (2, -1)):
            with self.subTest(side=side):
                engine = self.make_engine(side=side)
                process_events(engine=engine, events=events(
                    settlement(type=side, exercise_type=3, value=45),
                    settlement(type=side, exercise_type=1, value=20),
                ))
                rows = engine.get_cardex().iloc[1:]
                self.assertEqual(rows.type.tolist(), [
                    "OPTION_CASH_SETTLEMENT", "OPTION_DEFAULT", "OPTION_EXPIRATION",
                ])
                self.assertEqual(rows.sold_cost.tolist(), [34 * sign, 33 * sign, 33 * sign])
                self.assertEqual(rows.realized_pnl.tolist(), [-14 * sign, 12 * sign, -33 * sign])
                self.assertEqual(rows.settlement_value.tolist(), [20, 45, 0])
                self.assertEqual(rows.balance_volume.tolist(), [2, 1, 0])
                self.assertEqual(rows.total_cost.iloc[-1], 0)
                self.assertTrue(engine.get_closing_positions(EXPIRY).empty)

    def test_all_physical_directions(self):
        for side, option_type in ((1, 1), (1, 2), (2, 1), (2, 2)):
            with self.subTest(side=side, option_type=option_type):
                is_buy = side == option_type
                engine = self.make_engine(side=side, with_stock=not is_buy)
                process_events(engine=engine, events=events(
                    settlement(type=side, option_type=option_type, exercise_type=2, value=500),
                ))
                rows = engine.get_cardex().tail(3)
                self.assertEqual(rows.type.tolist(), [
                    "OPTION_PHYSICAL_EXERCISE",
                    "EXERCISE_BUY" if is_buy else "EXERCISE_SELL",
                    "OPTION_EXPIRATION",
                ])
                self.assertEqual(rows.iloc[1].volume, 1000)
                self.assertEqual(rows.debtor.sum(), 500 if is_buy else 0)
                self.assertEqual(rows.creditor.sum(), 0 if is_buy else 500)
                self.assertEqual(rows.iloc[0].realized_pnl, -34 if side == 1 else 34)

    def test_expiry_runs_after_trade_physical_and_default(self):
        engine = self.make_engine(with_stock=True)
        process_events(engine=engine, events=events(
            settlement(exercise_type=3), settlement(exercise_type=2),
            trades=pd.DataFrame([option("BUY", 1, 15)]),
        ))
        rows = engine.get_cardex()
        self.assertEqual(rows.type.tolist()[-4:], [
            "BUY_TO_CLOSE", "OPTION_PHYSICAL_EXERCISE", "EXERCISE_SELL", "OPTION_DEFAULT",
        ])
        self.assertTrue(engine.get_closing_positions(EXPIRY).empty)

    def test_failed_underlying_sale_rolls_back_option_close(self):
        engine = self.make_engine()
        before = engine.get_cardex().copy()
        with self.assertRaises(RuntimeError) as raised:
            process_events(engine=engine, events=events(settlement(exercise_type=2)))
        self.assertIn("Insufficient position", str(raised.exception.__cause__))
        pd.testing.assert_frame_equal(before, engine.get_cardex())
        self.assertEqual(len(engine.positions), 1)
        self.assertEqual(engine.get_closing_positions(EXPIRY).volume.tolist(), [3])

    def test_expiry_only_future_and_oversettlement(self):
        engine = self.make_engine()
        process_events(engine=engine, events=events())
        self.assertEqual(engine.get_cardex().realized_pnl.iloc[-1], 100)
        engine = self.make_engine()
        future = pd.DataFrame([{"symbol": "OPT1", "expiration_date": "1404/11/02"}])
        process_events(engine=engine, events=events(expirations=future))
        self.assertEqual(len(engine.records), 1)
        with self.assertRaises(RuntimeError) as raised:
            process_events(engine=engine, events=events(settlement(volume=4)))
        self.assertIn("Cannot close 4 contracts with 3 open", str(raised.exception.__cause__))
        self.assertEqual(len(engine.records), 1)

    def test_expiry_coverage_validation(self):
        unrelated = pd.DataFrame([{"symbol": "OPT2", "expiration_date": EXPIRY}])
        with self.assertRaisesRegex(ValueError, "Missing expiration date"):
            events(settlement(), expirations=unrelated)
