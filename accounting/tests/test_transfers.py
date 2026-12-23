import unittest
from unittest.mock import patch
import pandas as pd
from accounting.services.cardex import CardexEngine


def position(pid=1, volume=3, cost=10, asset_type='STOCK', asset_type_id=1, action=None, symbol='اخابر'):
    return dict(date='1404/10/30', portfolio_id=pid, portfolio=f'P{pid}', market_id=1,
                market='TSE', asset_type_id=asset_type_id, asset_type=asset_type,
                symbol=symbol, base_symbol='اخابر', side=1, contract_size=1,
                corporate_action_id=action, volume=volume, total_cost=cost)


def transfer(**kwargs):
    return dict(dict(transfer_id=1, date='1404/11/01', symbol='اخابر', asset_type_id=1,
                     asset_type='STOCK', source_portfolio_id=1, source_portfolio='P1',
                     destination_portfolio_id=25, destination_portfolio='P25', volume=1), **kwargs)


class TransferTests(unittest.TestCase):
    def engine(self, *rows):
        e = CardexEngine()
        e.load_opening_positions(pd.DataFrame(rows or (position(),)))
        return e

    def test_partial_rounding_and_new_destination(self):
        e = self.engine()
        e.process_transfer(transfer())
        legs = e.get_cardex().tail(2)
        self.assertEqual(legs.cost_change.tolist(), [-4, 4])
        self.assertEqual(legs.volume_change.tolist(), [-1, 1])
        self.assertEqual(legs.source_transfer_id.tolist(), [1, 1])
        self.assertTrue(legs.realized_pnl.isna().all())
        self.assertTrue(legs.sold_cost.isna().all())
        self.assertEqual(int(legs.debtor.sum()+legs.creditor.sum()), 0)
        self.assertEqual(e.get_closing_positions('1404/11/01').total_cost.sum(), 10)

    def test_full_existing_destination(self):
        e = self.engine(position(), position(25, 2, 8))
        e.process_transfer(transfer(volume=3))
        closing = e.get_closing_positions('1404/11/01')
        self.assertEqual(len(closing), 1)
        self.assertEqual(closing.iloc[0].volume, 5)
        self.assertEqual(closing.iloc[0].total_cost, 18)

    def test_rights_metadata_and_subscription(self):
        e = self.engine(position(asset_type='RIGHTS', asset_type_id=2, action=42, symbol='اخابرح'))
        e.process_transfer(transfer(asset_type='RIGHTS', asset_type_id=2, symbol='اخابرح'))
        e.process_rights_subscription(action_id=42, date='1404/11/02')
        closing = e.get_closing_positions('1404/11/02')
        self.assertTrue(closing.asset_type.eq('SUBSCRIBED_RIGHTS').all())
        self.assertEqual(closing.total_cost.sum(), 3010)

    def test_invalid_transfers_do_not_mutate(self):
        e = self.engine()
        before = e.get_cardex()
        for row in (transfer(volume=4), transfer(volume=0), transfer(destination_portfolio_id=1), transfer(symbol='missing')):
            with self.assertRaises(ValueError):
                e.process_transfer(row)
            pd.testing.assert_frame_equal(before, e.get_cardex())
        e.process_transfer(transfer())
        with self.assertRaises(ValueError):
            e.process_transfer(transfer())

    def test_ambiguous_rights(self):
        e = self.engine(*(position(asset_type='RIGHTS', asset_type_id=2, action=a, symbol='اخابرح') for a in (42,43)))
        with self.assertRaises(ValueError):
            e.process_transfer(transfer(asset_type='RIGHTS', asset_type_id=2, symbol='اخابرح'))

    def test_rollback_second_leg(self):
        e = self.engine()
        before = e.get_cardex()
        original = e.apply_event
        def fail(row, *args):
            if row['type'] == 'TRANSFER_IN':
                raise RuntimeError('simulated failure')
            return original(row, *args)
        with patch.object(e, 'apply_event', side_effect=fail):
            with self.assertRaises(RuntimeError):
                e.process_transfer(transfer())
        pd.testing.assert_frame_equal(before, e.get_cardex())
        self.assertEqual(len(e.positions), 1)
        self.assertEqual(next(iter(e.positions.values())).volume, 3)
        self.assertFalse(e.processed_transfers)
        e.process_transfer(transfer())

if __name__ == '__main__':
    unittest.main()
