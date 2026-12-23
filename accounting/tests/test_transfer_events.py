import unittest
import pandas as pd
from accounting.services.event_processor import build_events, process_events
from accounting.services.cardex import CardexEngine
from test_transfers import position, transfer


def trade(kind, pid, volume, amount):
    row = position(pid)
    row.update(date='1404/11/01', type=kind, volume=volume,
               debtor=amount if kind=='BUY' else 0,
               creditor=amount if kind=='SELL' else 0,
               description=kind, broker_id=1, broker='B')
    return row


class TransferEventTests(unittest.TestCase):
    def build(self, transfers, trades=None, actions=None):
        return build_events(
            trades_df=pd.DataFrame(trades if trades is not None else [trade('BUY',1,1,5)]),
            corporate_actions_df=pd.DataFrame(actions or []),
            transfers_df=pd.DataFrame(transfers),
            opening_date='1404/10/30', end_date='1404/11/30')

    def test_buy_transfer_sell(self):
        events = self.build([transfer(volume=4)], [trade('SELL',25,1,10),trade('BUY',1,1,5)])
        self.assertEqual([e.event_type.value for e in events], ['BUY','TRANSFER','SELL'])
        engine = CardexEngine()
        engine.load_opening_positions(pd.DataFrame([position()]))
        process_events(engine=engine, events=events)
        legs = engine.get_cardex().query("type in ['TRANSFER_IN','TRANSFER_OUT']")
        self.assertEqual(legs.cost_change.tolist(), [-15,15])
        self.assertEqual(engine.get_closing_positions('1404/11/30').total_cost.sum(),11)

    def test_range_and_order(self):
        events = self.build([transfer(transfer_id=3),transfer(transfer_id=2),transfer(transfer_id=4,date='1404/10/30'),transfer(transfer_id=5,date='1404/12/01')])
        self.assertEqual([e.payload['transfer_id'] for e in events if e.event_type=='TRANSFER'],[2,3])

    def test_duplicate_ids(self):
        with self.assertRaisesRegex(ValueError,'Duplicate transfer'):
            self.build([transfer(),transfer()])

    def test_same_day_rights_registration(self):
        with self.assertRaisesRegex(ValueError,'Ambiguous same-day rights transfer'):
            self.build([transfer(symbol='اخابرح',asset_type='RIGHTS',asset_type_id=2)],actions=[dict(id=42,symbol='اخابر',date='1404/10/01',underwriting_end_date='1404/11/01',registration_date='1404/11/01',contribution=100,reserve=0,previous_capital=100)])

    def test_empty_transfers(self):
        events = build_events(trades_df=pd.DataFrame([trade('BUY',1,1,5)]), corporate_actions_df=pd.DataFrame(), transfers_df=pd.DataFrame(columns=transfer().keys()), opening_date='1404/10/30',end_date='1404/11/30')
        self.assertEqual(len(events),1)
