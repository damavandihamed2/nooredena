"""Validation and accounting for daily aggregated option trades."""
import pandas as pd

from accounting.models import EventType, Position, MARKET_GROUPS


def validate_trade(row):
    required = ('date', 'portfolio_id', 'portfolio', 'broker_id', 'broker',
                'market_id', 'market', 'asset_type_id', 'asset_type', 'symbol',
                'base_symbol', 'type', 'option_type_id', 'contract_size',
                'underlying_volume', 'volume', 'debtor', 'creditor')
    for field in required:
        if field not in row or pd.isna(row[field]):
            raise ValueError(f'Missing option trade field: {field}')
    for field in ('portfolio_id', 'broker_id', 'market_id', 'asset_type_id',
                  'option_type_id', 'contract_size', 'underlying_volume',
                  'volume', 'debtor', 'creditor'):
        if int(row[field]) != row[field]:
            raise ValueError(f'Non-integer option trade field: {field}')
    if (row['asset_type'] != 'OPTION' or row['asset_type_id'] != 7
            or row['option_type_id'] not in (1, 2)
            or row['market'] not in MARKET_GROUPS
            or row['type'] not in ('BUY', 'SELL')):
        raise ValueError('Invalid option trade metadata')
    if (row['volume'] <= 0 or row['contract_size'] <= 0
            or int(row['volume']) * int(row['contract_size']) != row['underlying_volume']):
        raise ValueError('Invalid option trade volume or contract size')
    if (min(row['debtor'], row['creditor']) < 0
            or row['creditor' if row['type'] == 'BUY' else 'debtor'] != 0):
        raise ValueError('Invalid option trade cash amounts')


def prepare_option_trades(
    option_trades_df: pd.DataFrame,
) -> pd.DataFrame:

    trades = option_trades_df.copy()

    integer_columns = [
        "portfolio_id",
        "broker_id",
        "market_id",
        "asset_type_id",
        "option_type_id",
        "contract_size",
        "underlying_volume",
        "volume",
        "debtor",
        "creditor",
    ]

    for column in integer_columns:
        try:
            trades[column] = pd.array(
                [
                    int(value) if isinstance(value, str) else value
                    for value in trades[column]
                ],
                dtype="Int64",
            )

        except (ValueError, TypeError, OverflowError) as exc:
            raise ValueError(
                f"Invalid integer option trade column: {column}"
            ) from exc

    for row in trades.to_dict("records"):
        validate_trade(row)

    trade_key = [
        "date",
        "portfolio_id",
        "broker_id",
        "symbol",
        "type",
    ]

    if trades.duplicated(subset=trade_key).any():
        raise ValueError("Duplicate aggregated option trade")

    return trades


def position_keys(engine, row):
    base = {**row, 'corporate_action_id': None}
    return tuple(engine.get_position_key({**base, 'side': side}) for side in (1, 2))


def active_side(engine, row):
    keys = position_keys(engine, row)
    # Reject ambiguous market groups rather than accidentally opening a new position.
    active = [key for key, pos in engine.positions.items()
              if pos.volume > 0 and key[0] == int(row['portfolio_id'])
              and key[2:4] == ('OPTION', row['symbol'])]
    if len(active) > 1 or any(key not in keys for key in active):
        raise ValueError(f'Ambiguous option position: {row["symbol"]}')
    return active[0][4] if active else None


def process_option_trade(engine, row):
    validate_trade(row)
    row = {**row, 'corporate_action_id': None}
    keys = position_keys(engine, row)
    current_side = active_side(engine, row)
    is_buy = row['type'] == 'BUY'
    opening_side = 1 if is_buy else 2
    opposite_side = 2 if is_buy else 1
    volume = int(row['volume'])
    amount = int(row['debtor' if is_buy else 'creditor'])
    size = int(row['contract_size'])
    if current_side is not None:
        metadata = engine.position_metadata[keys[current_side - 1]]
        if metadata['contract_size'] != size or metadata['base_symbol'] != row['base_symbol']:
            raise ValueError(f'Option metadata changed; adjustment required: {row["symbol"]}')
    close_position = engine.positions.get(keys[opposite_side - 1], Position())
    close_volume = min(volume, close_position.volume)
    close_amount = amount * close_volume // volume
    open_volume = volume - close_volume
    open_amount = amount - close_amount

    def leg(side, qty, cash, kind):
        return {**row, 'side': side, 'volume': qty, 'underlying_volume': qty * size,
                'type': kind.value, 'debtor': cash if is_buy else 0,
                'creditor': 0 if is_buy else cash,
                'description': f'{"خرید" if is_buy else "فروش"} {qty:,} قرارداد {row["symbol"]} — {kind.value}'}

    # Snapshot only the two affected keys for atomic reversal.
    old_positions = {k: Position(engine.positions[k].volume, engine.positions[k].total_cost)
                     for k in keys if k in engine.positions}
    old_metadata = {k: engine.position_metadata[k].copy() for k in keys if k in engine.position_metadata}
    count = len(engine.records)
    try:
        if close_volume:
            # Round absolute allocated carrying cost upward, preserving its sign.
            allocated = (abs(close_position.total_cost) * close_volume + close_position.volume - 1) // close_position.volume
            signed_cost = allocated if opposite_side == 1 else -allocated
            pnl = close_amount - allocated if opposite_side == 1 else allocated - close_amount
            kind = EventType.BUY_TO_CLOSE if is_buy else EventType.SELL_TO_CLOSE
            engine.apply_event(leg(opposite_side, close_volume, close_amount, kind),
                               -close_volume, -signed_cost, sold_cost=signed_cost, realized_pnl=pnl)
        if open_volume:
            kind = EventType.BUY_TO_OPEN if is_buy else EventType.SELL_TO_OPEN
            engine.apply_event(leg(opening_side, open_volume, open_amount, kind),
                               open_volume, open_amount if is_buy else -open_amount)
    except Exception:
        for key in keys:
            engine.positions.pop(key, None)
            engine.position_metadata.pop(key, None)
        engine.positions.update(old_positions)
        engine.position_metadata.update(old_metadata)
        del engine.records[count:]
        raise


def process_option_trade_group(engine, rows):
    # Direction is frozen before the first trade of the group.
    for row in rows:
        validate_trade(row)
    side = active_side(engine, rows[0])
    first = 'SELL' if side == 1 else 'BUY'
    for row in sorted(rows, key=lambda r: (r['type'] != first, int(r['broker_id']))):
        engine.process_option_trade(row)
