"""Close option positions from broker settlements or contract expiry."""

import re
from contextlib import contextmanager

from accounting.models import EventType, Position

SETTLEMENT_TYPES = {
    1: EventType.OPTION_CASH_SETTLEMENT,
    2: EventType.OPTION_PHYSICAL_EXERCISE,
    3: EventType.OPTION_DEFAULT,
}
DESCRIPTION = {
    EventType.OPTION_CASH_SETTLEMENT: "تسویه نقدی اختیار",
    EventType.OPTION_PHYSICAL_EXERCISE: "اعمال فیزیکی اختیار",
    EventType.OPTION_DEFAULT: "نکول اختیار",
    EventType.OPTION_EXPIRATION: "انقضای بدون تسویه اختیار",
}
SYMBOL_TRANSLATION = str.maketrans("یک", "يك")


def symbol_key(symbol):
    if not isinstance(symbol, str) or not symbol.strip():
        raise ValueError(f"Invalid option symbol: {symbol!r}")
    return symbol.strip().translate(SYMBOL_TRANSLATION)


def validate_date(date):
    if not isinstance(date, str) or not re.fullmatch(
        r"[0-9]{4}/(0[1-9]|1[0-2])/(0[1-9]|[12][0-9]|3[01])", date
    ):
        raise ValueError(f"Expected a Jalali date in YYYY/MM/DD format: {date!r}")


def integer(value, field, minimum):
    try:
        converted = int(value)
        if isinstance(value, bool) or converted < minimum:
            raise ValueError
        if not isinstance(value, str) and value != converted:
            raise ValueError
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"Invalid settlement {field}: {value!r}") from exc
    return converted


def prepare_option_settlements(settlements_df, instruments_df=None):
    if settlements_df.empty:
        return []
    required = {
        "date", "portfolio_id", "broker_id", "broker", "symbol", "base_symbol",
        "type", "option_type", "exercise_type", "contract_size", "volume", "value",
    }
    missing = required - set(settlements_df.columns)
    if missing:
        raise ValueError(f"Missing option settlement columns: {sorted(missing)}")

    instrument_columns = ["symbol", "base_symbol", "market_id", "market",
                          "asset_type_id", "asset_type"]
    instruments = {}
    if instruments_df is not None:
        for instrument in instruments_df[instrument_columns].to_dict("records"):
            instruments.setdefault(symbol_key(instrument["symbol"]), []).append(instrument)

    prepared = []
    seen = set()
    for raw in settlements_df.to_dict("records"):
        row = dict(raw)
        for field in ("portfolio_id", "broker_id", "type", "option_type",
                      "exercise_type", "contract_size", "volume", "value"):
            row[field] = integer(row[field], field, 0 if field == "value" else 1)
        validate_date(row["date"])
        if (row["type"] not in (1, 2) or row["option_type"] not in (1, 2)
                or row["exercise_type"] not in SETTLEMENT_TYPES):
            raise ValueError(f"Invalid option settlement codes: {row}")

        row["option_symbol_key"] = symbol_key(row["symbol"])
        base_key = symbol_key(row["base_symbol"])
        identity = tuple(row[field] for field in (
            "date", "portfolio_id", "broker_id", "option_symbol_key", "type", "exercise_type"
        ))
        if identity in seen:
            raise ValueError(f"Duplicate option settlement: {identity}")
        seen.add(identity)

        underlying = None
        if row["exercise_type"] == 2:
            matches = instruments.get(base_key, [])
            if len(matches) != 1:
                raise ValueError(f"Expected one underlying instrument: {row['base_symbol']}")
            instrument = matches[0]
            if instrument["asset_type"] not in {"STOCK", "FUND", "DEPOSIT_CERTIFICATE"}:
                raise ValueError(f"Unsupported exercise underlying: {instrument['asset_type']}")
            is_buy = row["type"] == row["option_type"]
            underlying = {
                **instrument,
                "date": row["date"],
                "portfolio_id": row["portfolio_id"],
                "broker_id": row["broker_id"],
                "broker": row["broker"],
                "side": 1,
                "contract_size": 1,
                "corporate_action_id": None,
                "type": (EventType.EXERCISE_BUY if is_buy else EventType.EXERCISE_SELL).value,
                "description": f"اعمال فیزیکی {row['symbol']}",
                "volume": row["volume"] * row["contract_size"],
                "debtor": row["value"] if is_buy else 0,
                "creditor": 0 if is_buy else row["value"],
                "source_option_symbol": row["symbol"],
            }
        prepared.append((row, underlying))
    return sorted(prepared, key=lambda item: (
        item[0]["date"], item[0]["portfolio_id"], item[0]["option_symbol_key"],
        item[0]["type"], item[0]["exercise_type"], item[0]["broker_id"],
    ))


def prepare_option_expirations(expirations_df):
    expiration_dates = {}
    for symbol, date in expirations_df[["symbol", "expiration_date"]].itertuples(
        index=False, name=None
    ):
        key = symbol_key(symbol)
        validate_date(date)
        previous = expiration_dates.setdefault(key, date)
        if previous != date:
            raise ValueError(f"Conflicting expiry dates for option {symbol}")
    return expiration_dates


@contextmanager
def _atomic_positions(engine, keys):
    positions = {
        key: Position(engine.positions[key].volume, engine.positions[key].total_cost)
        for key in keys if key in engine.positions
    }
    metadata = {key: engine.position_metadata[key] for key in keys
                if key in engine.position_metadata}
    record_count = len(engine.records)
    try:
        yield
    except Exception:
        for key in keys:
            engine.positions.pop(key, None)
            engine.position_metadata.pop(key, None)
        engine.positions.update(positions)
        engine.position_metadata.update(metadata)
        del engine.records[record_count:]
        raise


def _close_option(engine, key, *, date, kind, volume, value, broker_id=None, broker=None):
    position = engine.positions[key]
    metadata = engine.position_metadata[key]
    if volume > position.volume:
        raise ValueError(
            f"Cannot close {volume} contracts with {position.volume} open: {key}"
        )

    magnitude = (
        abs(position.total_cost) * volume + position.volume - 1
    ) // position.volume
    is_long = key[4] == 1
    allocated_cost = magnitude if is_long else -magnitude
    cash = 0 if kind == EventType.OPTION_PHYSICAL_EXERCISE else value
    debtor, creditor = (0, cash) if is_long else (cash, 0)
    engine.apply_event(
        {
            **metadata,
            "date": date,
            "type": kind.value,
            "description": f"{DESCRIPTION[kind]} {metadata['symbol']}",
            "volume": volume,
            "underlying_volume": volume * int(metadata["contract_size"]),
            "debtor": debtor,
            "creditor": creditor,
            "settlement_value": value,
            "broker_id": broker_id,
            "broker": broker,
        },
        -volume,
        -allocated_cost,
        sold_cost=allocated_cost,
        realized_pnl=creditor - debtor - allocated_cost,
    )


def process_option_settlement(engine, row, underlying=None):
    keys = [
        key for key, position in engine.positions.items()
        if key[0] == row["portfolio_id"] and key[2] == "OPTION"
        and position.volume > 0 and symbol_key(key[3]) == row["option_symbol_key"]
    ]
    if len(keys) != 1 or keys[0][4] != row["type"]:
        raise ValueError(f"No unique open option position for settlement: {row['symbol']}")
    key = keys[0]
    metadata = engine.position_metadata[key]
    if (metadata["contract_size"] != row["contract_size"]
            or symbol_key(metadata["base_symbol"]) != symbol_key(row["base_symbol"])):
        raise ValueError(f"Settlement metadata differs from open position: {row['symbol']}")
    kind = SETTLEMENT_TYPES[row["exercise_type"]]
    if (kind == EventType.OPTION_PHYSICAL_EXERCISE) != (underlying is not None):
        raise ValueError(f"Invalid underlying leg for {kind}")

    affected = [key]
    if underlying is not None:
        underlying = {**underlying, "portfolio": metadata["portfolio"],
                      "source_option_symbol": metadata["symbol"]}
        affected.append(engine.get_position_key(underlying))
    with _atomic_positions(engine, affected):
        _close_option(
            engine, key, date=row["date"], kind=kind, volume=row["volume"],
            value=row["value"], broker_id=row["broker_id"], broker=row["broker"],
        )
        if underlying is not None:
            engine.process_trade(underlying)


def process_option_expiration(engine, *, date, symbol):
    keys = [
        key for key, position in engine.positions.items()
        if key[2] == "OPTION" and position.volume > 0 and symbol_key(key[3]) == symbol
    ]
    with _atomic_positions(engine, keys):
        for key in keys:
            _close_option(
                engine, key, date=date, kind=EventType.OPTION_EXPIRATION,
                volume=engine.positions[key].volume, value=0,
            )
