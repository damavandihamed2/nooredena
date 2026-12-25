"""Capital-increase adjustments for open option contracts."""

from accounting.models import EventType, Position


def _positive_integer(value, field):
    try:
        result = int(value)
        if isinstance(value, bool) or result != value or result <= 0:
            raise ValueError
    except (ValueError, TypeError, OverflowError) as exc:
        raise ValueError(f"Invalid positive integer: {field}={value!r}") from exc
    return result


def calculate_adjusted_contract_size(contract_size, previous_capital, new_capital):
    size = _positive_integer(contract_size, "contract_size")
    previous = _positive_integer(previous_capital, "previous_capital")
    new = _positive_integer(new_capital, "new_capital")
    if new <= previous:
        raise ValueError("New capital must exceed previous capital")
    quotient, remainder = divmod(size * new, previous)
    return quotient + int(2 * remainder >= previous)


def process_option_contract_adjustment(engine, *, action_id, symbol, date,
                                       previous_capital, new_capital):
    action_id = _positive_integer(action_id, "action_id")
    if action_id in engine.adjusted_option_actions:
        raise ValueError(f"Duplicate option adjustment: {action_id}")
    # Validate the ratio even if no position is currently open.
    calculate_adjusted_contract_size(1, previous_capital, new_capital)
    rows = {}
    for key, position in engine.positions.items():
        if key[2] != "OPTION" or position.volume <= 0:
            continue
        metadata = engine.position_metadata[key]
        if metadata["base_symbol"] != symbol:
            continue
        old_size = _positive_integer(metadata["contract_size"], "contract_size")
        new_size = calculate_adjusted_contract_size(old_size, previous_capital, new_capital)
        rows[key] = {
            **metadata,
            "date": date,
            "type": EventType.OPTION_CONTRACT_ADJUSTMENT.value,
            "description": f"تعدیل اندازه قرارداد {metadata['symbol']}: {old_size} → {new_size}",
            "source_corporate_action_id": action_id,
            "previous_contract_size": old_size,
            "contract_size": new_size,
            "underlying_volume_change": position.volume * (new_size - old_size),
            "underlying_volume": 0,
            "volume": 0,
            "broker_id": None,
            "broker": None,
            "debtor": 0,
            "creditor": 0,
        }
    old_positions = {k: Position(engine.positions[k].volume, engine.positions[k].total_cost) for k in rows}
    old_metadata = {k: engine.position_metadata[k].copy() for k in rows}
    record_count = len(engine.records)
    try:
        for row in rows.values():
            engine.apply_event(row, 0, 0, realized_pnl=0)
    except Exception:
        engine.positions.update(old_positions)
        engine.position_metadata.update(old_metadata)
        del engine.records[record_count:]
        raise
    engine.adjusted_option_actions.add(action_id)
