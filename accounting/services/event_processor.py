from dataclasses import dataclass
from enum import StrEnum

import pandas as pd

from accounting.services.cardex import CardexEngine
from accounting.services.option_settlements import (
    prepare_option_expirations,
    prepare_option_settlements,
    process_option_expiration,
    process_option_settlement,
    symbol_key,
)
from accounting.services.option_trades import prepare_option_trades, process_option_trade_group


class ProcessingEventType(StrEnum):

    BUY = "BUY"
    SELL = "SELL"
    TRANSFER = "TRANSFER"
    OPTION_TRADES = "OPTION_TRADES"
    OPTION_SETTLEMENT = "OPTION_SETTLEMENT"
    OPTION_EXPIRATION = "OPTION_EXPIRATION"
    OPTION_CONTRACT_ADJUSTMENT = "OPTION_CONTRACT_ADJUSTMENT"
    OPTION_CASH_SETTLEMENT = "OPTION_CASH_SETTLEMENT"

    EXERCISE_BUY = "EXERCISE_BUY"
    EXERCISE_SELL = "EXERCISE_SELL"

    CAPITAL_ALLOCATION = "CAPITAL_ALLOCATION"
    RIGHTS_SUBSCRIPTION = "RIGHTS_SUBSCRIPTION"
    CAPITAL_REGISTRATION = "CAPITAL_REGISTRATION"


EVENT_PRIORITY = {
    ProcessingEventType.CAPITAL_REGISTRATION: 10,
    ProcessingEventType.OPTION_CONTRACT_ADJUSTMENT: 14,
    ProcessingEventType.OPTION_TRADES: 15,
    ProcessingEventType.BUY: 20,
    ProcessingEventType.EXERCISE_BUY: 30,
    ProcessingEventType.TRANSFER: 35,
    ProcessingEventType.SELL: 40,
    ProcessingEventType.EXERCISE_SELL: 50,
    ProcessingEventType.CAPITAL_ALLOCATION: 60,
    ProcessingEventType.RIGHTS_SUBSCRIPTION: 70,
    ProcessingEventType.OPTION_SETTLEMENT: 75,
    ProcessingEventType.OPTION_EXPIRATION: 90,
    ProcessingEventType.OPTION_CASH_SETTLEMENT: 13,
}


@dataclass(frozen=True, slots=True)
class ProcessingEvent:

    date: str
    event_type: ProcessingEventType
    priority: int
    sequence: int
    payload: dict


def build_events(
    *,
    trades_df: pd.DataFrame,
    corporate_actions_df: pd.DataFrame,
    opening_date: str,
    end_date: str,
    transfers_df: pd.DataFrame | None = None,
    option_trades_df: pd.DataFrame | None = None,
    option_settlements_df: pd.DataFrame | None = None,
    option_expirations_df: pd.DataFrame | None = None,
    instruments_df: pd.DataFrame | None = None,
) -> list[ProcessingEvent]:
    required_trade_columns = {
        "date",
        "portfolio_id",
        "portfolio",
        "market_id",
        "market",
        "asset_type_id",
        "asset_type",
        "symbol",
        "base_symbol",
        "side",
        "contract_size",
        "corporate_action_id",
        "type",
        "description",
        "broker_id",
        "broker",
        "volume",
        "debtor",
        "creditor",
    }

    missing_columns = (
            required_trade_columns
            - set(trades_df.columns)
    )

    if missing_columns:
        raise ValueError(
            "Invalid trades schema. "
            f"Missing columns: {sorted(missing_columns)}"
        )

    if opening_date > end_date:
        raise ValueError("Invalid date range")

    events: list[ProcessingEvent] = []

    def add_event(
        *,
        date: str,
        event_type: ProcessingEventType,
        payload: dict,
        priority: int | None = None,
    ) -> None:

        if not opening_date < date <= end_date:
            return

        events.append(
            ProcessingEvent(
                date=date,
                event_type=event_type,
                priority=(
                    EVENT_PRIORITY[event_type]
                    if priority is None
                    else priority
                ),
                sequence=len(events),
                payload=payload,
            )
        )

    # ---------------------------------
    # Trades and physical exercises
    # ---------------------------------

    for row in trades_df.to_dict("records"):

        event_type = ProcessingEventType(
            row["type"]
        )

        add_event(
            date=row["date"],
            event_type=event_type,
            payload=row,
        )

    if option_trades_df is not None:
        option_trades = prepare_option_trades(option_trades_df)
        for (date, _, _), group in option_trades.groupby(
            ["date", "portfolio_id", "symbol"], sort=True
        ):
            if group["contract_size"].nunique() != 1 or group["market"].nunique() != 1 or group["base_symbol"].nunique() != 1:
                raise ValueError("Conflicting same-day option metadata")
            add_event(date=date, event_type=ProcessingEventType.OPTION_TRADES,
                      payload={"rows": group.to_dict("records")})

    settlements = []
    if option_settlements_df is not None:
        if trades_df["type"].isin(["EXERCISE_BUY", "EXERCISE_SELL"]).any():
            raise ValueError("Pass physical exercises through option_settlements_df only")
        settlements = prepare_option_settlements(option_settlements_df, instruments_df)
        for row, underlying in settlements:
            event_type = ProcessingEventType.OPTION_SETTLEMENT
            priority = None
            if int(row["exercise_type"]) == 1:
                event_type = ProcessingEventType.OPTION_CASH_SETTLEMENT
            elif underlying is not None:
                priority = EVENT_PRIORITY[
                    ProcessingEventType(underlying["type"])
                ]
            add_event(
                date=row["date"],
                event_type=event_type,
                payload={"row": row, "underlying": underlying},
                priority=priority,
            )

    if option_expirations_df is not None:
        expirations = prepare_option_expirations(option_expirations_df)
        for event in events:
            if event.event_type == ProcessingEventType.OPTION_TRADES:
                contract = symbol_key(event.payload["rows"][0]["symbol"])
            elif event.event_type in {
                    ProcessingEventType.OPTION_SETTLEMENT,
                    ProcessingEventType.OPTION_CASH_SETTLEMENT,
                }:
                contract = event.payload["row"]["option_symbol_key"]
            else:
                continue
            if contract not in expirations:
                raise ValueError(f"Missing expiration date: {contract}")
            if event.date > expirations[contract]:
                raise ValueError(f"Option event after expiration: {contract} on {event.date}")
        for symbol, date in expirations.items():
            add_event(
                date=date, event_type=ProcessingEventType.OPTION_EXPIRATION,
                payload={"date": date, "symbol": symbol},
            )

    # Transfers: one processing event, two ledger entries.
    if transfers_df is not None:
        required = {
            "transfer_id", "date", "symbol", "asset_type_id", "asset_type",
            "source_portfolio_id", "source_portfolio",
            "destination_portfolio_id", "destination_portfolio", "volume",
        }
        missing = required - set(transfers_df.columns)
        if missing:
            raise ValueError(f"Invalid transfer schema: {sorted(missing)}")
        if transfers_df[list(required)].isna().any().any():
            raise ValueError("Missing required transfer values")
        if not transfers_df["transfer_id"].is_unique:
            raise ValueError("Duplicate transfer IDs")
        for row in transfers_df.sort_values(["date", "transfer_id"]).to_dict("records"):
            add_event(
                date=row["date"],
                event_type=ProcessingEventType.TRANSFER,
                payload=row,
            )

    # ---------------------------------
    # Corporate actions
    # ---------------------------------

    adjustment_ids = set()
    adjustment_dates = set()
    for row in corporate_actions_df.to_dict("records"):

        action_id = int(row["id"])

        allocation_date = row["date"]

        subscription_date = row["underwriting_end_date"]

        registration_date = row["registration_date"]

        has_rights = int(row["contribution"]) > 0

        has_bonus = int(row["reserve"]) > 0

        # Validate corporate action dates

        if pd.isna(allocation_date):
            raise ValueError(
                f"Missing allocation date: {action_id}"
            )

        # Adjust options on the action date, independently of equity holdings
        # and of the source of the capital increase.
        if opening_date < allocation_date <= end_date:
            if action_id in adjustment_ids:
                raise ValueError(f"Duplicate option adjustment action: {action_id}")
            date_key = (allocation_date, row["symbol"])
            if date_key in adjustment_dates:
                raise ValueError(f"Ambiguous same-day capital increases: {date_key}")
            adjustment_ids.add(action_id)
            adjustment_dates.add(date_key)
            add_event(
                date=allocation_date,
                event_type=ProcessingEventType.OPTION_CONTRACT_ADJUSTMENT,
                payload={
                    "action_id": action_id,
                    "symbol": row["symbol"],
                    "date": allocation_date,
                    "previous_capital": row["previous_capital"],
                    "new_capital": row["new_capital"],
                },
            )

        if not has_rights and not has_bonus:
            continue

        if has_rights and pd.notna(subscription_date):

            if subscription_date <= allocation_date:
                raise ValueError(
                    f"Invalid subscription date: {action_id}"
                )

        if pd.notna(registration_date):

            if registration_date < allocation_date:
                raise ValueError(
                    f"Invalid registration date: {action_id}"
                )

            if has_rights and pd.isna(subscription_date):
                raise ValueError(
                    f"Missing subscription date: {action_id}"
                )

            if (
                has_rights
                and pd.notna(subscription_date)
                and registration_date < subscription_date
            ):
                raise ValueError(
                    f"Invalid corporate action dates: {action_id}"
                )

        # Capital allocation

        add_event(
            date=allocation_date,
            event_type=(
                ProcessingEventType.CAPITAL_ALLOCATION
            ),
            payload={
                "action_id": action_id,
                "symbol": row["symbol"],
                "date": allocation_date,
                "previous_capital": int(
                    row["previous_capital"]
                ),
                "reserve": int(row["reserve"]),
                "contribution": int(row["contribution"]),
            },
        )

        # Rights subscription

        if has_rights and pd.notna(subscription_date):

            same_day_registration = (
                pd.notna(registration_date)
                and subscription_date == registration_date
            )

            if same_day_registration:

                same_day_rights_trades = trades_df.loc[
                    trades_df["date"].eq(subscription_date)
                    & trades_df["asset_type"].eq("RIGHTS")
                    & trades_df["corporate_action_id"].eq(
                        action_id
                    )
                ]

                if not same_day_rights_trades.empty:
                    raise ValueError(
                        f"Ambiguous same-day rights trades "
                        f"for corporate action {action_id}"
                    )

                if (
                    opening_date < subscription_date <= end_date
                    and transfers_df is not None
                    and (
                        transfers_df["date"].eq(subscription_date)
                        & transfers_df["asset_type"].eq("RIGHTS")
                        & transfers_df["symbol"].eq(row["symbol"] + "ح")
                    ).any()
                ):
                    raise ValueError(
                        f"Ambiguous same-day rights transfer for corporate action {action_id}"
                    )

            add_event(
                date=subscription_date,
                event_type=(
                    ProcessingEventType.RIGHTS_SUBSCRIPTION
                ),
                priority=5 if same_day_registration else 70,
                payload={
                    "action_id": action_id,
                    "date": subscription_date,
                },
            )

        # Capital registration

        if pd.notna(registration_date):

            add_event(
                date=registration_date,
                event_type=(
                    ProcessingEventType.CAPITAL_REGISTRATION
                ),
                payload={
                    "action_id": action_id,
                    "date": registration_date,
                },
            )

    return sorted(
        events,
        key=lambda event: (
            event.date,
            event.priority,
            event.sequence,
        ),
    )


def process_events(
    *,
    engine: CardexEngine,
    events: list[ProcessingEvent],
) -> None:

    trade_types = {
        ProcessingEventType.BUY,
        ProcessingEventType.SELL,
        ProcessingEventType.EXERCISE_BUY,
        ProcessingEventType.EXERCISE_SELL,
    }

    for event in events:

        try:

            if event.event_type in trade_types:

                engine.process_trade(
                    row=event.payload,
                )

            elif event.event_type == ProcessingEventType.OPTION_CONTRACT_ADJUSTMENT:
                engine.process_option_contract_adjustment(**event.payload)

            elif event.event_type == ProcessingEventType.OPTION_TRADES:
                process_option_trade_group(engine, event.payload["rows"])

            elif event.event_type in {
                ProcessingEventType.OPTION_SETTLEMENT,
                ProcessingEventType.OPTION_CASH_SETTLEMENT,
            }:
                process_option_settlement(engine, **event.payload)

            elif event.event_type == ProcessingEventType.OPTION_EXPIRATION:
                process_option_expiration(engine, **event.payload)

            elif event.event_type == ProcessingEventType.TRANSFER:

                engine.process_transfer(row=event.payload)

            elif (
                event.event_type
                == ProcessingEventType.CAPITAL_ALLOCATION
            ):

                engine.process_capital_allocation(
                    **event.payload,
                )

            elif (
                event.event_type
                == ProcessingEventType.RIGHTS_SUBSCRIPTION
            ):

                engine.process_rights_subscription(
                    **event.payload,
                )

            elif (
                event.event_type
                == ProcessingEventType.CAPITAL_REGISTRATION
            ):

                engine.process_capital_registration(
                    **event.payload,
                )

            else:

                raise ValueError(
                    f"Unsupported event: {event.event_type}"
                )

        except Exception as exc:

            raise RuntimeError(
                f"Event processing failed | "
                f"date={event.date} | "
                f"type={event.event_type} | "
                f"payload={event.payload}"
            ) from exc




