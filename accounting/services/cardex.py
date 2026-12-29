import pandas as pd

from accounting.models import (
    Position,
    EventType,
    BUY_TYPES,
    SELL_TYPES,
    MARKET_GROUPS,
)
from accounting.services.corporate_actions import (
    SUBSCRIPTION_PRICE,
    calculate_capital_allocation,
)



class CardexEngine:

    def __init__(self):

        self.positions: dict[tuple, Position] = {}
        self.position_metadata: dict[tuple, dict] = {}
        self.records: list[dict] = []
        self.allocated_actions: set[int] = set()
        self.subscribed_actions: set[int] = set()
        self.registered_actions: set[int] = set()
        self.processed_transfers: set[int] = set()
        self.adjusted_option_actions: set[int] = set()


    @staticmethod
    def get_position_key(row: dict) -> tuple:

        corporate_action_id = row.get("corporate_action_id")

        if pd.isna(corporate_action_id):
            corporate_action_id = None
        else:
            corporate_action_id = int(corporate_action_id)

        return (
            int(row["portfolio_id"]),
            MARKET_GROUPS[row["market"]],
            row["asset_type"],
            row["symbol"],
            int(row["side"]),
            corporate_action_id,
        )


    def get_position(self, row: dict) -> Position:

        key = self.get_position_key(row)

        if key not in self.positions:
            self.positions[key] = Position()

        return self.positions[key]


    def apply_event(
        self,
        row: dict,
        volume_change: int,
        cost_change: int,
        sold_cost: int | None = None,
        realized_pnl: int | None = None,
    ) -> None:

        key = self.get_position_key(row)

        position = self.positions.get(key, Position())

        volume_change = int(volume_change)
        cost_change = int(cost_change)

        new_volume = position.volume + volume_change
        new_cost = position.total_cost + cost_change

        if new_volume < 0:
            raise ValueError(
                f"Negative position volume: "
                f"key={key}, date={row['date']}"
            )

        side = int(row["side"])
        is_option = row["asset_type"] == "OPTION"
        if side not in (1, 2) or (side == 2 and not is_option):
            raise ValueError(f"Unsupported position side: key={key}")

        if (side == 1 and new_cost < 0) or (side == 2 and new_cost > 0):
            raise ValueError(
                f"Invalid position cost sign: "
                f"key={key}, date={row['date']}"
            )

        if new_volume == 0 and new_cost != 0:
            raise ValueError(
                f"Zero volume with non-zero cost: "
                f"key={key}, date={row['date']}"
            )

        position.volume = new_volume
        position.total_cost = new_cost
        self.positions[key] = position

        metadata_columns = [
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
        ]

        self.position_metadata[key] = {
            column: row[column]
            for column in metadata_columns
        }

        record = {
            **row,
            "volume_change": volume_change,
            "cost_change": cost_change,
            "balance_volume": position.volume,
            "total_cost": position.total_cost,
            "avg_cost": position.avg_cost,
            "sold_cost": sold_cost,
            "realized_pnl": realized_pnl,
        }

        self.records.append(record)


    def load_opening_positions(
            self,
            opening_df: pd.DataFrame,
    ) -> None:

        for row in opening_df.to_dict("records"):

            key = self.get_position_key(row)

            if key in self.positions:
                raise ValueError(
                    f"Duplicate opening position: {key}"
                )

            volume = int(row["volume"])
            total_cost = int(row["total_cost"])

            if row["asset_type"] == "OPTION" and int(row["contract_size"]) <= 0:
                raise ValueError(f"Invalid option contract size: {key}")

            if volume <= 0:
                raise ValueError(
                    f"Invalid opening volume: {key}"
                )

            row.update({
                "type": EventType.OPENING.value,
                "description": "مانده ابتدای دوره",
                "broker_id": None,
                "broker": None,
                "debtor": 0,
                "creditor": 0,
            })

            self.apply_event(
                row=row,
                volume_change=volume,
                cost_change=total_cost,
            )


    def process_option_trade(self, row: dict) -> None:
        from accounting.services.option_trades import process_option_trade
        process_option_trade(self, row)

    def process_option_contract_adjustment(self, **payload) -> None:
        from accounting.services.option_adjustments import process_option_contract_adjustment
        process_option_contract_adjustment(self, **payload)

    def process_trade(self, row: dict) -> None:

        if row["asset_type"] == "OPTION":
            raise NotImplementedError("Option trade processing is not implemented yet")

        event_type = row["type"]
        volume = int(row["volume"])

        if volume <= 0:
            raise ValueError(
                f"Invalid trade volume: {row}"
            )

        if int(row["side"]) != 1:
            raise ValueError(
                "Short positions are not supported yet"
            )

        # The source provides net cash amounts, not gross execution prices.
        # Preserve physical exercise descriptions supplied by the normalizer.
        if event_type in (EventType.BUY, EventType.SELL):
            is_buy = event_type == EventType.BUY
            amount = int(row["debtor"] if is_buy else row["creditor"])
            if amount < 0:
                raise ValueError(f"Negative trade amount: {row}")

            action = "خرید" if is_buy else "فروش"
            unit = {
                "STOCK": "سهم",
                "RIGHTS": "حق تقدم",
                "FUND": "واحد",
                "DEPOSIT_CERTIFICATE": "گواهی",
            }.get(row["asset_type"], "واحد")

            # Round the displayed net unit amount to two decimals using
            # integer arithmetic; never use the display value for accounting.
            cents = (amount * 200 + volume) // (2 * volume)
            whole, fraction = divmod(cents, 100)
            unit_price = f"{whole:,}.{fraction:02d}".rstrip("0").rstrip(".") if fraction else f"{whole:,}"
            row = {
                **row,
                "description": (
                    f"{action} {volume:,} {unit} {row['symbol']} "
                    f"با میانگین مبلغ خالص {unit_price} ریال"
                ),
            }

        if event_type in BUY_TYPES:

            amount = int(row["debtor"])

            self.apply_event(
                row=row,
                volume_change=volume,
                cost_change=amount,
            )

        elif event_type in SELL_TYPES:

            position = self.get_position(row)

            if volume > position.volume:
                raise ValueError(
                    f"Insufficient position: "
                    f"portfolio_id={row['portfolio_id']}, "
                    f"symbol={row['symbol']}, "
                    f"asset_type={row['asset_type']}, "
                    f"date={row['date']}, "
                    f"balance={position.volume}, "
                    f"sell_volume={volume}"
                )

            amount = int(row["creditor"])

            if volume == position.volume:

                sold_cost = position.total_cost

            else:

                sold_cost = (
                    volume * position.total_cost
                    + position.volume - 1
                ) // position.volume

            realized_pnl = amount - sold_cost

            self.apply_event(
                row=row,
                volume_change=-volume,
                cost_change=-sold_cost,
                sold_cost=sold_cost,
                realized_pnl=realized_pnl,
            )

        else:

            raise ValueError(
                f"Unsupported trade type: {event_type}"
            )


    def process_transfer(self, row: dict) -> None:
        transfer_id = int(row["transfer_id"])
        source_id = int(row["source_portfolio_id"])
        destination_id = int(row["destination_portfolio_id"])
        asset_type_id = int(row["asset_type_id"])
        volume = int(row["volume"])
        symbol = row["symbol"]

        if transfer_id in self.processed_transfers:
            raise ValueError(f"Duplicate transfer: {transfer_id}")
        if volume <= 0 or volume != row["volume"]:
            raise ValueError(f"Invalid transfer volume: {transfer_id}")
        if source_id == destination_id:
            raise ValueError(f"Identical transfer portfolios: {transfer_id}")
        if pd.isna(row["destination_portfolio"]) or not row["destination_portfolio"]:
            raise ValueError(f"Missing destination portfolio: {transfer_id}")

        candidates = [
            key for key, position in self.positions.items()
            if key[0] == source_id
            and key[3] == symbol
            and key[4] == 1
            and position.volume > 0
            and int(self.position_metadata[key]["asset_type_id"]) == asset_type_id
        ]
        if len(candidates) != 1:
            raise ValueError(
                f"Expected one source position, found {len(candidates)}: "
                f"transfer_id={transfer_id}, portfolio_id={source_id}, "
                f"symbol={symbol}, asset_type_id={asset_type_id}"
            )

        source_key = candidates[0]
        source = self.positions[source_key]
        metadata = self.position_metadata[source_key]
        if metadata["asset_type"] != row["asset_type"]:
            raise ValueError(f"Asset type mismatch: {transfer_id}")
        if volume > source.volume:
            raise ValueError(
                f"Insufficient transfer position: transfer_id={transfer_id}, "
                f"balance={source.volume}, requested={volume}"
            )

        transfer_cost = (
            volume * source.total_cost + source.volume - 1
        ) // source.volume

        base_row = {
            **metadata,
            "date": row["date"],
            "volume": volume,
            "broker_id": None,
            "broker": None,
            "debtor": 0,
            "creditor": 0,
            "source_transfer_id": transfer_id,
        }
        out_row = {
            **base_row,
            "type": EventType.TRANSFER_OUT.value,
            "description": f"انتقال به {row['destination_portfolio']}",
        }
        in_row = {
            **base_row,
            "portfolio_id": destination_id,
            "portfolio": row["destination_portfolio"],
            "type": EventType.TRANSFER_IN.value,
            "description": f"انتقال از {metadata['portfolio']}",
        }
        destination_key = self.get_position_key(in_row)
        destination = self.positions.get(destination_key)
        if destination is not None and destination.volume > 0:
            existing = self.position_metadata[destination_key]
            for column in ("asset_type_id", "base_symbol", "contract_size"):
                if existing[column] != metadata[column]:
                    raise ValueError(
                        f"Destination metadata mismatch: {column}, "
                        f"transfer_id={transfer_id}"
                    )
            # Keep destination metadata for an existing position (market group
            # may contain more than one exchange).
            in_row.update(existing)
            in_row["portfolio"] = row["destination_portfolio"]

        # Snapshot only affected positions so the two legs are atomic in memory.
        keys = (source_key, destination_key)
        old_positions = {
            key: Position(self.positions[key].volume, self.positions[key].total_cost)
            for key in keys if key in self.positions
        }
        old_metadata = {
            key: self.position_metadata[key].copy()
            for key in keys if key in self.position_metadata
        }
        record_count = len(self.records)
        try:
            self.apply_event(out_row, -volume, -transfer_cost)
            self.apply_event(in_row, volume, transfer_cost)
        except Exception:
            for key in keys:
                if key in old_positions:
                    self.positions[key] = old_positions[key]
                else:
                    self.positions.pop(key, None)
                if key in old_metadata:
                    self.position_metadata[key] = old_metadata[key]
                else:
                    self.position_metadata.pop(key, None)
            del self.records[record_count:]
            raise

        self.processed_transfers.add(transfer_id)


    def get_cardex(self) -> pd.DataFrame:

        if not self.records:
            return pd.DataFrame()

        integer_columns = {
            "portfolio_id",
            "market_id",
            "asset_type_id",
            "side",
            "contract_size",
            "volume",
            "volume_change",
            "balance_volume",
            "debtor",
            "creditor",
            "cost_change",
            "total_cost",
            "sold_cost",
            "realized_pnl",
            "corporate_action_id",
            "source_corporate_action_id",
            "source_transfer_id",
            "underlying_volume",
            "previous_contract_size",
            "underlying_volume_change",
            "settlement_value",
            "option_type_id",
            "broker_id",
        }

        columns = dict.fromkeys(
            column
            for record in self.records
            for column in record
        )

        columns.setdefault("source_transfer_id", None)

        data = {}

        for column in columns:

            values = [
                record.get(column)
                for record in self.records
            ]

            if column in integer_columns:

                data[column] = pd.array(
                    values,
                    dtype="Int64",
                )

            else:

                data[column] = values

        return pd.DataFrame(data)


    def get_closing_positions(
        self,
        end_date: str,
    ) -> pd.DataFrame:

        records = []

        for key, position in self.positions.items():

            if position.volume == 0:
                continue

            record = {
                "date": end_date,
                **self.position_metadata[key],
                "volume": position.volume,
                "total_cost": position.total_cost,
                "avg_cost": position.avg_cost,
            }

            records.append(record)

        return pd.DataFrame(records)


    def process_capital_allocation(
        self,
        *,
        action_id: int,
        symbol: str,
        date: str,
        previous_capital: int,
        reserve: int,
        contribution: int,
    ) -> None:

        action_id = int(action_id)

        if action_id in self.allocated_actions:
            raise ValueError(
                f"Duplicate capital allocation: {action_id}"
            )

        eligible_keys = [
            key
            for key, position in self.positions.items()
            if (
                key[1] == "SECURITIES"
                and key[2] == "STOCK"
                and key[3] == symbol
                and key[4] == 1
                and position.volume > 0
            )
        ]

        for key in eligible_keys:

            position = self.positions[key]

            metadata = self.position_metadata[key]

            allocation = calculate_capital_allocation(
                volume=position.volume,
                total_cost=position.total_cost,
                previous_capital=previous_capital,
                reserve=reserve,
                contribution=contribution,
            )

            if (
                allocation.bonus_volume == 0
                and allocation.rights_volume == 0
            ):
                continue

            base_row = {
                **metadata,
                "date": date,
                "broker_id": None,
                "broker": None,
                "debtor": 0,
                "creditor": 0,
                "source_corporate_action_id": action_id,
            }

            # Adjust ordinary stock cost

            stock_cost_change = (
                allocation.stock_cost
                - position.total_cost
            )

            stock_row = {
                **base_row,
                "type": (
                    EventType.CAPITAL_COST_ADJUSTMENT.value
                ),
                "description": "تعدیل بها بابت افزایش سرمایه",
                "volume": 0,
            }

            self.apply_event(
                row=stock_row,
                volume_change=0,
                cost_change=stock_cost_change,
            )

            # Allocate bonus shares

            if allocation.bonus_volume > 0:

                bonus_row = {
                    **base_row,
                    "asset_type_id": 4,
                    "asset_type": "BONUS",
                    "symbol": symbol,
                    "base_symbol": symbol,
                    "corporate_action_id": action_id,
                    "type": EventType.BONUS_ALLOCATED.value,
                    "description": "تخصیص سهام جایزه",
                    "volume": allocation.bonus_volume,
                }

                self.apply_event(
                    row=bonus_row,
                    volume_change=allocation.bonus_volume,
                    cost_change=allocation.bonus_cost,
                )

            # Allocate subscription rights

            if allocation.rights_volume > 0:

                rights_row = {
                    **base_row,
                    "asset_type_id": 2,
                    "asset_type": "RIGHTS",
                    "symbol": f"{symbol}ح",
                    "base_symbol": symbol,
                    "corporate_action_id": action_id,
                    "type": EventType.RIGHTS_ALLOCATED.value,
                    "description": "تخصیص حق تقدم",
                    "volume": allocation.rights_volume,
                    "rights_cost_clamped": (
                        allocation.rights_cost_clamped
                    ),
                }

                self.apply_event(
                    row=rights_row,
                    volume_change=allocation.rights_volume,
                    cost_change=allocation.rights_cost,
                )

        self.allocated_actions.add(action_id)

    def process_rights_subscription(
        self,
        *,
        action_id: int,
        date: str,
    ) -> None:

        action_id = int(action_id)

        if action_id in self.subscribed_actions:
            raise ValueError(
                f"Duplicate rights subscription: {action_id}"
            )

        eligible_keys = [
            key
            for key, position in self.positions.items()
            if (
                self.position_metadata[key]["asset_type"]
                == "RIGHTS"
                and self.position_metadata[key]["corporate_action_id"]
                == action_id
                and position.volume > 0
            )
        ]

        for key in eligible_keys:

            position = self.positions[key]
            metadata = self.position_metadata[key]

            volume = int(position.volume)
            total_cost = int(position.total_cost)

            subscription_amount = (
                volume * SUBSCRIPTION_PRICE
            )

            subscribed_cost = (
                total_cost + subscription_amount
            )

            base_row = {
                **metadata,
                "date": date,
                "broker_id": None,
                "broker": None,
                "debtor": 0,
                "creditor": 0,
                "source_corporate_action_id": action_id,
            }

            # Remove existing rights

            rights_out_row = {
                **base_row,
                "type": (
                    EventType.RIGHTS_SUBSCRIPTION_OUT.value
                ),
                "description": "خروج حق تقدم بابت پذیره‌نویسی",
                "volume": volume,
            }

            self.apply_event(
                row=rights_out_row,
                volume_change=-volume,
                cost_change=-total_cost,
            )

            # Create subscribed rights

            rights_in_row = {
                **base_row,
                "asset_type_id": 3,
                "asset_type": "SUBSCRIBED_RIGHTS",
                "symbol": metadata["base_symbol"],
                "type": (
                    EventType.RIGHTS_SUBSCRIPTION_IN.value
                ),
                "description": "پذیره‌نویسی حق تقدم",
                "volume": volume,
                "debtor": subscription_amount,
            }

            self.apply_event(
                row=rights_in_row,
                volume_change=volume,
                cost_change=subscribed_cost,
            )

        self.subscribed_actions.add(action_id)


    def process_capital_registration(
            self,
            *,
            action_id: int,
            date: str,
    ) -> None:

        action_id = int(action_id)

        if action_id in self.registered_actions:
            raise ValueError(
                f"Duplicate capital registration: {action_id}"
            )

        # Prevent registration of unsubscribed rights

        for key, position in self.positions.items():

            metadata = self.position_metadata[key]

            if (
                    metadata["asset_type"] == "RIGHTS"
                    and metadata["corporate_action_id"] == action_id
                    and position.volume > 0
            ):
                raise ValueError(
                    f"Unsubscribed rights exist for "
                    f"corporate action {action_id}"
                )

        eligible_keys = [
            key
            for key, position in self.positions.items()
            if (
                    self.position_metadata[key]["asset_type"]
                    in {"BONUS", "SUBSCRIBED_RIGHTS"}
                    and self.position_metadata[key]["corporate_action_id"]
                    == action_id
                    and position.volume > 0
            )
        ]

        for key in eligible_keys:
            position = self.positions[key]
            metadata = self.position_metadata[key]

            volume = int(position.volume)
            total_cost = int(position.total_cost)

            base_symbol = metadata["base_symbol"]

            base_row = {
                **metadata,
                "date": date,
                "broker_id": None,
                "broker": None,
                "debtor": 0,
                "creditor": 0,
                "source_corporate_action_id": action_id,
            }

            # Remove unregistered assets

            registration_out_row = {
                **base_row,
                "type": (
                    EventType.CAPITAL_REGISTRATION_OUT.value
                ),
                "description": "خروج دارایی بابت ثبت افزایش سرمایه",
                "volume": volume,
            }

            self.apply_event(
                row=registration_out_row,
                volume_change=-volume,
                cost_change=-total_cost,
            )

            # Convert to ordinary stock

            registration_in_row = {
                **base_row,
                "asset_type_id": 1,
                "asset_type": "STOCK",
                "symbol": base_symbol,
                "base_symbol": base_symbol,
                "corporate_action_id": None,
                "contract_size": 1,
                "side": 1,
                "type": (
                    EventType.CAPITAL_REGISTRATION_IN.value
                ),
                "description": "تبدیل به سهام عادی",
                "volume": volume,
            }

            self.apply_event(
                row=registration_in_row,
                volume_change=volume,
                cost_change=total_cost,
            )

        self.registered_actions.add(action_id)


