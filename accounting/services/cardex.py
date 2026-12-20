import pandas as pd

from accounting.models import (
    Position,
    EventType,
    BUY_TYPES,
    SELL_TYPES,
    MARKET_GROUPS,
)


class CardexEngine:

    def __init__(self):

        self.positions: dict[tuple, Position] = {}
        self.position_metadata: dict[tuple, dict] = {}
        self.records: list[dict] = []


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

        position = self.get_position(row)

        volume_change = int(volume_change)
        cost_change = int(cost_change)

        new_volume = position.volume + volume_change
        new_cost = position.total_cost + cost_change

        if new_volume < 0:
            raise ValueError(
                f"Negative position volume: "
                f"key={key}, date={row['date']}"
            )

        if new_cost < 0:
            raise ValueError(
                f"Negative position cost: "
                f"key={key}, date={row['date']}"
            )

        if new_volume == 0 and new_cost != 0:
            raise ValueError(
                f"Zero volume with non-zero cost: "
                f"key={key}, date={row['date']}"
            )

        position.volume = new_volume
        position.total_cost = new_cost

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


    def process_trade(self, row: dict) -> None:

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


    def get_cardex(self) -> pd.DataFrame:

        df = pd.DataFrame(self.records)

        integer_columns = [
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
            "broker_id",
        ]

        for column in integer_columns:

            if column in df.columns:
                df[column] = df[column].astype("Int64")

        return df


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



