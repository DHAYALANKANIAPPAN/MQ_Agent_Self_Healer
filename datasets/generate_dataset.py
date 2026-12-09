#!/usr/bin/env python3
"""Generate a synthetic 100k-row financial transactions CSV (PaySim-compatible schema)."""

import csv
import os
import random

NUM_ROWS = int(os.environ.get("NUM_ROWS", "100000"))
OUT_PATH = os.path.join(os.path.dirname(__file__), "financial_transactions_payload.csv")
TX_TYPES = ("PAYMENT", "TRANSFER", "CASH_OUT", "DEBIT", "CASH_IN")


def main() -> None:
    rng = random.Random(42)
    with open(OUT_PATH, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            "step",
            "type",
            "amount",
            "nameOrig",
            "oldbalanceOrg",
            "newbalanceOrig",
            "nameDest",
            "oldbalanceDest",
            "newbalanceDest",
            "isFraud",
            "isFlaggedFraud",
        ])
        for i in range(NUM_ROWS):
            step = (i // 150) + 1
            tx_type = rng.choice(TX_TYPES)
            amount = round(rng.uniform(5.0, 250000.0), 2)
            old_org = round(rng.uniform(amount, amount + 500000.0), 2)
            new_org = round(old_org - amount if tx_type != "CASH_IN" else old_org + amount, 2)
            old_dst = round(rng.uniform(0.0, 400000.0), 2)
            new_dst = round(old_dst + amount if tx_type != "CASH_IN" else old_dst, 2)
            is_fraud = 1 if rng.random() < 0.002 else 0
            is_flagged = 1 if (is_fraud and amount > 200000.0) else 0
            writer.writerow([
                step,
                tx_type,
                f"{amount:.2f}",
                f"C{rng.randint(1000000000, 9999999999)}",
                f"{old_org:.2f}",
                f"{new_org:.2f}",
                f"{'M' if tx_type == 'PAYMENT' else 'C'}{rng.randint(1000000000, 9999999999)}",
                f"{old_dst:.2f}",
                f"{new_dst:.2f}",
                is_fraud,
                is_flagged,
            ])
    print(f"Generated {NUM_ROWS} rows at {OUT_PATH}")


if __name__ == "__main__":
    main()
