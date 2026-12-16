import csv
import json
import logging
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from typing import Iterable

logger = logging.getLogger(__name__)


# --- Exceptions ---

class OrderProcessingError(Exception):
    """Base exception for order pipeline failures."""


class EmptyInputError(OrderProcessingError):
    """Raised when an input source contains no records."""


# --- Data Models ---

@dataclass(frozen=True)
class PricingPolicy:
    tax_rate: Decimal = Decimal("0.00")
    bulk_discount_threshold: int = 10
    bulk_discount_rate: Decimal = Decimal("0.00")
    currency_quant: Decimal = Decimal("0.01")

    def round_money(self, amount: Decimal) -> Decimal:
        return amount.quantize(self.currency_quant, rounding=ROUND_HALF_UP)


@dataclass
class OrderRecord:
    order_id: str
    customer: str
    quantity: int
    unit_price: Decimal
    subtotal: Decimal = Decimal("0.00")
    discount: Decimal = Decimal("0.00")
    tax: Decimal = Decimal("0.00")
    total: Decimal = Decimal("0.00")


@dataclass
class InvalidRecord:
    raw_row: dict
    reason: str


@dataclass
class ProcessingReport:
    valid_orders: list[OrderRecord] = field(default_factory=list)
    invalid_orders: list[InvalidRecord] = field(default_factory=list)
    customer_totals: dict[str, Decimal] = field(default_factory=dict)

    def to_dict(self) -> dict:
        return {
            "valid_count": len(self.valid_orders),
            "invalid_count": len(self.invalid_orders),
            "customer_totals": {k: str(v) for k, v in self.customer_totals.items()},
            "invalid_orders": [
                {"reason": item.reason, "raw_row": item.raw_row}
                for item in self.invalid_orders
            ],
        }


# --- Core Functions ---

def load_orders(file_path: str | Path) -> list[dict]:
    path = Path(file_path)
    if not path.exists():
        raise OrderProcessingError(f"Input file not found: {path}")

    with path.open(mode="r", encoding="utf-8-sig", newline="") as f:
        rows = list(csv.DictReader(f))

    if not rows:
        raise EmptyInputError(f"No rows found in: {path}")

    return rows


def validate_orders(
    orders: Iterable[dict],
    policy: PricingPolicy | None = None,
) -> tuple[list[OrderRecord], list[InvalidRecord]]:
    active_policy = policy or PricingPolicy()
    valid: list[OrderRecord] = []
    invalid: list[InvalidRecord] = []

    for idx, row in enumerate(orders, start=1):
        try:
            order_id = (row.get("order_id") or "").strip()
            customer = (row.get("customer") or "").strip()
            if not order_id or not customer:
                raise ValueError("Missing order_id or customer")

            qty = int((row.get("quantity") or "").strip())
            if qty <= 0:
                raise ValueError("Quantity must be positive")

            raw_price = (row.get("unit_price") or "").strip()
            price = Decimal(raw_price)
            if price < Decimal("0"):
                raise ValueError("Unit price cannot be negative")

            subtotal = active_policy.round_money(price * qty)
            discount = Decimal("0.00")
            if qty >= active_policy.bulk_discount_threshold and active_policy.bulk_discount_rate > Decimal("0"):
                discount = active_policy.round_money(subtotal * active_policy.bulk_discount_rate)

            taxable = subtotal - discount
            tax = active_policy.round_money(taxable * active_policy.tax_rate)
            total = active_policy.round_money(taxable + tax)

            valid.append(
                OrderRecord(
                    order_id=order_id,
                    customer=customer,
                    quantity=qty,
                    unit_price=active_policy.round_money(price),
                    subtotal=subtotal,
                    discount=discount,
                    tax=tax,
                    total=total,
                )
            )
        except (KeyError, ValueError, InvalidOperation) as exc:
            logger.warning("Row %d rejected: %s", idx, exc)
            invalid.append(InvalidRecord(raw_row=dict(row), reason=str(exc)))

    return valid, invalid


def summarize_by_customer(
    valid_orders: Iterable[OrderRecord],
    policy: PricingPolicy | None = None,
) -> dict[str, Decimal]:
    active_policy = policy or PricingPolicy()
    summary: dict[str, Decimal] = {}
    for order in valid_orders:
        current = summary.get(order.customer, Decimal("0.00"))
        summary[order.customer] = active_policy.round_money(current + order.total)
    return dict(sorted(summary.items(), key=lambda item: item[1], reverse=True))


def export_summary_csv(totals: dict[str, Decimal], output_path: str | Path) -> Path:
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open(mode="w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["customer", "total_spend"])
        for customer, amount in totals.items():
            writer.writerow([customer, f"{amount:.2f}"])
    return path


def export_report_json(report: ProcessingReport, output_path: str | Path) -> Path:
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open(mode="w", encoding="utf-8") as f:
        json.dump(report.to_dict(), f, indent=2)
    return path


# --- Pipeline & Entry Points ---

class OrderPipeline:
    def __init__(self, policy: PricingPolicy | None = None):
        self.policy = policy or PricingPolicy()

    def run(
        self,
        input_csv: str | Path,
        summary_csv: str | Path | None = None,
        report_json: str | Path | None = None,
    ) -> ProcessingReport:
        rows = load_orders(input_csv)
        valid, invalid = validate_orders(rows, self.policy)
        totals = summarize_by_customer(valid, self.policy)

        report = ProcessingReport(
            valid_orders=valid,
            invalid_orders=invalid,
            customer_totals=totals,
        )

        if summary_csv:
            export_summary_csv(totals, summary_csv)
        if report_json:
            export_report_json(report, report_json)

        return report


def process_orders(
    input_csv: str | Path,
    output_csv: str | Path | None = None,
    report_json: str | Path | None = None,
    policy: PricingPolicy | None = None,
) -> dict:
    pipeline = OrderPipeline(policy=policy)
    report = pipeline.run(input_csv=input_csv, summary_csv=output_csv, report_json=report_json)
    return {
        "valid_count": len(report.valid_orders),
        "invalid_count": len(report.invalid_orders),
        "summary": {k: float(v) for k, v in report.customer_totals.items()},
        "invalid_rows": [item.raw_row for item in report.invalid_orders],
        "report": report,
    }


def _run_demo() -> None:
    sample_csv = Path("sample_orders.csv")
    sample_csv.write_text(
        "order_id,customer,quantity,unit_price\n"
        "ORD-1,Alice,6,25.00\n"
        "ORD-2,Bob,2,100.00\n"
        "ORD-3,Charlie,-1,50.00\n",
        encoding="utf-8",
    )

    policy = PricingPolicy(
        tax_rate=Decimal("0.18"),
        bulk_discount_threshold=5,
        bulk_discount_rate=Decimal("0.10"),
    )

    result = process_orders(
        input_csv=sample_csv,
        output_csv="out/customer_summary.csv",
        report_json="out/audit_report.json",
        policy=policy,
    )
    print(f"Valid: {result['valid_count']} | Invalid: {result['invalid_count']}")
    print("Summary:", result["summary"])


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    _run_demo()