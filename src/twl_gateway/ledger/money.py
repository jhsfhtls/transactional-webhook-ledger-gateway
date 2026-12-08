"""Zero-float DECIMAL(18,4) monetary domain with lossless integer subunits."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import ROUND_HALF_EVEN, Decimal, InvalidOperation

DECIMAL_SCALE = Decimal("0.0001")
SUBUNIT_FACTOR = 10_000
MAX_DECIMAL_VALUE = Decimal("99999999999999.9999")


class FloatNotAllowedError(TypeError):
    """Raised when a binary float or bool is passed to monetary constructors."""


class InvalidMoneyError(ValueError):
    """Raised when a monetary amount or currency code violates DECIMAL(18,4) bounds."""


def _validate_currency(currency: str) -> str:
    if (
        not isinstance(currency, str)
        or len(currency) != 3
        or not currency.isascii()
        or not currency.isalpha()
        or not currency.isupper()
    ):
        raise InvalidMoneyError(
            f"Currency must be a 3-letter uppercase ISO code, got: {currency!r}"
        )
    return currency


@dataclass(frozen=True)
class DecimalAmount:
    """Exact DECIMAL(18,4) monetary value paired with lossless 10^4 integer subunits."""

    value: Decimal
    subunits: int
    currency: str = "BRL"

    @classmethod
    def from_value(cls, raw: str | int | Decimal, currency: str = "BRL") -> DecimalAmount:
        """Construct DecimalAmount from str, int, or Decimal, strictly rejecting float/bool."""
        if isinstance(raw, (bool, float)):
            raise FloatNotAllowedError(
                f"Binary float/bool values are forbidden in monetary domain: {type(raw).__name__}"
            )
        valid_currency = _validate_currency(currency)
        if isinstance(raw, str) and not raw.strip():
            raise InvalidMoneyError("Monetary string must not be empty")
        try:
            parsed = raw if isinstance(raw, Decimal) else Decimal(str(raw).strip())
        except (InvalidOperation, ValueError) as exc:
            raise InvalidMoneyError(f"Invalid monetary literal: {raw!r}") from exc

        if not parsed.is_finite():
            raise InvalidMoneyError(f"Non-finite monetary value is not allowed: {raw!r}")

        try:
            quantized = parsed.quantize(DECIMAL_SCALE, rounding=ROUND_HALF_EVEN)
        except InvalidOperation as exc:
            raise InvalidMoneyError(
                f"Monetary value exceeds DECIMAL(18,4) precision: {raw!r}"
            ) from exc

        if abs(quantized) > MAX_DECIMAL_VALUE:
            raise InvalidMoneyError(
                f"Monetary value {quantized} exceeds DECIMAL(18,4) max bound {MAX_DECIMAL_VALUE}"
            )

        subunits = int((quantized * SUBUNIT_FACTOR).to_integral_exact())
        return cls(value=quantized, subunits=subunits, currency=valid_currency)

    @classmethod
    def from_subunits(cls, subunits: int, currency: str = "BRL") -> DecimalAmount:
        """Construct DecimalAmount losslessly from integer 10^-4 subunits."""
        if isinstance(subunits, (bool, float)):
            raise FloatNotAllowedError(
                f"Subunits must be exact int, not {type(subunits).__name__}"
            )
        if not isinstance(subunits, int):
            raise InvalidMoneyError(f"Subunits must be int, got {type(subunits).__name__}")
        valid_currency = _validate_currency(currency)
        quantized = (Decimal(subunits) / Decimal(SUBUNIT_FACTOR)).quantize(
            DECIMAL_SCALE, rounding=ROUND_HALF_EVEN
        )
        if abs(quantized) > MAX_DECIMAL_VALUE:
            raise InvalidMoneyError(f"Subunits {subunits} exceed DECIMAL(18,4) max bound")
        return cls(value=quantized, subunits=subunits, currency=valid_currency)

    def to_cents(self) -> int:
        """Convert to integer cents using banker's rounding (ROUND_HALF_EVEN)."""
        return int((self.value * Decimal("100")).quantize(Decimal("1"), rounding=ROUND_HALF_EVEN))

    def format_decimal(self) -> str:
        """Format value canonically with 4 decimal places."""
        return f"{self.value:.4f}"
