"""Typed exceptions for immutable double-entry ledger operations."""


class LedgerError(Exception):
    """Base exception for double-entry ledger errors."""


class UnbalancedJournalEntryError(LedgerError):
    """Raised when sum(debits) != sum(credits) in a journal transaction."""


class UnknownAccountError(LedgerError):
    """Raised when a journal line references an account absent from the chart of accounts."""


class TransactionNotFoundError(LedgerError):
    """Raised when a referenced transaction ID does not exist in the ledger."""


class HashChainCorruptionError(LedgerError):
    """Raised when ledger hash-chain verification fails."""
